"""Poll configuration and share one CTPP registration for events and commands."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .const import (
    CONF_HOST,
    CONF_TOKEN,
    CONF_VERBOSE_LOGGING,
    DEFAULT_PORT,
    DOMAIN,
    UPDATE_INTERVAL,
)
from .icona.channels import Channel, ChannelType
from .icona.client import IconaBridgeClient
from .icona.exceptions import ComelitError, ProtocolError
from .icona.identity import monitor_id
from .icona.tap_door import STAMP_STRIDE
from .icona.vip_listener import CallHistory, VipEventListener
from .opener import (
    Command,
    NotSentReason,
    Opener,
    Outcome,
    Status,
    command_for,
    decide,
    delivery,
    registration_config,
)
from .video_stream import ComelitStreamManager


@dataclass(frozen=True)
class _Press:
    target: Opener
    client: IconaBridgeClient
    channel: Channel
    pressed: float
    deadline: float


_LOGGER = logging.getLogger(__name__)
_COMMAND_SECONDS = 2.0
_POLL_SECONDS = 20.0
_TAP_SETTLE_SECONDS = 0.20
_CTPP = "CTPP"
_STAMP_MASK = 0xFFFFFFFF


# CTPP re-registration cadence. The panel silently expires our ring
# registration if we don't periodically re-assert it — after which the socket
# stays up but no rings arrive. Re-registering on this cadence keeps it fresh
# and, because it exchanges packets, doubles as the socket keepalive (well under
# the client's 300s idle timeout, aligned with the panel's ~120s renewal cycle).
_KEEPALIVE_INTERVAL = 120
_KEEPALIVE_TIMEOUT = 5.0

_GRANTED = 200
_BACKOFF_FACTOR = 2

# Reconnect backoff bounds — the panel can be unreachable/degraded for a while
# (network blip, reboot); we keep retrying (5s → … → 60s cap) until it's back.
_RECONNECT_BACKOFF_START = 5
_RECONNECT_BACKOFF_MAX = 60


class ComelitDataUpdateCoordinator(DataUpdateCoordinator[dict[str, Any]]):
    """Class to manage fetching Comelit data."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        super().__init__(hass, _LOGGER, config_entry=entry, name=DOMAIN, update_interval=timedelta(seconds=UPDATE_INTERVAL))
        self.entry = entry
        self.host = entry.data[CONF_HOST]
        self.port = DEFAULT_PORT
        self.token = entry.data[CONF_TOKEN]
        self.client = IconaBridgeClient(self.host, self.port)

        self.vip_config: dict[str, Any] = {}
        self.server_info: dict[str, Any] = {}
        self.events_manager = None
        self.stream = ComelitStreamManager(self)

        self._init_connection()
        self._init_gate()

    @property
    def device_info(self) -> DeviceInfo:
        """Shared device info, enriched with server-info when available."""
        model_code = self.server_info.get("model")
        # Map known internal server-info model codes to friendlier product names.
        model = {
            "MnWi": "6742W Mini ViP",
            "MSVF": "6741W Mini ViP",
        }.get(model_code, model_code or "ICONA Bridge")
        name = f"Comelit {model}" if model_code else "Comelit Intercom"
        return DeviceInfo(
            identifiers={(DOMAIN, self.entry.unique_id)},
            name=name,
            manufacturer="Comelit",
            model=model,
            sw_version=self.server_info.get("version"),
            serial_number=self.server_info.get("serial-code"),
        )

    @property
    def registered(self) -> bool:
        """Distinguish a working event path from successful configuration reads."""
        return self._gate_channel is not None and self._listener is not None and self._listener.running

    def start(self) -> None:
        """Keep initial registration cancellable while HA loads the platforms."""
        self._start_task = self.entry.async_create_background_task(
            self.hass, self.async_start_shared(), "comelit-connect"
        )

    async def async_shutdown(self) -> None:
        """Join connection owners before releasing their channel and reader."""
        await super().async_shutdown()
        self._shutdown = True
        await _cancel(self._start_task, self._reconnect_task, self._keepalive_task, self._poll_task)
        await self._drop_shared()

    async def async_open(self, target: Opener) -> Outcome:
        """Submit one pulse on the registration that existed at press time."""
        outcome = await self._request(target)
        self.last_outcome = outcome
        self.last_outcome_at = datetime.now(UTC)
        self.async_update_listeners()

        return outcome

    # --- shared connection lifecycle ----------------------------------------

    @property
    def shared_client(self) -> IconaBridgeClient | None:
        """The single persistent authenticated ICONA client (CTPP owner)."""
        return self._shared_client

    @property
    def ctpp_lock(self) -> asyncio.Lock:
        """Serialises CTPP negotiation (open vs. video start)."""
        return self._ctpp_lock

    async def async_start_shared(self) -> None:
        """Retry startup after a monitor outage without blocking HA setup."""
        try:
            await self._connect_shared()
        except (ComelitError, OSError, ConfigEntryAuthFailed, ValueError):
            await self._drop_shared()
            self._on_shared_disconnect()

    async def _connect_shared(self) -> None:
        client = IconaBridgeClient(self.host, self.port)
        await client.connect()

        try:
            await self._authenticate(client)
            await self._attach(client)
        except BaseException:
            await client.disconnect()

            raise

    async def _attach(self, client: IconaBridgeClient) -> None:
        self._shared_client = client

        async with self._ctpp_lock:
            await self._open_ctpp_channels(client)

        self._keepalive_task = self.entry.async_create_background_task(
            self.hass, self._keepalive_loop(client), "comelit-keepalive"
        )
        self._report_health()

    async def _authenticate(self, client: IconaBridgeClient) -> None:
        if await client.authenticate(self.token) != _GRANTED:
            raise ConfigEntryAuthFailed("Monitor authentication failed")

        info = await client.get_server_info()

        if monitor_id(info) != self.entry.unique_id:
            raise ProtocolError("Monitor identity mismatch")

        self.server_info = info

    async def _open_ctpp_channels(self, client: IconaBridgeClient) -> None:
        apt = self.vip_config["apt-address"]
        sub = self.vip_config["apt-subaddress"]
        ctpp = await client.open_channel(_CTPP, ChannelType.CTPP, extra_data=f"{apt}{sub}")
        await client.open_channel("CSPB", ChannelType.CSPB)

        self._stamps = count(int(time.time()), STAMP_STRIDE)
        self._listener = VipEventListener(client, ctpp, apt, sub, self._ring, self._history, self._reader_lost)

        async with asyncio.timeout(_KEEPALIVE_TIMEOUT):
            await self._listener.register(self._next_seed())

        self._gate_channel = ctpp

    def _next_seed(self) -> int:
        return next(self._stamps) & _STAMP_MASK

    def _ring(self, payload: dict) -> None:
        if self.events_manager and not self._shutdown:
            self.events_manager.handle_ring(payload)

    def _reader_lost(self) -> None:
        if self._gate_channel is not None:
            self._on_shared_disconnect()

    async def _keepalive_loop(self, client: IconaBridgeClient) -> None:
        while self.registered and not self._shutdown:
            await asyncio.sleep(_KEEPALIVE_INTERVAL)

            async with self._ctpp_lock:
                if not self.stream.session_active:
                    await self._reregister_ctpp(client)

    async def _reregister_ctpp(self, client: IconaBridgeClient) -> None:
        if client is not self._shared_client or not self.registered:
            return

        self._renewing = True

        try:
            async with asyncio.timeout(_KEEPALIVE_TIMEOUT):
                await self._listener.register(self._next_seed())
        except (OSError, ComelitError):
            _LOGGER.warning("CTPP registration unconfirmed")
            self._on_shared_disconnect()
        finally:
            self._renewing = False

    def _report_health(self) -> None:
        if self.entry.options.get(CONF_VERBOSE_LOGGING, False):
            _LOGGER.debug("CTPP registration active=%s", self.registered)

        self.async_update_listeners()

    def _on_shared_disconnect(self) -> None:
        self._gate_channel = None
        self._report_health()

        if self._shutdown or self._reconnecting or (self._reconnect_task and not self._reconnect_task.done()):
            return

        self._reconnect_task = self.entry.async_create_background_task(
            self.hass, self._reconnect_shared(), "comelit-reconnect"
        )

    async def _reconnect_shared(self) -> None:
        if self._reconnecting or self._shutdown:
            return

        self._reconnecting = True

        try:
            await _cancel(self._keepalive_task)
            await self.stream.async_stop_for_reconnect()
            await self._drop_shared()
            await self._retry_shared()
        finally:
            self._reconnecting = False

    def _init_connection(self) -> None:
        self._shared_client: IconaBridgeClient | None = None
        self._ctpp_lock = asyncio.Lock()
        self._listener: VipEventListener | None = None
        self._history = CallHistory()

        self._poll_task: asyncio.Task | None = None
        self._start_task: asyncio.Task | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._reconnecting = False
        self._keepalive_task: asyncio.Task[None] | None = None
        self._shutdown = False

    async def _load_config(self) -> dict[str, Any]:
        vip = registration_config(await self.client.get_config())

        if vip is None:
            raise UpdateFailed("Invalid monitor address")

        self.vip_config = vip

        books = self.vip_config.get("user-parameters", {})

        return {
            "doors": books.get("opendoor-address-book", []),
            "actuators": books.get("actuator-address-book", []),
            "vip": self.vip_config,
        }

    async def _drop_shared(self) -> None:
        self._gate_channel = None
        listener, self._listener = self._listener, None

        if listener is not None:
            await listener.stop()

        client, self._shared_client = self._shared_client, None

        if client is not None:
            await client.disconnect()

    async def _retry_shared(self) -> None:
        backoff = _RECONNECT_BACKOFF_START

        while not self._shutdown:
            try:
                await self._connect_shared()
                return
            except Exception:
                await self._drop_shared()
                _LOGGER.warning("Reconnecting in %ds", backoff)
                await asyncio.sleep(backoff)

                backoff = min(backoff * _BACKOFF_FACTOR, _RECONNECT_BACKOFF_MAX)

    def _init_gate(self) -> None:
        self.last_outcome: Outcome | None = None
        self.last_outcome_at: datetime | None = None
        self._gate_channel: Channel | None = None
        self._last_attempt: dict[Opener, float] = {}
        self._renewing = False

    async def _request(self, target: Opener) -> Outcome:
        client = self._shared_client
        channel = self._gate_channel

        if client is None or channel is None or not client.connected:
            return Outcome(Status.NOT_SENT, NotSentReason.DISCONNECTED)

        if self.stream.session_active:
            return Outcome(Status.NOT_SENT, NotSentReason.BUSY_VIDEO)

        now = self.hass.loop.time()

        return await self._execute(_Press(target, client, channel, now, now + _COMMAND_SECONDS))

    def _blocked(self, press: _Press) -> NotSentReason | None:
        if self._shutdown or not press.client.connected:
            return NotSentReason.DISCONNECTED

        if self._reconnecting or self._shared_client is not press.client:
            return NotSentReason.CONNECTION_CHANGED

        # A new channel can reuse the wire ID of a disconnected generation.
        if self._gate_channel is not press.channel or press.client.get_channel(_CTPP) is not press.channel:
            return NotSentReason.CONNECTION_CHANGED

        if self.stream.session_active:
            return NotSentReason.BUSY_VIDEO

        if self._renewing:
            return NotSentReason.BUSY_KEEPALIVE

        return NotSentReason.EXPIRED if self.hass.loop.time() >= press.deadline else None

    async def _execute(self, press: _Press) -> Outcome:
        try:
            async with asyncio.timeout_at(press.deadline):
                await self._ctpp_lock.acquire()
        except TimeoutError:
            return Outcome(Status.NOT_SENT, self._blocked(press) or NotSentReason.EXPIRED)

        try:
            return await self._locked(press)
        finally:
            self._ctpp_lock.release()

    async def _locked(self, press: _Press) -> Outcome:
        if reason := self._blocked(press):
            return Outcome(Status.NOT_SENT, reason)

        planned = command_for(self.vip_config, press.target, self._next_seed())
        command = decide(press.pressed, self._last_attempt.get(press.target), planned)

        if isinstance(command, Outcome):
            return command

        return await self._transmit(press, command)

    async def _transmit(self, press: _Press, command: Command) -> Outcome:
        written, total = 0, len(command.frames)

        try:
            async with asyncio.timeout_at(press.deadline):
                if reason := await self._register_press(press, command.registration):
                    return delivery(0, total, reason)

                for frame in command.frames:
                    drain = self._write_relay(press, frame, written)
                    written += 1
                    await drain
        except TimeoutError:
            return delivery(written, total, NotSentReason.EXPIRED)
        except (OSError, ComelitError, RuntimeError):
            return delivery(written, total, NotSentReason.TRANSPORT)

        return delivery(written, total)

    async def _register_press(self, press: _Press, registration: bytes) -> NotSentReason | None:
        book = self.vip_config
        await press.client.send_binary(press.channel, registration)
        await asyncio.sleep(_TAP_SETTLE_SECONDS)

        if book is not self.vip_config:
            return NotSentReason.BOOK_CHANGED

        return self._blocked(press)

    def _write_relay(self, press: _Press, frame: bytes, written: int) -> Awaitable[None]:
        if self.hass.loop.time() >= press.deadline:
            raise TimeoutError

        drain = press.client.write_binary(press.channel, frame)

        if not written:
            self._last_attempt[press.target] = self.hass.loop.time()

        return drain

    async def _async_update_data(self) -> dict[str, Any]:
        try:
            async with asyncio.timeout(_POLL_SECONDS):
                self._poll_task = asyncio.create_task(self._poll())
                return await self._poll_task
        except ConfigEntryAuthFailed:
            raise
        except Exception as err:
            raise UpdateFailed("Failed to query monitor") from err
        finally:
            self._poll_task = None

    async def _poll(self) -> dict[str, Any]:
        try:
            await self.client.connect()
            await self._authenticate(self.client)

            return await self._load_config()
        finally:
            await self.client.disconnect()


async def _cancel(*tasks: asyncio.Task | None) -> None:
    active = [task for task in tasks if task and not task.done()]

    for task in active:
        task.cancel()

    await asyncio.gather(*active, return_exceptions=True)
