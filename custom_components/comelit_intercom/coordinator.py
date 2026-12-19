"""Poll configuration and share one CTPP registration for events and commands."""

from __future__ import annotations

import asyncio
import contextlib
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

from .comelit_client import IconaBridgeClient
from .const import (
    CONF_HOST,
    CONF_TOKEN,
    DEFAULT_PORT,
    DOMAIN,
    UPDATE_INTERVAL,
)
from .icona.channels import Channel, ChannelType, ViperMessageId
from .icona.client import IconaBridgeClient as SharedIconaClient
from .icona.ctpp import ctpp_init_sequence
from .icona.exceptions import ComelitError
from .icona.tap_door import STAMP_STRIDE
from .opener import (
    Command,
    NotSentReason,
    Opener,
    Outcome,
    Status,
    command_for,
    decide,
    delivery,
)
from .video_stream import ComelitStreamManager


@dataclass(frozen=True)
class _Press:
    target: Opener
    client: SharedIconaClient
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
_KEEPALIVE_TIMEOUT = 20.0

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

    async def async_stop_shared(self) -> None:
        """Disconnect the shared client (on unload)."""
        self._shutdown = True
        self._cancel_keepalive()

        if self.events_manager is not None:
            with contextlib.suppress(Exception):
                await self.events_manager.async_detach_local()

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
    def shared_client(self) -> SharedIconaClient | None:
        """The single persistent authenticated ICONA client (CTPP owner)."""
        return self._shared_client

    @property
    def ctpp_lock(self) -> asyncio.Lock:
        """Serialises CTPP negotiation (open vs. video start)."""
        return self._ctpp_lock

    @property
    def ctpp_init_ts(self) -> int:
        """init_ts of the last CTPP init on the shared connection."""
        return self._ctpp_init_ts

    async def async_start_shared(self) -> None:
        """Connect + authenticate the shared client and open/init CTPP once.

        Idempotent-ish: safe to call at setup. Also (re)starts the doorbell
        VIP listener via the events manager once CTPP is up.

        If the very first connect fails (e.g. the panel is still degraded when
        HA restarts to recover), fall into the indefinite reconnect loop rather
        than giving up — otherwise the connection stays dead until the next
        restart.
        """
        try:
            await self._connect_shared()
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning(
                "Initial shared connect failed (%s) — entering reconnect loop", err
            )
            self.hass.async_create_task(self._reconnect_shared())

    async def _connect_shared(self) -> None:
        """(Re)establish the shared client, open CTPP+CSPB, run init."""
        client = SharedIconaClient(self.host, self.port)
        await client.connect()
        try:
            await self._authenticate(client)
        except Exception:
            with contextlib.suppress(Exception):
                await client.disconnect()
            raise

        self._shared_client = client
        client.set_disconnect_callback(self._on_shared_disconnect)

        # Open + initialise the single CTPP registration. Guarded by the CTPP
        # lock so it can't race a video start.
        async with self._ctpp_lock:
            await self._open_ctpp_channels(client)

        # Bring the doorbell listener up on the freshly opened CTPP.
        if self.events_manager is not None:
            with contextlib.suppress(Exception):
                await self.events_manager.async_attach_local()

        # Keep the connection alive so it doesn't churn every idle cycle.
        self._start_keepalive()

    async def _authenticate(self, client: SharedIconaClient) -> None:
        ua = await client.open_channel("UAUT", ChannelType.UAUT)

        resp = await client.send_json(
            ua,
            {
                "message": "access",
                "user-token": self.token,
                "message-type": "request",
                "message-id": ViperMessageId.UAUT,
            },
        )

        if resp.get("response-code") != _GRANTED:
            raise ConfigEntryAuthFailed("Shared client authentication failed")

    async def _open_ctpp_channels(self, client: SharedIconaClient) -> int:
        """Open CTPP + CSPB and run the full CTPP init handshake.

        Stores the init_ts so the VIP listener derives matching ACK timestamps.
        Returns the init_ts used.
        """
        vip = self.vip_config or {}
        apt = vip.get("apt-address", "")
        sub = vip.get("apt-subaddress", 0)
        our_addr = f"{apt}{sub}"

        ctpp = await client.open_channel(_CTPP, ChannelType.CTPP, extra_data=our_addr)
        await client.open_channel("CSPB", ChannelType.CSPB)

        self._stamps = count(int(time.time()), STAMP_STRIDE)

        ts = self._next_seed()
        await ctpp_init_sequence(client, ctpp, apt, sub, our_addr, ts)
        self._ctpp_init_ts = ts
        self._gate_channel = ctpp
        _LOGGER.info("Shared CTPP opened for VIP events (%s, ts=0x%08X)", our_addr, ts)
        return ts

    def _next_seed(self) -> int:
        return next(self._stamps) & _STAMP_MASK

    def _start_keepalive(self) -> None:
        """(Re)start the periodic keepalive loop.

        A *background* task so HA's startup bootstrap doesn't wait on this
        never-ending loop (a tracked task makes bootstrap time out with a
        "blocking startup" warning before moving on).
        """
        self._cancel_keepalive()
        self._keepalive_task = self.entry.async_create_background_task(
            self.hass, self._keepalive_loop(), "comelit-keepalive"
        )

    def _cancel_keepalive(self) -> None:
        if self._keepalive_task is not None and not self._keepalive_task.done():
            self._keepalive_task.cancel()
        self._keepalive_task = None

    async def _keepalive_loop(self) -> None:
        """Re-assert the CTPP ring registration every _KEEPALIVE_INTERVAL.

        The panel expires our registration if we don't periodically re-assert
        it; once expired the socket stays up but no rings are delivered. So this
        re-runs the CTPP init handshake in place (see _reregister_ctpp), which
        re-registers AND — because it exchanges packets with the panel — resets
        the receive-loop idle timer, so the connection never goes idle-dead.
        Skipped while a video/inbound session is active (it has borrowed the
        CTPP channel). On failure it forces a full reconnect rather than assuming
        the receive loop will — a half-open socket can leave the receive loop
        blocked while the panel silently stopped delivering rings, so this is the
        health check that recovers it.
        """
        while True:
            await asyncio.sleep(_KEEPALIVE_INTERVAL)
            client = self._shared_client
            if client is None or not client.connected:
                return
            if self.stream.session_active:
                continue

            try:
                async with self._ctpp_lock:
                    await asyncio.wait_for(self._reregister_ctpp(client), timeout=_KEEPALIVE_TIMEOUT)
            except Exception:  # noqa: BLE001
                _LOGGER.warning("Keepalive failed — forcing reconnect", exc_info=True)
                self._on_shared_disconnect()
                return

    async def _reregister_ctpp(self, client: SharedIconaClient) -> None:
        self._renewing = True

        try:
            if self.events_manager is not None:
                await self.events_manager.async_detach_local()

            await self._renew(client)

            if self.events_manager is not None:
                await self.events_manager.async_attach_local()
        finally:
            self._renewing = False

    async def _renew(self, client: SharedIconaClient) -> None:
        ctpp = client.get_channel(_CTPP)

        if ctpp is None:
            raise RuntimeError("Cannot renew a closed CTPP channel")

        apt = self.vip_config.get("apt-address", "")
        sub = self.vip_config.get("apt-subaddress", 0)
        ts = self._next_seed()
        await ctpp_init_sequence(client, ctpp, apt, sub, f"{apt}{sub}", ts)
        self._ctpp_init_ts = ts

    def _on_shared_disconnect(self) -> None:
        """Called by the shared client when its TCP connection drops.

        Schedules a reconnect: re-auth → re-open CTPP → restart listener.
        """
        if self._shared_client is None:
            return

        self._gate_channel = None
        self.hass.async_create_task(self._reconnect_shared())

    async def _reconnect_shared(self) -> None:
        if self._reconnecting:
            return

        self._reconnecting = True
        self._cancel_keepalive()

        try:
            with contextlib.suppress(Exception):
                await self.stream.async_stop_for_reconnect()

            if self.events_manager is not None:
                with contextlib.suppress(Exception):
                    await self.events_manager.async_detach_local()

            await self._drop_shared()
            await self._retry_shared()
        finally:
            self._reconnecting = False

    def _init_connection(self) -> None:
        self._shared_client: SharedIconaClient | None = None
        self._ctpp_lock = asyncio.Lock()
        self._ctpp_init_ts = 0
        self._reconnecting = False
        self._keepalive_task: asyncio.Task[None] | None = None
        self._shutdown = False

    async def _load_server_info(self) -> None:
        if self.server_info:
            return

        try:
            self.server_info = await self.client.get_server_info() or {}
        except Exception:
            _LOGGER.debug("Server information unavailable")

    async def _load_config(self) -> dict[str, Any]:
        config = await self.client.get_config()

        if not config or "vip" not in config:
            raise UpdateFailed("Missing monitor configuration")

        self.vip_config = config["vip"]

        books = self.vip_config.get("user-parameters", {})

        return {
            "doors": books.get("opendoor-address-book", []),
            "actuators": books.get("actuator-address-book", []),
            "vip": self.vip_config,
        }

    async def _drop_shared(self) -> None:
        self._gate_channel = None
        client, self._shared_client = self._shared_client, None

        if client is not None:
            with contextlib.suppress(Exception):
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
                return await self._poll()
        except ConfigEntryAuthFailed:
            raise
        except Exception as err:
            raise UpdateFailed("Failed to query monitor") from err

    async def _poll(self) -> dict[str, Any]:
        try:
            await self.client.connect()

            if await self.client.authenticate(self.token) != _GRANTED:
                raise ConfigEntryAuthFailed("Authentication failed")

            await self._load_server_info()

            return await self._load_config()
        finally:
            await self.client.shutdown()
