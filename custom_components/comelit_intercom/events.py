"""Local doorbell events on the shared CTPP registration."""

from __future__ import annotations

import contextlib
import logging
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_send

from .const import (
    DOMAIN,
    EVENT_DOORBELL,
)
from .icona.client import IconaBridgeClient
from .icona.vip_listener import CallHistory, VipEventListener

_LOGGER = logging.getLogger(__name__)

SOURCE_LOCAL = "local"
SOURCE_NONE = "none"


def signal_doorbell(entry_id: str) -> str:
    """Subscribe with this key to isolate rings from other entries."""
    return f"{DOMAIN}_doorbell_{entry_id}"


def signal_source(entry_id: str) -> str:
    """Dispatcher signal fired when the active events source changes."""
    return f"{DOMAIN}_events_source_{entry_id}"


def ring_attributes(payload: dict[str, Any]) -> dict[str, Any]:
    """Limit entity history to local caller details."""
    return {key: payload[key] for key in ("source", "doorbell", "caller") if payload.get(key) is not None}


def address_matches(caller: str | None, addr: str | None) -> bool:
    """Return True if a ring's caller address refers to ``addr``.

    Devices report the caller in slightly different forms across models:
    - 6742W: exact match (e.g. ``00000100``), and floor calls append a
      subaddress (``00000B060`` for apartment ``00000B06``) → prefix.
    - 6741W: the caller drops a leading character vs the address book
      (``B100001`` for entrance ``SB100001``) → suffix.

    So treat equality, either-direction prefix, or either-direction suffix as a
    match. Addresses are distinct enough that this doesn't cross-match entrance
    vs floor in practice.
    """
    if not caller or not addr:
        return False
    c, a = caller.upper(), addr.upper()

    return (
        c == a or c.startswith(a) or a.startswith(c) or c.endswith(a) or a.endswith(c)
    )


class ComelitEventsManager:
    """Attach the local ring listener to the shared connection."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry, coordinator) -> None:
        self.hass = hass
        self.entry = entry
        self.coordinator = coordinator
        self._local: VipEventListener | None = None
        self._source = SOURCE_NONE
        self._paused_for_video = False

        self._history = CallHistory()

    @property
    def source(self) -> str:
        """Use this for diagnostics, independent of configuration polling."""
        return self._source

    async def async_stop(self) -> None:
        """Detach the listener during unload."""
        await self.async_detach_local()

    async def async_attach_local(self) -> None:
        """Resume delivery on a fresh registration unless video owns the channel."""
        client = self.coordinator.shared_client

        if self._paused_for_video or client is None:
            return

        await self._stop_local()

        listener = self._listener(client)

        try:
            await listener.start()
            self._local = listener
            self._set_source(SOURCE_LOCAL)
        except Exception:  # noqa: BLE001
            _LOGGER.warning("Failed to attach local doorbell listener", exc_info=True)
            self._local = None
            self._set_source(SOURCE_NONE)

    async def async_detach_local(self) -> None:
        """Stop the local listener (on unload / reconnect)."""
        await self._stop_local()
        self._set_source(SOURCE_NONE)

    async def async_pause_local(self) -> None:
        """Pause the listener so a video session can reuse the CTPP channel.

        Leaves CTPP/CSPB open; only cancels the read loop.
        """
        self._paused_for_video = True
        if self._local is not None:
            with contextlib.suppress(Exception):
                await self._local.stop_task()
            self._local = None
            _LOGGER.debug("Local doorbell listener paused for video")

    async def async_resume_local(self) -> None:
        """Resume the listener after a video session released the CTPP channel."""
        self._paused_for_video = False
        await self.async_attach_local()

    async def _stop_local(self) -> None:
        if self._local is not None:
            with contextlib.suppress(Exception):
                await self._local.stop()
            self._local = None

    # --- ring handling ---------------------------------------------------
    @callback
    def handle_ring(self, payload: dict[str, Any]) -> None:
        """Public ring entry point.

        Used by the video session to forward rings seen on CTPP while the
        doorbell listener is paused for a call (see video_stream).
        """
        self._handle_ring(payload)

    def _set_source(self, source: str) -> None:
        if source != self._source:
            self._source = source
            async_dispatcher_send(self.hass, signal_source(self.entry.entry_id), source)

    def _handle_ring(self, payload: dict[str, Any]) -> None:
        payload["source"] = SOURCE_LOCAL
        payload.setdefault("event_type", "ring")
        payload["doorbell"] = self._doorbell_name(payload.get("caller"))
        _LOGGER.info(
            "Doorbell ring (source=%s, doorbell=%s)",
            payload.get("source"),
            payload.get("doorbell"),
        )

        self.hass.bus.async_fire(EVENT_DOORBELL, payload)
        async_dispatcher_send(self.hass, signal_doorbell(self.entry.entry_id), payload)

    def _doorbell_name(self, caller: str | None) -> str | None:
        """Map a caller VIP address to a friendly doorbell name."""
        if not caller:
            return None
        vip = self.coordinator.vip_config or {}
        books = vip.get("user-parameters", {})
        for entry in books.get("entrance-address-book", []):
            if address_matches(caller, entry.get("apt-address")):
                return entry.get("name")
        apt = vip.get("apt-address", "")
        if address_matches(caller, apt):
            return "Floor call"
        return caller

    def _listener(self, client: IconaBridgeClient) -> VipEventListener:
        vip = self.coordinator.vip_config

        return VipEventListener(
            client,
            vip.get("apt-address", ""),
            vip.get("apt-subaddress", 0),
            self._handle_ring,
            init_ts=self.coordinator.ctpp_init_ts,
            history=self._history,
        )
