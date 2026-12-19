"""Local doorbell events on the shared CTPP registration."""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_send

from .const import (
    DOMAIN,
    EVENT_DOORBELL,
)

SOURCE_LOCAL = "local"
SOURCE_NONE = "none"


def signal_doorbell(entry_id: str) -> str:
    """Subscribe with this key to isolate rings from other entries."""
    return f"{DOMAIN}_doorbell_{entry_id}"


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
    """Publish doorbell events for one monitor."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry, coordinator) -> None:
        self.hass = hass
        self.entry = entry
        self.coordinator = coordinator

    @property
    def source(self) -> str:
        """Expose local delivery only while the channel has a confirmed registration."""
        return SOURCE_LOCAL if self.coordinator.registered else SOURCE_NONE

    @callback
    def handle_ring(self, payload: dict[str, Any]) -> None:
        """Route local calls to the event bus and entry subscribers."""
        event = {**payload, "source": SOURCE_LOCAL, "doorbell": self._doorbell_name(payload.get("caller"))}
        self.hass.bus.async_fire(EVENT_DOORBELL, event)
        async_dispatcher_send(self.hass, signal_doorbell(self.entry.entry_id), event)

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
