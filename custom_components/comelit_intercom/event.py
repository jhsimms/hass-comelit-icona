"""Event platform: one doorbell per entrance panel, plus any other caller
(e.g. the floor/"Etagen" call) created dynamically on its first ring.

Entrance panels are known from the address book, so their doorbell entities are
created up front. The floor call, by contrast, may or may not exist depending on
the installation (apartment block vs single-house/kit) — rather than guess, we
create a doorbell entity the first time a ring arrives from a caller that isn't a
known entrance. That avoids a permanently-"unknown" entity while still supporting
any setup that does have a floor call.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from homeassistant.components.event import EventDeviceClass, EventEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .coordinator import ComelitDataUpdateCoordinator
from .entity import ComelitEntity
from .events import address_matches, ring_attributes, signal_doorbell

EVENT_TYPES = ["ring", "missed_call"]


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up doorbell event entities."""
    coordinator = entry.runtime_data

    if coordinator.events_manager is None:
        return

    created = _entrances(coordinator)

    if created:
        async_add_entities(created.values())

    listener = _new_caller(coordinator, created, async_add_entities)
    entry.async_on_unload(
        async_dispatcher_connect(hass, signal_doorbell(entry.entry_id), listener)
    )


class ComelitDoorbellEvent(ComelitEntity, EventEntity):
    """A doorbell that fires 'ring'/'missed_call' for one caller."""

    _attr_device_class = EventDeviceClass.DOORBELL
    _attr_event_types = EVENT_TYPES
    _attr_icon = "mdi:doorbell-video"

    def __init__(
        self,
        coordinator: ComelitDataUpdateCoordinator,
        key: str,
        name: str,
        matcher: Callable[[str], bool],
        initial_payload: dict[str, Any] | None = None,
    ) -> None:
        """Initialize."""
        super().__init__(coordinator)
        self._matcher = matcher
        self._initial_payload = initial_payload
        self._attr_translation_key = "floor" if key == "floor" else "doorbell"
        self._attr_translation_placeholders = {"name": name}
        self._attr_unique_id = f"{coordinator.entry.unique_id}_doorbell_{key}"

    @property
    def available(self) -> bool:
        """A failed poll can coexist with a working doorbell registration."""
        return self.coordinator.registered

    def matches(self, caller: str) -> bool:
        """Return True if a ring from *caller* belongs to this doorbell."""
        return bool(caller) and self._matcher(caller)

    async def async_added_to_hass(self) -> None:
        """Subscribe to ring dispatches (and fire the ring that created us)."""
        await super().async_added_to_hass()

        self.async_on_remove(
            async_dispatcher_connect(
                self.hass,
                signal_doorbell(self.coordinator.entry.entry_id),
                self._handle_ring,
            )
        )
        # If this entity was created dynamically for a ring already in flight,
        # fire that ring now (it happened before we were subscribed).
        if self._initial_payload is not None:
            self._handle_ring(self._initial_payload)
            self._initial_payload = None

    @callback
    def _handle_ring(self, payload: dict[str, Any]) -> None:
        """Trigger if the ring's caller matches this doorbell."""
        caller = payload.get("caller") or ""

        if self._matcher(caller):
            event_type = payload.get("event_type", "ring")

            if event_type not in EVENT_TYPES:
                event_type = "ring"

            self._trigger_event(event_type, ring_attributes(payload))
            self.async_write_ha_state()


def _entrances(coordinator: ComelitDataUpdateCoordinator) -> dict[str, ComelitDoorbellEvent]:
    books = coordinator.vip_config.get("user-parameters", {})

    return {
        f"entrance_{address}": ComelitDoorbellEvent(
            coordinator,
            key=f"entrance_{address}",
            name=item.get("name") or address,
            matcher=lambda caller, addr=address: address_matches(caller, addr),
        )
        for item in books.get("entrance-address-book", [])
        if (address := item.get("apt-address"))
    }


def _new_caller(
    coordinator: ComelitDataUpdateCoordinator,
    created: dict[str, ComelitDoorbellEvent],
    add: AddEntitiesCallback,
) -> Callable[[dict[str, Any]], None]:
    @callback
    def _on_ring(payload: dict[str, Any]) -> None:
        caller = payload.get("caller")

        if caller and not any(e.matches(caller) for e in created.values()):
            _add_caller(coordinator, created, add, caller, payload)

    return _on_ring


def _add_caller(
    coordinator: ComelitDataUpdateCoordinator, created: dict[str, ComelitDoorbellEvent],
    add: AddEntitiesCallback, caller: str, payload: dict[str, Any],
) -> None:
    floor = address_matches(caller, coordinator.vip_config.get("apt-address"))
    key = "floor" if floor else f"caller_{caller}"

    if key in created:
        return

    created[key] = ComelitDoorbellEvent(
        coordinator, key, caller,
        lambda addr: address_matches(addr, caller), payload,
    )

    add([created[key]])
