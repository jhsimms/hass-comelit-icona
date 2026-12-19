"""The Comelit Intercom integration."""

from __future__ import annotations

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant

from .const import CONF_ENABLE_NOTIFICATIONS
from .coordinator import ComelitDataUpdateCoordinator
from .events import ComelitEventsManager

type ComelitConfigEntry = ConfigEntry[ComelitDataUpdateCoordinator]

PLATFORMS: list[Platform] = [
    Platform.BINARY_SENSOR,
    Platform.BUTTON,
    Platform.EVENT,
    Platform.SENSOR,
]


async def async_setup_entry(hass: HomeAssistant, entry: ComelitConfigEntry) -> bool:
    """Load the address book before creating buttons so each has a stable target."""
    coordinator = ComelitDataUpdateCoordinator(hass, entry)

    # Fetch initial data (raises ConfigEntryNotReady on failure)
    await coordinator.async_config_entry_first_refresh()

    # Store the coordinator on the config entry (modern runtime_data pattern)
    entry.runtime_data = coordinator

    if entry.options.get(CONF_ENABLE_NOTIFICATIONS, True):
        events_manager = ComelitEventsManager(hass, entry, coordinator)
        coordinator.events_manager = events_manager

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    coordinator.start()
    entry.async_on_unload(entry.async_on_state_change(coordinator.async_update_listeners))

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ComelitConfigEntry) -> bool:
    """Unload a config entry."""
    coordinator = entry.runtime_data
    await coordinator.async_stop_shared()
    await coordinator.stream.async_shutdown()

    return await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
