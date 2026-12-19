"""Expose health and relay counts without exporting device or entry data."""

from typing import Any

from homeassistant.core import HomeAssistant

from . import ComelitConfigEntry


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: ComelitConfigEntry
) -> dict[str, Any]:
    """Report only local counters and status flags."""
    coordinator = entry.runtime_data
    return {
        "last_update_success": coordinator.last_update_success,
        "events_enabled": coordinator.events_manager is not None,
        "counts": _counts(coordinator.data or {}),
    }


def _counts(data: dict[str, Any]) -> dict[str, int]:
    return {key: len(data.get(key, ())) for key in ("doors", "actuators")}
