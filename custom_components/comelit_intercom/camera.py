"""On-demand video and snapshots for entrance panels."""

from __future__ import annotations

import asyncio
import time

from homeassistant.components.camera import (
    Camera,
    CameraEntityCapabilities,
    CameraEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import CONF_ENABLE_AUDIO
from .coordinator import ComelitDataUpdateCoordinator
from .entity import ComelitEntity

# Serve the cached still for this long before pulling a fresh one.
_SNAPSHOT_TTL = 8.0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up a camera per entrance panel."""
    coordinator: ComelitDataUpdateCoordinator = entry.runtime_data
    vip = coordinator.vip_config or {}
    books = vip.get("user-parameters", {})

    entities: list[Camera] = []
    for ent in books.get("entrance-address-book", []):
        addr = ent.get("apt-address")
        if not addr:
            continue
        entities.append(
            ComelitEntranceCamera(coordinator, ent.get("name") or "Entrance", addr)
        )
    async_add_entities(entities)


class ComelitEntranceCamera(ComelitEntity, Camera):
    """Live camera + snapshots for an entrance panel."""

    def __init__(self, coordinator: ComelitDataUpdateCoordinator, name: str, entrance_address: str) -> None:
        ComelitEntity.__init__(self, coordinator)
        Camera.__init__(self)
        self._entrance = entrance_address
        self._attr_name = name
        self._attr_unique_id = f"{coordinator.entry.unique_id}_camera_{entrance_address}"

        self._attr_camera_entity_capabilities = CameraEntityCapabilities(
            two_way_audio=coordinator.entry.options.get(CONF_ENABLE_AUDIO, True)
        )
        self._image: bytes | None = None
        self._image_ts = 0.0
        self._lock = asyncio.Lock()

    _attr_icon = "mdi:doorbell-video"
    _attr_supported_features = CameraEntityFeature.STREAM

    async def stream_source(self) -> str | None:
        """Return the local RTSP URL for live view (starts the call if needed).

        Note: Home Assistant's Camera base class calls ``stream_source`` — this
        method name must match exactly for live streaming to work.
        """
        return await self.coordinator.stream.async_stream_source(self._entrance)

    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Return a still, pulling a fresh one from the stream if stale."""
        if self._image and (time.monotonic() - self._image_ts) < _SNAPSHOT_TTL:
            return self._image

        await self._refresh()
        return self._image

    async def _refresh(self) -> None:
        if self._lock.locked():
            # A capture is already in progress; the caller gets the cached one.
            return

        async with self._lock:
            if (
                self._image
                and (time.monotonic() - self._image_ts) < _SNAPSHOT_TTL
            ):
                return

            image = await self.coordinator.stream.async_get_image(self._entrance)
            if image:
                self._image = image
                self._image_ts = time.monotonic()
                self.async_write_ha_state()
