"""Data models for Comelit device configuration and events."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Camera:
    """An RTSP camera discovered from device config."""

    id: int
    name: str
    rtsp_url: str
    rtsp_user: str = ""
    rtsp_password: str = ""


@dataclass
class DeviceConfig:
    """Parsed device configuration."""

    apt_address: str = ""
    apt_subaddress: int = 0
    caller_address: str = ""  # from entrance-address-book (app/indoor unit address)
    cameras: list[Camera] = field(default_factory=list)
    raw: dict | None = None
