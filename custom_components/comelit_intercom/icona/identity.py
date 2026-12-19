"""Stable monitor identity from authenticated server information."""

import re
from typing import NewType

MonitorId = NewType("MonitorId", str)

_MAC = re.compile(r"[0-9a-f]{12}")
_OCTET = 2
_PLACEHOLDERS = {"unknown", "none", "null", "n/a"}


def monitor_id(info: dict) -> MonitorId | None:
    """Prefer the factory serial so a change of interface preserves entity IDs."""
    serial = info.get("serial-code")

    if isinstance(serial, str) and _usable(serial.strip()):
        return MonitorId(serial.strip())

    return mac_id(info.get("mac-address") or info.get("mac"))


def mac_id(raw: object) -> MonitorId | None:
    """Normalize DHCP and server MACs before duplicate detection."""
    if not isinstance(raw, str):
        return None

    digits = raw.lower().replace(":", "").replace("-", "")

    if not _MAC.fullmatch(digits) or set(digits) in ({"0"}, {"f"}):
        return None

    return MonitorId(":".join(digits[i:i + _OCTET] for i in range(0, len(digits), _OCTET)))


def _usable(serial: str) -> bool:
    return bool(serial.strip("0")) and serial.lower() not in _PLACEHOLDERS
