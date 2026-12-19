"""Verify the integration against the installed December Core package."""

import json
from importlib import import_module
from importlib.metadata import version
from pathlib import Path

import pytest
from homeassistant.const import Platform

from custom_components.comelit_intercom import PLATFORMS

_PACKAGE = "custom_components.comelit_intercom"
_MANIFEST = "manifest.json"


@pytest.mark.parametrize("platform", PLATFORMS)
def test_platform(platform: Platform) -> None:
    """Mocked platform forwarding can hide missing dependencies."""
    assert callable(import_module(f"{_PACKAGE}.{platform}").async_setup_entry)


def test_stream_pin() -> None:
    """Home Assistant and the integration share one PyAV installation."""
    pin = f"av=={version('av')}"
    assert pin in _requirements("homeassistant.components.stream")
    assert _requirements(_PACKAGE) == [pin]


def _requirements(package: str) -> list[str]:
    manifest = Path(import_module(package).__file__).with_name(_MANIFEST)
    return json.loads(manifest.read_text())["requirements"]
