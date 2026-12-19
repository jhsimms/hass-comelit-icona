"""Check credential boundaries with synthetic values and the real transports."""

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from conftest import HOST, PORT, TOKEN

from custom_components.comelit_intercom import config_flow, diagnostics
from custom_components.comelit_intercom.icona import const
from custom_components.comelit_intercom.icona.channels import ChannelType
from custom_components.comelit_intercom.icona.client import IconaBridgeClient
from custom_components.comelit_intercom.icona.models import DeviceConfig
from custom_components.comelit_intercom.icona.video_call import (
    VideoCallError,
    VideoCallSession,
)

_MEDIA_BYTES = bytes.fromhex("efbe")
_MEDIA_REPLY = bytes(16) + _MEDIA_BYTES

_PASSWORD = "synthetic-admin-secret"
_EXTRA = "synthetic-other-secret"
_DATA = {"host": HOST, "token": TOKEN}
_INPUT = {**_DATA, "web_password": _PASSWORD, "extra": _EXTRA}
_PREFIX_LENGTH = 8
_BAD_TOKEN = "x" * len(TOKEN)


async def test_saved_fields(monitor) -> None:
    """Unexpected fields could persist an administrator password."""
    result = await _flow().async_step_user(dict(_INPUT))
    assert result["data"] == _DATA


@pytest.mark.parametrize("field", ["apt-address", "apt-subaddress"])
async def test_incomplete_vip(monitor, field) -> None:
    """A missing registration address would leave an unusable entry after setup."""
    del monitor.vip[field]

    result = await _flow().async_step_user(dict(_INPUT))
    assert result.get("errors") == {"base": "invalid_address"}


async def test_invalid_token(monitor) -> None:
    """Invalid input must stay local because the bridge uses plaintext."""
    result = await _flow().async_step_user({"host": HOST, "token": _BAD_TOKEN})
    assert result["errors"] == {"base": "invalid_auth"}
    assert monitor.connections == 0


async def test_diagnostics() -> None:
    """New firmware may return secrets under unfamiliar keys."""
    runtime = SimpleNamespace(
        events_manager=None,
        data={},
        server_info=_INPUT,
        vip_config={"nested": _INPUT},
        last_update_success=True,
    )

    entry = SimpleNamespace(data=_INPUT, options=_INPUT, runtime_data=runtime)
    report = await diagnostics.async_get_config_entry_diagnostics(Mock(), entry)
    assert report["last_update_success"]

    for secret in (TOKEN, _PASSWORD, _EXTRA, HOST):
        assert secret not in json.dumps(report)


@pytest.mark.parametrize("shared", [False, True])
async def test_auth_logs(monitor, caplog, monkeypatch, shared: bool) -> None:
    """Packet dumps expose reusable credentials even when encoded as hex."""
    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(const, "_verbose_logging", True)

    if shared:
        await _shared_auth()
    else:
        client = IconaBridgeClient(HOST)
        await client.connect()
        await client.authenticate(TOKEN)
        await client.disconnect()

    assert any(TOKEN.encode() in packet for packet in monitor.frames)

    prefix = TOKEN[:_PREFIX_LENGTH]
    assert prefix not in caplog.text
    assert prefix.encode().hex() not in caplog.text.replace(" ", "")


async def test_media_token(monitor, caplog, monkeypatch) -> None:
    """The UDP token can leak twice during session setup."""
    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(const, "_verbose_logging", True)

    transport = Mock()
    transport.get_extra_info.return_value = None

    endpoint = AsyncMock(return_value=(transport, None))
    monkeypatch.setattr(asyncio.get_running_loop(), "create_datagram_endpoint", endpoint)

    client = _media_client()
    session = VideoCallSession(client, DeviceConfig(apt_address="SB000001"), snapshot_only=True)

    with pytest.raises(VideoCallError, match="stop after control"):
        await session.start()

    assert _MEDIA_BYTES in transport.sendto.call_args.args[0]
    assert "BEEF" not in caplog.text.upper()


def _flow() -> config_flow.ConfigFlow:
    flow = config_flow.ConfigFlow()
    flow.hass = Mock()
    flow.async_set_unique_id = AsyncMock()
    flow._abort_if_unique_id_configured = Mock()
    flow.async_create_entry = lambda **fields: fields
    flow.async_show_form = lambda **fields: fields

    return flow


async def _shared_auth() -> None:
    client = IconaBridgeClient(HOST)
    await client.connect()

    try:
        channel = await client.open_channel("UAUT", ChannelType.UAUT)
        await client.send_json(channel, {"message": "access", "user-token": TOKEN})
    finally:
        await client.disconnect()


def _media_client() -> Mock:
    client = Mock(spec=IconaBridgeClient, host=HOST, port=PORT)
    client.open_channel.return_value.open_response_body = _MEDIA_REPLY
    client.open_channel.return_value.server_channel_id = 1
    client.get_channel.return_value.server_channel_id = 1
    client.read_response.side_effect = ConnectionResetError("stop after control")

    return client
