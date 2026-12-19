"""Exercise ICONA correlation and connection lifetime with framed replies."""

import asyncio
import struct

import pytest
from conftest import HOST

from custom_components.comelit_intercom.icona import client
from custom_components.comelit_intercom.icona.channels import ChannelType
from custom_components.comelit_intercom.icona.exceptions import ComelitError

_OPEN = bytes.fromhex("cdab 0200 04000000")
_CLOSE = bytes.fromhex("ef01 0300 02000000")
_CLOSE_ACK = bytes.fromhex("ef01 0400 04000000")

_ID = struct.Struct("<Hxx")
_MAX = 0xFFFF
_WIRE_ID = slice(-3, -1)
_LIMIT = 0.2
_SHORT = 0.02
_INVALID = bytes.fromhex("dead 0000 0000 0000")


@pytest.fixture
async def link(monitor):
    """A fresh socket isolates failures that invalidate pending operations."""
    connection = client.IconaBridgeClient(HOST)
    await connection.connect()

    try:
        yield connection
    finally:
        await connection.disconnect()


async def test_reversed_opens(link, monitor, monkeypatch) -> None:
    """A late reply for a third channel must not claim either new request."""
    monkeypatch.setattr(monitor, "_responses", lambda body: ())

    first = asyncio.create_task(link.open_channel("INFO", ChannelType.INFO))
    second = asyncio.create_task(link.open_channel("UCFG", ChannelType.UCFG))
    await asyncio.sleep(0)

    one, two = (int.from_bytes(packet[_WIRE_ID], "little") for packet in monitor.frames)

    for request in (_MAX, two, one):
        monitor.inject(_OPEN + _ID.pack(request))

    info, config = await asyncio.wait_for(asyncio.gather(first, second), _LIMIT)
    assert (info.server_channel_id, config.server_channel_id) == (one, two)


async def test_peer_close(link, monitor) -> None:
    """A device close revokes the channel even if TCP stays up."""
    channel = await link.open_channel("CTPP", ChannelType.CTPP)
    identifier = _ID.pack(channel.server_channel_id)
    monitor.inject(_CLOSE + identifier)
    await _barrier(link)

    assert any(frame.endswith(_CLOSE_ACK + identifier) for frame in monitor.frames)
    assert not channel.is_open
    assert link.get_channel("CTPP") is None


async def test_wrap(link) -> None:
    """Control ID zero and a live channel both need to survive rollover."""
    link._request_id = _MAX

    first = await link.open_channel("UAUT", ChannelType.UAUT)
    assert first.server_channel_id == 1
    link._request_id = _MAX

    second = await link.open_channel("INFO", ChannelType.INFO)
    assert second.server_channel_id != first.server_channel_id


async def test_reuse(link) -> None:
    """A retained reference must never send on the next connection."""
    previous = await link.open_channel("UAUT", ChannelType.UAUT)
    await link.disconnect()
    await link.connect()
    assert not previous.is_open

    with pytest.raises(ComelitError):
        await link.send_binary(previous, b"stale")


async def test_stalled_open(link, monitor, monkeypatch) -> None:
    """A stalled drain can outlast the reply deadline."""
    monkeypatch.setattr(client, "READ_TIMEOUT", _SHORT)
    monitor.writer.drain.side_effect = asyncio.Event().wait

    with pytest.raises(ComelitError):
        await asyncio.wait_for(link.open_channel("UAUT", ChannelType.UAUT), _LIMIT)

    assert link.get_channel("UAUT") is None


async def test_invalid_magic(link, monitor) -> None:
    """A corrupt length can misalign the rest of the connection."""
    monitor.reader.feed_data(_INVALID)

    with pytest.raises(ComelitError):
        await asyncio.wait_for(_barrier(link), _LIMIT)

    assert not link.connected


async def _barrier(link):
    await link.open_channel("INFO", ChannelType.INFO)
