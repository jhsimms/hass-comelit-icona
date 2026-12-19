"""Exercise both ICONA clients against the wire format in PROTOCOL.md §§1–7."""

from conftest import HOST, TOKEN

from custom_components.comelit_intercom.comelit_client import IconaBridgeClient
from custom_components.comelit_intercom.icona.channels import ChannelType
from custom_components.comelit_intercom.icona.client import (
    IconaBridgeClient as SharedClient,
)
from custom_components.comelit_intercom.icona.ctpp import ctpp_init_sequence

_STAMP = 0x01020304
_OK = 200
_ACK = bytes.fromhex("0018 04030302 0000 ffffffff") + b"SB0000011\0SB000001\0\0"
_CONFIRM = b"\x20" + _ACK[1:]


async def test_discovery(monitor) -> None:
    """Discovery shares the command transport, so even a stray relay frame matters."""
    client = IconaBridgeClient(HOST)
    await client.connect()

    try:
        assert await client.authenticate(TOKEN) == _OK
        assert (await client.get_server_info())["model"] == "MSVF"

        vip = (await client.get_config())["vip"]
        assert vip["apt-address"] == "SB000001"

        books = vip["user-parameters"]
        assert books["opendoor-address-book"][0]["apt-address"] == "SB100001"
        assert books["actuator-address-book"][0]["apt-address"] == "SBIO0255"
        assert not client.open_channels
        assert not monitor.control
    finally:
        await client.shutdown()


async def test_registration(monitor) -> None:
    """Check both addresses because renewal and opening share opcodes."""
    client = SharedClient(HOST)
    await client.connect()

    try:
        await _authenticate(client)

        channel = await client.open_channel("CTPP", ChannelType.CTPP, "SB0000011")
        await ctpp_init_sequence(client, channel, "SB000001", 1, "SB0000011", _STAMP)

        init, ack, confirm = monitor.control
        assert init.startswith(bytes.fromhex("c018 04030201 0011 0040"))
        assert (ack, confirm) == (_ACK, _CONFIRM)
    finally:
        await client.disconnect()


async def _authenticate(client: SharedClient) -> None:
    auth = await client.open_channel("UAUT", ChannelType.UAUT)
    reply = await client.send_json(
        auth, {"message": "access", "user-token": TOKEN}
    )
    assert reply["response-code"] == _OK
    await client.close_channel("UAUT")
