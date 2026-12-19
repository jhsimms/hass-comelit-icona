"""Exercise the ICONA client against the wire format in PROTOCOL.md §§1–7."""

from conftest import HOST, TOKEN

from custom_components.comelit_intercom.icona.channels import ChannelType
from custom_components.comelit_intercom.icona.client import IconaBridgeClient
from custom_components.comelit_intercom.icona.ctpp import ctpp_init_sequence

_STAMP = 0x01020304
_OK = 200
_ACK = bytes.fromhex("0018 04030302 0000 ffffffff") + b"SB0000011\0SB000001\0\0"
_CONFIRM = b"\x20" + _ACK[1:]
_INIT = bytes.fromhex("c018")
_DIRECTED = bytes.fromhex("0018 84030102 0000")
_RENEWAL = bytes.fromhex("6018 04030201 0010") + b"SB0000031\0SB000003\0SB0000031\0"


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
        assert all(client.get_channel(kind.name) is None for kind in ChannelType)
        assert not monitor.control
    finally:
        await client.disconnect()


async def test_registration(monitor) -> None:
    """Check both addresses because renewal and opening share opcodes."""
    await _register()

    init, ack, confirm = monitor.control
    assert init.startswith(bytes.fromhex("c018 04030201 0011 0040"))
    assert (ack, confirm) == (_ACK, _CONFIRM)


async def test_directed_ack(monitor, monkeypatch) -> None:
    """The wire addresses in a renewal can differ from the configuration."""
    original = monitor._responses
    monkeypatch.setattr(monitor, "_responses", lambda body: (
        (_DIRECTED, _RENEWAL) if body.startswith(_INIT) else original(body)
    ))

    await _register()

    _, ack, confirm = monitor.control
    assert ack == _ACK.replace(b"SB000001", b"SB000003")
    assert confirm == _CONFIRM.replace(b"SB000001", b"SB000003")


async def _register() -> None:
    client = IconaBridgeClient(HOST)
    await client.connect()

    try:
        assert await client.authenticate(TOKEN) == _OK

        channel = await client.open_channel("CTPP", ChannelType.CTPP, "SB0000011")
        await ctpp_init_sequence(client, channel, "SB000001", 1, "SB0000011", _STAMP)
    finally:
        await client.disconnect()
