"""Shared registration setup for local ICONA clients."""

from collections.abc import Iterator
from itertools import count

from .channels import Channel, ChannelType
from .client import IconaBridgeClient
from .vip_listener import REGISTRATION_TIMEOUT, CallHistory, VipEventListener

RENEWAL_INTERVAL = 120
_STAMP_MASK = 0xFFFFFFFF
_STAMP_STRIDE = 4  # Reserve three additional stamps for each potential command.


def stamps(seed: int) -> Iterator[int]:
    """Use disjoint stamp ranges for commands and renewals on one connection."""
    return (value & _STAMP_MASK for value in count(seed, _STAMP_STRIDE))


async def open_control(client: IconaBridgeClient, apt: str, sub: int | str) -> Channel:
    """Open both channels in the order used by the local monitor."""
    channel = await client.open_channel("CTPP", ChannelType.CTPP, extra_data=f"{apt}{sub}")
    await client.open_channel("CSPB", ChannelType.CSPB)

    return channel


async def ctpp_init_sequence(
    client: IconaBridgeClient, channel: Channel, apt_addr: str, apt_sub: int,
    our_addr: str, timestamp: int, response_timeout: float = REGISTRATION_TIMEOUT,
) -> None:
    """Use the same registration checks on a standalone media connection."""
    listener = VipEventListener(client, channel, apt_addr, apt_sub, lambda _: None, CallHistory(), lambda: None)

    try:
        await listener.register(timestamp, response_timeout)
    finally:
        await listener.stop()
