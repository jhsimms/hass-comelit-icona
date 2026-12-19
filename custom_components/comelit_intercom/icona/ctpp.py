"""Standalone CTPP negotiation for callers without a persistent reader."""

import asyncio

from .channels import Channel
from .client import IconaBridgeClient
from .vip_listener import CallHistory, VipEventListener

_RESPONSE_SECONDS = 5.0


async def ctpp_init_sequence(
    client: IconaBridgeClient, channel: Channel, apt_addr: str, apt_sub: int,
    our_addr: str, timestamp: int, response_timeout: float = _RESPONSE_SECONDS,
) -> None:
    """Use the same registration checks on a standalone media connection."""
    listener = VipEventListener(client, channel, apt_addr, apt_sub, lambda _: None, CallHistory(), lambda: None)

    try:
        async with asyncio.timeout(response_timeout):
            await listener.register(timestamp)
    finally:
        await listener.stop()
