"""Channel definitions for the ICONA Bridge protocol."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import IntEnum


class ChannelType(IntEnum):
    """Channel type IDs used in binary COMMAND packets when opening a channel."""

    UAUT = 7
    UCFG = 2
    INFO = 20
    CTPP = 16
    CSPB = 17


class ViperMessageId(IntEnum):
    """Message IDs used in JSON message-id fields. Different from ChannelType!"""

    UAUT = 2
    UCFG = 3
    SERVER_INFO = 20


_QUEUE_LIMIT = 128


@dataclass
class Channel:
    """Tracks state of an open channel."""

    name: str
    channel_type: ChannelType
    request_id: int
    server_channel_id: int = 0
    is_open: bool = False
    discarded: int = 0
    open_event: asyncio.Event = field(default_factory=asyncio.Event)
    open_response_body: bytes = b""
    response_queue: asyncio.Queue[bytes] = field(default_factory=lambda: asyncio.Queue(_QUEUE_LIMIT))
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def receive(self, body: bytes) -> None:
        """Keep CSPB open for observation without starving the call reader."""
        if self.channel_type is ChannelType.CSPB:
            self.discarded += 1
            return

        self.response_queue.put_nowait(body)
