"""Comelit ICONA Bridge client library."""

import asyncio
import json
import logging
import struct
import time
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from .const import DEFAULT_PORT
from .icona.channels import ChannelType, ViperMessageId
from .icona.const import initial_request_id
from .icona.protocol import HEADER_SIZE, MessageType, encode_header, encode_json_message

type _Message = Literal["access", "get-configuration", "server-info"]


class Channel(StrEnum):
    """Limit the configuration client to non-actuating channels."""

    UAUT = "UAUT"
    UCFG = "UCFG"
    INFO = "INFO"


@dataclass
class ChannelData:
    """Tracks open channel state"""

    channel: Channel
    id: int
    sequence: int


_CONNECT_SECONDS = 10.0
_READ_SECONDS = 10.0
_CLOSE_SECONDS = 1.0
_AUTH_FAILURE = 500
_COMMAND_SEQUENCE = 1
_OPEN_SEQUENCE = 2
_RESPONSE_HEADER = struct.Struct("<2xHH2x")
_CHANNEL_REPLY = struct.Struct("<HH")
_OPEN_REPLY = struct.Struct("<HH4xH")


class IconaBridgeClient:
    """Python implementation of Comelit ICONA Bridge client"""

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        logger: logging.Logger | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.logger = logger or logging.getLogger(__name__)
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.open_channels: dict[Channel, ChannelData] = {}

        self.request_id = initial_request_id(time.monotonic())

    async def connect(self) -> None:
        """Open a configuration connection before authenticating."""
        self.reader, self.writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port), timeout=_CONNECT_SECONDS
        )

    async def shutdown(self) -> None:
        """Discard channel IDs before waiting for the old socket to close."""
        self.open_channels.clear()
        writer, self.writer = self.writer, None
        self.reader = None

        if writer is None:
            return

        writer.close()

        if asyncio.current_task().cancelling():
            writer.transport.abort()
            return

        try:
            async with asyncio.timeout(_CLOSE_SECONDS):
                await writer.wait_closed()
        except OSError:
            writer.transport.abort()

    async def authenticate(self, token: str) -> int:
        """Check the paired token and return the monitor's access status."""
        return _auth_status(
            await self._request(Channel.UAUT, ViperMessageId.UAUT, "access", {"user-token": token})
        )

    async def get_config(self) -> dict | None:
        """Read the VIP configuration including both relay address books."""
        return await self._request(
            Channel.UCFG, ViperMessageId.UCFG, "get-configuration", {"addressbooks": "all"}
        )

    async def get_server_info(self) -> dict | None:
        """Read the model and firmware for the device registry."""
        return await self._request(Channel.INFO, ViperMessageId.SERVER_INFO, "server-info", {})

    async def _request(
        self, name: Channel, message_id: ViperMessageId, message: _Message, fields: dict
    ) -> dict | None:
        channel = await self._open_channel(name)
        body = {"message": message, **fields, "message-type": "request", "message-id": message_id}
        await self._write_packet(encode_json_message(body, channel.id))

        response = await self._read_response()
        await self._close_channel(channel)

        return response["data"] if response and response["type"] == "json" else None

    def _create_command_packet(
        self,
        request_id: int,
        seq: int,
        msg_type: MessageType,
        channel: Channel | None = None,
    ) -> bytes:
        body = struct.pack("<HH", msg_type, seq)

        if channel:
            body += struct.pack(
                "<I4sxHx", ChannelType[channel], channel.encode("ascii"), request_id
            )

        return encode_header(len(body)) + body

    async def _write_packet(self, packet: bytes) -> None:
        self.writer.write(packet)
        await self.writer.drain()

    async def _read_response(self) -> dict | None:
        async with asyncio.timeout(_READ_SECONDS):
            return await self._read_packet()

    async def _read_packet(self) -> dict | None:
        header = await self.reader.readexactly(HEADER_SIZE)
        length, request_id = _RESPONSE_HEADER.unpack(header)

        if not length:
            return None

        body = await self.reader.readexactly(length)

        if not request_id:
            return _channel_reply(body)

        if body.startswith(b"{"):
            return {"type": "json", "data": json.loads(body)}

        return {"type": "binary_data", "data": body}

    async def _open_channel(self, channel: Channel) -> ChannelData:
        if channel in self.open_channels:
            return self.open_channels[channel]

        self.request_id += 1

        await self._write_packet(
            self._create_command_packet(
                self.request_id, _COMMAND_SEQUENCE, MessageType.COMMAND, channel
            )
        )

        response = await self._read_response()

        if not response or response.get("sequence") != _OPEN_SEQUENCE:
            raise ConnectionError(f"Failed to open channel {channel}")

        opened = ChannelData(channel, response.get("channel_id") or self.request_id, _OPEN_SEQUENCE)
        self.open_channels[channel] = opened

        return opened

    async def _close_channel(self, channel_data: ChannelData) -> bool:
        channel_data.sequence += 1

        packet = self._create_command_packet(
            channel_data.id, channel_data.sequence, MessageType.END
        )
        await self._write_packet(packet)

        response = await self._read_response()
        if response and response["type"] == "binary":
            del self.open_channels[channel_data.channel]
            self.logger.debug(f"Closed channel {channel_data.channel}")
            return True
        return False


def _auth_status(reply: dict | None) -> int:
    status = reply.get("response-code") if isinstance(reply, dict) else None
    return status if isinstance(status, int) else _AUTH_FAILURE


def _channel_reply(body: bytes) -> dict | None:
    if len(body) < _CHANNEL_REPLY.size:
        return None

    kind, sequence = _CHANNEL_REPLY.unpack_from(body)

    if kind == MessageType.END:
        return {"type": "binary", "sequence": sequence}

    if kind == MessageType.COMMAND and len(body) >= _OPEN_REPLY.size:
        return {
            "type": "binary",
            "sequence": sequence,
            "channel_id": _OPEN_REPLY.unpack_from(body)[-1],
        }

    return None
