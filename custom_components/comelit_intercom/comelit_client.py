"""Comelit ICONA Bridge client library."""

import asyncio
import json
import logging
import struct
import time
from dataclasses import dataclass
from enum import IntEnum

# Protocol Constants
ICONA_BRIDGE_PORT = 64100  # TCP port for ICONA Bridge protocol

HEADER_MAGIC = b"\x00\x06"  # All messages start with these magic bytes
HEADER_SIZE = 8  # Fixed header size: magic(2) + length(2) + request_id(2) + padding(2)


class MessageType(IntEnum):
    """Binary message types used in the protocol"""

    COMMAND = 0xABCD  # Opens a channel
    END = 0x01EF  # Closes a channel


class ViperChannelType(IntEnum):
    """Channel type IDs for JSON messages"""

    SERVER_INFO = 20
    UAUT = 2
    UCFG = 3


class Channel:
    """Channel names"""

    UAUT = "UAUT"
    UCFG = "UCFG"
    INFO = "INFO"


@dataclass
class ChannelData:
    """Tracks open channel state"""

    channel: str
    id: int
    sequence: int


_WIRE_TYPES = {"UAUT": 7, "UCFG": 2, "INFO": 20}
_OPEN_SEQUENCE = 2
_RESPONSE_HEADER = struct.Struct("<2xHH2x")
_CHANNEL_REPLY = struct.Struct("<HH")
_OPEN_REPLY = struct.Struct("<HH4xH")


class IconaBridgeClient:
    """Python implementation of Comelit ICONA Bridge client"""

    def __init__(
        self,
        host: str,
        port: int = ICONA_BRIDGE_PORT,
        logger: logging.Logger | None = None,
    ):
        self.host = host
        self.port = port
        self.logger = logger or logging.getLogger(__name__)
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.open_channels: dict[str, ChannelData] = {}

        # Start with a semi-random request ID to avoid conflicts
        # The device tracks requests by ID, so we need unique values.
        # Use time.monotonic() so this works without a running event loop.
        self.request_id = 8000 + int(time.monotonic() * 10) % 1000

    async def connect(self):
        """Connect to the ICONA Bridge"""
        self.logger.info(f"Connecting to {self.host}:{self.port}")

        try:
            # Try asyncio connection with timeout
            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port), timeout=10.0
            )
            self.logger.info("Connected")

        except TimeoutError as e:
            self.logger.error(f"Connection timeout to {self.host}:{self.port}")

            raise ConnectionError(
                f"Connection timeout to {self.host}:{self.port}"
            ) from e

    async def shutdown(self):
        """Close the connection"""
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()
            self.logger.info("Connection closed")

    def _create_header(self, body_length: int, request_id: int = 0) -> bytes:
        """Create 8-byte message header

        Header structure:
        [0:2] Magic bytes (0x00 0x06)
        [2:4] Body length (little-endian uint16)
        [4:6] Request ID (little-endian uint16) - 0 for binary commands
        [6:8] Padding (always 0x00 0x00)
        """
        header = bytearray(8)
        header[0:2] = HEADER_MAGIC
        header[2:4] = struct.pack(
            "<H", body_length
        )  # '<H' = little-endian unsigned short
        header[4:6] = struct.pack("<H", request_id)
        header[6:8] = b"\x00\x00"  # Required padding
        return bytes(header)

    def _create_json_packet(self, request_id: int, data: dict) -> bytes:
        """Create a JSON message packet"""
        json_str = json.dumps(data, separators=(",", ":"))
        json_bytes = json_str.encode("utf-8")
        header = self._create_header(len(json_bytes), request_id)
        return header + json_bytes

    def _create_command_packet(
        self,
        request_id: int,
        seq: int,
        msg_type: int,
        channel: str | None = None,
    ) -> bytes:
        body = struct.pack("<HH", msg_type, seq)

        if channel:
            body += struct.pack("<I4sxHx", _WIRE_TYPES[channel], channel.encode("ascii"), request_id)

        return self._create_header(len(body)) + body

    async def _write_packet(self, packet: bytes):
        self.writer.write(packet)
        await self.writer.drain()

    async def _read_response(self) -> dict | None:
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

    async def _open_channel(
        self, channel: str
    ) -> ChannelData:
        if channel in self.open_channels:
            return self.open_channels[channel]

        self.request_id += 1
        await self._write_packet(self._create_command_packet(
            self.request_id, 1, MessageType.COMMAND, channel
        ))

        response = await self._read_response()

        if not response or response.get("sequence") != _OPEN_SEQUENCE:
            raise ConnectionError(f"Failed to open channel {channel}")

        opened = ChannelData(channel, response.get("channel_id") or self.request_id, _OPEN_SEQUENCE)
        self.open_channels[channel] = opened

        return opened

    async def _close_channel(self, channel_data: ChannelData) -> bool:
        """Close a communication channel"""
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

    async def authenticate(self, token: str) -> int:
        """Authenticate with the ICONA Bridge

        Returns:
            200: Success
            403: Invalid token
            500: Server error or no response
        """
        # Open authentication channel
        channel = await self._open_channel(Channel.UAUT)

        # Build authentication message
        # The 'message-id' field must be numeric 2, not the string channel name
        # This is a quirk of the protocol - different contexts use different ID types
        auth_data = {
            "message": "access",
            "user-token": token,
            "message-type": "request",
            "message-id": 2,  # Must be 2, not ViperChannelType.UAUT
        }
        packet = self._create_json_packet(channel.id, auth_data)
        await self._write_packet(packet)

        # Read authentication response
        response = await self._read_response()
        if response and response["type"] == "json":
            code = response["data"].get("response-code", 500)
            await self._close_channel(channel)
            return code

        # No valid response received
        await self._close_channel(channel)
        return 500

    async def get_config(self, addressbooks: str = "all") -> dict | None:
        """Get configuration from the device"""
        # Open config channel
        channel = await self._open_channel(Channel.UCFG)

        # Send get-configuration message
        config_data = {
            "message": "get-configuration",
            "addressbooks": addressbooks,
            "message-type": "request",
            "message-id": ViperChannelType.UCFG,
        }
        packet = self._create_json_packet(channel.id, config_data)
        await self._write_packet(packet)

        # Read response
        response = await self._read_response()
        if response and response["type"] == "json":
            await self._close_channel(channel)
            return response["data"]

        await self._close_channel(channel)
        return None

    async def get_server_info(self) -> dict | None:
        """Fetch server-info (model, firmware, serial, capabilities)."""
        channel = await self._open_channel(Channel.INFO)
        info_data = {
            "message": "server-info",
            "message-type": "request",
            "message-id": ViperChannelType.SERVER_INFO,
        }
        packet = self._create_json_packet(channel.id, info_data)
        await self._write_packet(packet)

        response = await self._read_response()
        if response and response["type"] == "json":
            await self._close_channel(channel)
            return response["data"]
        await self._close_channel(channel)
        return None


def _channel_reply(body: bytes) -> dict | None:
    if len(body) < _CHANNEL_REPLY.size:
        return None

    kind, sequence = _CHANNEL_REPLY.unpack_from(body)

    if kind == MessageType.END:
        return {"type": "binary", "sequence": sequence}

    if kind == MessageType.COMMAND and len(body) >= _OPEN_REPLY.size:
        return {"type": "binary", "sequence": sequence, "channel_id": _OPEN_REPLY.unpack_from(body)[-1]}

    return None
