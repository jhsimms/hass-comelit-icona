"""One framed TCP transport for configuration and persistent ICONA control."""

from __future__ import annotations

import asyncio
import logging
import socket
import struct
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager

from .channels import Channel, ChannelType, ViperMessageId
from .const import initial_request_id
from .exceptions import ConnectionComelitError, ProtocolError
from .protocol import (
    HEADER_MAGIC,
    HEADER_SIZE,
    ICONA_BRIDGE_PORT,
    MessageType,
    decode_header,
    decode_json_body,
    encode_channel_close,
    encode_channel_open,
    encode_channel_open_response,
    encode_header,
    encode_json_message,
    is_json_body,
)

CONNECT_TIMEOUT = 10
READ_TIMEOUT = 10
IDLE_TIMEOUT = 300

_LOGGER = logging.getLogger(__name__)
_CLOSE_SECONDS = 1.0
_MAX_ID = 0xFFFF

_OPEN_SEQUENCE = 1
_OPEN_ACK = 2

_CLOSE_SEQUENCE = 3
_PEER_CLOSE = 2
_CLOSE_ACK = 4
_CONTROL = struct.Struct("<HHIH")
_DEVICE_OPEN = struct.Struct("<8x4sH")
_END_ACK = struct.Struct("<HHIHxx")
_DENIED = 500
_KEEPALIVE = (("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 10), ("TCP_KEEPCNT", 3))


class IconaBridgeClient:
    """Multiplex one monitor connection by the IDs echoed in channel replies."""

    def __init__(
        self, host: str, port: int = ICONA_BRIDGE_PORT, *,
        on_frame: Callable[[str, bytes], None] | None = None,
    ) -> None:
        self._on_frame = on_frame
        self.host = host
        self.port = port
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._receive_task: asyncio.Task | None = None

        self._channels: dict[str, Channel] = {}
        self._request_id = 0

    @property
    def connected(self) -> bool:
        """A failed reader invalidates the socket even before the OS closes it."""
        return self._writer is not None and not self._writer.is_closing()

    async def connect(self) -> None:
        """Start a fresh connection without carrying over channel identities."""
        await self.disconnect()

        try:
            async with asyncio.timeout(CONNECT_TIMEOUT):
                self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
                _keepalive(self._writer)
        except OSError as err:
            await self.disconnect()

            raise ConnectionComelitError("Monitor connection failed") from err

        self._request_id = initial_request_id(asyncio.get_running_loop().time())
        self._receive_task = asyncio.create_task(self._receive_loop())

    async def disconnect(self) -> None:
        """Invalidate pending operations before waiting for TCP shutdown."""
        writer = self._invalidate()
        task, self._receive_task = self._receive_task, None

        if task and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        if writer:
            await _finish_close(writer)

    async def authenticate(self, token: str) -> int:
        """Return the monitor response code without exposing the credential."""
        response = await self._request(ChannelType.UAUT, ViperMessageId.UAUT, "access", {"user-token": token})
        return response.get("response-code", _DENIED)

    async def get_config(self) -> dict:
        """Read all address books before selecting a physical output."""
        return await self._request(ChannelType.UCFG, ViperMessageId.UCFG, "get-configuration", {"addressbooks": "all"})

    async def get_server_info(self) -> dict:
        """Read the hardware identity and firmware revision."""
        return await self._request(ChannelType.INFO, ViperMessageId.SERVER_INFO, "server-info", {})

    def get_channel(self, name: str) -> Channel | None:
        """Exclude pending and revoked handles from new operations."""
        channel = self._channels.get(name)
        return channel if channel and channel.is_open else None

    async def open_channel(
        self, name: str, channel_type: ChannelType, extra_data: str | None = None,
        trailing_byte: int = 0, wire_name: str | None = None,
    ) -> Channel:
        """Reserve an ID before writing so even an immediate reply can match."""
        if name in self._channels:
            raise ProtocolError("Channel already reserved")

        channel = Channel(name, channel_type, self._next_request_id())
        self._channels[name] = channel

        packet = encode_channel_open(wire_name or name, channel_type, _OPEN_SEQUENCE,
                                     channel.request_id, extra_data, trailing_byte)

        return await self._open(channel, packet)

    async def close_channel(self, name: str) -> None:
        """Release the handle before sending END to prevent further writes."""
        channel = self.get_channel(name)

        if channel:
            self.remove_channel(name)

            async with _operation():
                await self._write(encode_channel_close(_CLOSE_SEQUENCE, channel.server_channel_id))

    def remove_channel(self, name: str) -> None:
        """Wake pending readers even for a device-initiated close."""
        if channel := self._channels.pop(name, None):
            channel.is_open = False
            channel.open_event.set()
            channel.response_queue.shutdown(immediate=True)

            if channel.discarded:
                _LOGGER.debug("Discarded %d unread CSPB frames", channel.discarded)

    def register_placeholder_channel(self, name: str) -> Channel:
        """Reserve a channel for a device-initiated open."""
        channel = Channel(name, ChannelType.UAUT, 0)
        self._channels[name] = channel

        return channel

    async def send_json(self, channel: Channel, msg: dict) -> dict:
        """Serialize exchanges because JSON replies identify just the channel."""
        try:
            async with _operation(), channel.send_lock:
                self._require_current(channel)
                await self._write(encode_json_message(msg, channel.server_channel_id))

                return _json_reply(await channel.response_queue.get())
        except BaseException:
            self._discard(channel)

            raise

    async def send_binary(self, channel: Channel, data: bytes) -> None:
        """Bound binary writes including backpressure from the monitor."""
        async with _operation():
            await self.write_binary(channel, data)

    def write_binary(self, channel: Channel, data: bytes) -> Awaitable[None]:
        """Separate enqueue from drain so a failed drain still counts as a write."""
        self._require_current(channel)
        return self._write(encode_header(len(data), channel.server_channel_id) + data)

    async def read_response(self, channel: Channel, timeout: float = READ_TIMEOUT) -> bytes | None:
        """Read a channel frame within the caller's budget."""
        try:
            async with asyncio.timeout(timeout):
                return await channel.response_queue.get()
        except TimeoutError:
            return None
        except asyncio.QueueShutDown as err:
            raise ConnectionComelitError("Channel closed") from err

    def write_media(self, data: bytes) -> bool:
        """Keep the dormant media writer tied to the active socket."""
        if not self.connected:
            return False

        self._writer.write(data)

        return True

    async def _request(self, kind: ChannelType, identifier: ViperMessageId, message: str, fields: dict) -> dict:
        async with _operation():
            channel = await self.open_channel(kind.name, kind)

            try:
                return await self.send_json(channel, {
                    "message": message, "message-id": identifier, "message-type": "request", **fields,
                })
            finally:
                if self.get_channel(kind.name) is channel:
                    await self.close_channel(kind.name)

    async def _open(self, channel: Channel, packet: bytes) -> Channel:
        try:
            async with _operation():
                await self._write(packet)
                await channel.open_event.wait()
                self._require_current(channel)

                return channel
        except BaseException:
            self._discard(channel)

            raise

    def _discard(self, channel: Channel) -> None:
        if self._channels.get(channel.name) is channel:
            self.remove_channel(channel.name)

    def _require_current(self, channel: Channel) -> None:
        if self.get_channel(channel.name) is not channel:
            raise ProtocolError("Channel closed")

    def _write(self, packet: bytes) -> Awaitable[None]:
        if self._writer is None:
            raise ConnectionComelitError("Disconnected")

        self._writer.write(packet)

        return self._writer.drain()

    def _invalidate(self) -> asyncio.StreamWriter | None:
        for name in tuple(self._channels):
            self.remove_channel(name)

        self._reader = None
        writer, self._writer = self._writer, None

        if writer:
            writer.close()

        return writer

    def _next_request_id(self) -> int:
        reserved = {ch.request_id for ch in self._channels.values()}
        reserved.update(ch.server_channel_id for ch in self._channels.values())

        for _ in range(_MAX_ID):
            self._request_id = self._request_id % _MAX_ID + 1

            if self._request_id not in reserved:
                return self._request_id

        raise ProtocolError("No free channel IDs")

    async def _receive_loop(self) -> None:
        try:
            while self.connected:
                async with asyncio.timeout(IDLE_TIMEOUT):
                    identifier, body = await self._read_packet()

                if self._on_frame:
                    self._on_frame(self._channel_name(identifier), body)

                await self._dispatch(identifier, body)
        except (OSError, EOFError, ProtocolError, asyncio.QueueFull, ValueError):
            self._invalidate()

    async def _read_packet(self) -> tuple[int, bytes]:
        header = await self._reader.readexactly(HEADER_SIZE)

        if not header.startswith(HEADER_MAGIC):
            raise ProtocolError("Invalid ICONA header")

        length, identifier = decode_header(header)

        return identifier, await self._reader.readexactly(length)

    async def _dispatch(self, identifier: int, body: bytes) -> None:
        if identifier:
            if channel := self._by_id(identifier):
                channel.receive(body)
            return

        if len(body) < _CONTROL.size:
            return

        kind, sequence, subtype, key = _CONTROL.unpack_from(body)

        if kind == MessageType.COMMAND and sequence == _OPEN_ACK:
            self._accept_open(key, body)
        elif kind == MessageType.COMMAND and sequence == _OPEN_SEQUENCE:
            await self._device_open(body)
        elif kind == MessageType.END and subtype == _PEER_CLOSE:
            await self._device_close(key)

    def _channel_name(self, identifier: int) -> str:
        if not identifier:
            return "control"

        channel = self._by_id(identifier)

        return channel.name if channel else f"unknown-{identifier}"

    def _by_id(self, identifier: int) -> Channel | None:
        return next((ch for ch in self._channels.values() if ch.server_channel_id == identifier and ch.is_open), None)

    def _accept_open(self, key: int, body: bytes) -> None:
        for channel in self._channels.values():
            if key and key == channel.request_id and not channel.is_open:
                _activate(channel, key, body)
                return

    async def _device_open(self, body: bytes) -> None:
        if len(body) < _DEVICE_OPEN.size:
            return

        name, key = _DEVICE_OPEN.unpack_from(body)

        for channel in self._channels.values():
            if not channel.request_id and not channel.is_open and channel.name.partition("_")[0].encode() == name:
                _activate(channel, key, body)

                async with asyncio.timeout(READ_TIMEOUT):
                    await self._write(encode_channel_open_response(key))

                return

    async def _device_close(self, key: int) -> None:
        if channel := self._by_id(key):
            self.remove_channel(channel.name)

        body = _END_ACK.pack(MessageType.END, _CLOSE_ACK, _CLOSE_ACK, key)

        async with asyncio.timeout(READ_TIMEOUT):
            await self._write(encode_header(len(body)) + body)


@asynccontextmanager
async def _operation():
    try:
        async with asyncio.timeout(READ_TIMEOUT):
            yield
    except (OSError, asyncio.QueueShutDown) as err:
        raise ConnectionComelitError("Monitor operation failed") from err


async def _finish_close(writer: asyncio.StreamWriter) -> None:
    if asyncio.current_task().cancelling():
        writer.transport.abort()
        return

    try:
        async with asyncio.timeout(_CLOSE_SECONDS):
            await writer.wait_closed()
    except OSError:
        writer.transport.abort()


def _keepalive(writer: asyncio.StreamWriter) -> None:
    if sock := writer.transport.get_extra_info("socket"):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        for option, value in _KEEPALIVE:
            if hasattr(socket, option):
                sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, option), value)


def _activate(channel: Channel, identifier: int, body: bytes) -> None:
    channel.server_channel_id = identifier
    channel.is_open = True
    channel.open_response_body = body
    channel.open_event.set()


def _json_reply(body: bytes) -> dict:
    if is_json_body(body) and isinstance(reply := decode_json_body(body), dict):
        return reply

    raise ProtocolError("Invalid JSON response")
