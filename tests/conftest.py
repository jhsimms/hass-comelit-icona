"""In-memory ICONA monitor based on PROTOCOL.md §§1–7."""

import asyncio
import json
import struct
from unittest.mock import Mock

import pytest

HOST = "monitor.invalid"
MOVED = "moved.invalid"
SERIAL = "EX-TEST-123"
TOKEN = "ab" * 16
PORT = 64100
_HEADER = struct.Struct("<2sHHxx")
_MAGIC = b"\x00\x06"

_OPEN = bytes.fromhex("cdab 0100")
_OPEN_ACK = bytes.fromhex("cdab 0200 04000000")

_CLOSE = bytes.fromhex("ef01")
_CLOSE_ACK = bytes.fromhex("ef01 0400 04000000 00000000")

_REQUEST_OFFSET = 12
_INIT = bytes.fromhex("c018")
_FLAGS = slice(6, 10)
_REGISTRATION = bytes.fromhex("0011 0040")
_ACK = bytes.fromhex("0018")
_STAMP = slice(2, 6)
_RENEW = bytes.fromhex("6018 04030201 0010")
_OK = 200
_DENIED = 403


class Monitor:
    """Record across connections because a retry can switch clients."""

    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.connections = 0
        self.vip = _vip()
        self.info = {"model": "MSVF", "version": "2.1.0", "serial-code": SERIAL}

    @property
    def control(self) -> list[bytes]:
        """Keep registration ACKs because they share the relay opcodes."""
        return [body for packet in self.frames if _is_control(body := _body(packet))]

    async def connect(self, host: str, port: int) -> tuple[asyncio.StreamReader, Mock]:
        """Replace asyncio.open_connection without allocating a socket."""
        assert host in (HOST, MOVED) and port == PORT
        self.connections += 1

        reader = self.reader = asyncio.StreamReader()

        writer = Mock(spec=asyncio.StreamWriter)
        writer.transport.get_extra_info.return_value = None
        writer.is_closing.return_value = False
        writer.write.side_effect = lambda packet: self._receive(reader, packet)
        self.writer = writer

        return reader, writer

    def inject(self, body: bytes, channel: int = 0) -> None:
        """Unsolicited events can arrive between unrelated channel replies."""
        self.reader.feed_data(_HEADER.pack(_MAGIC, len(body), channel) + body)

    def _receive(self, reader: asyncio.StreamReader, packet: bytes) -> None:
        self.frames.append(packet)

        magic, length, channel = _HEADER.unpack_from(packet)
        body = _body(packet)
        assert magic == _MAGIC and length == len(body)

        for response in self._responses(body):
            reply_channel = 0 if body.startswith((_OPEN, _CLOSE)) else channel
            reader.feed_data(
                _HEADER.pack(_MAGIC, len(response), reply_channel) + response
            )

    def _responses(self, body: bytes) -> tuple[bytes, ...]:
        if body.startswith(_OPEN):
            return (_OPEN_ACK + _request_id(body) + b"\0\0",)

        if body.startswith(_CLOSE):
            return (_CLOSE_ACK,)

        if body.startswith(b"{"):
            return (json.dumps(self._json(json.loads(body))).encode(),)

        if body.startswith(_INIT) and body[_FLAGS] == _REGISTRATION:
            return _ACK + body[_STAMP] + bytes.fromhex("0000"), _RENEW

        return ()

    def _json(self, request: dict) -> dict:
        match request["message"]:
            case "access":
                return {
                    "response-code": _OK if request["user-token"] == TOKEN else _DENIED
                }
            case "server-info":
                return self.info
            case "get-configuration":
                return {"vip": self.vip}
            case _:
                pytest.fail("Unexpected monitor operation")


@pytest.fixture
def monitor(monkeypatch: pytest.MonkeyPatch) -> Monitor:
    """Patch the common transport so a fallback connection cannot escape recording."""
    device = Monitor()
    monkeypatch.setattr(asyncio, "open_connection", device.connect)

    return device


def _body(packet: bytes) -> bytes:
    return packet[_HEADER.size :]


def _is_control(body: bytes) -> bool:
    return not body.startswith((_OPEN, _CLOSE, b"{"))


def _request_id(body: bytes) -> bytes:
    return body[_REQUEST_OFFSET : _REQUEST_OFFSET + struct.calcsize("<H")]


def _vip() -> dict:
    return {
        "apt-address": "SB000001",
        "apt-subaddress": 1,
        "user-parameters": {
            "opendoor-address-book": [
                {"name": "Gate", "apt-address": "SB100001", "output-index": 1},
            ],
            "opendoor-actions": [{"action": "peer", "output-index": 1}],
            "actuator-address-book": [
                {"name": "Gate", "apt-address": "SBIO0255", "output-index": 1},
            ],
        },
    }
