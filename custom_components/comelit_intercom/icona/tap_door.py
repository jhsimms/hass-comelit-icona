"""TAP bodies for the held CTPP channel on MSVF monitors."""

import struct

from .protocol import MessageType

STAMP_STRIDE = 4  # Reserve the seed and three TAP wire stamps.

_HEADER = struct.Struct("<HI")
_SIZE = struct.Struct(">H")
_TRAILER = struct.Struct("<4s10s10s")
_REGISTRATION = struct.Struct("<2sH10sHx")
_REQUEST = struct.Struct("<2s10sB")

_REGISTER = bytes.fromhex("0040")
_OPEN = bytes.fromhex("002d")
_BROADCAST = bytes.fromhex("ffffffff")
_LEASE = 0x0E10
_ALIGNMENT = 4
_CID_MASK = 0xFFFF
_STAMP_MASK = 0xFFFFFFFF

_REGISTER_STEP = 1
_PAIR_STEP = 2
_REQUEST_STEP = 3


def build_peer_open_frames(
    home: str, sub: str, address: str, output: int, seed: int
) -> tuple[bytes, tuple[bytes, ...]]:
    """Preserve both captured pairs as part of the same TAP transaction."""
    registration = _registration(home, sub, seed)
    return registration, _pulse(home, address, output, seed)


def _registration(home: str, sub: str, seed: int) -> bytes:
    local = (home + sub).encode("ascii")
    payload = _REGISTRATION.pack(_REGISTER, seed & _CID_MASK, local, _LEASE)

    return _frame(MessageType.OPEN_DOOR_INIT, seed + _REGISTER_STEP, payload, local, home.encode("ascii"))


def _pulse(home: str, address: str, output: int, seed: int) -> tuple[bytes, ...]:
    destination = f"{home}{output}".encode("ascii")
    source = address.encode("ascii")

    pair = (
        _frame(MessageType.OPEN_DOOR, seed + _PAIR_STEP, b"", destination, source),
        _frame(MessageType.OPEN_DOOR_CONFIRM, seed + _PAIR_STEP, b"", destination, source),
    )

    request = _REQUEST.pack(_OPEN, source, output)
    init = _frame(MessageType.OPEN_DOOR_INIT, seed + _REQUEST_STEP, request, destination, source)

    return *pair, init, *pair


def _frame(opcode: MessageType, stamp: int, payload: bytes, destination: bytes, source: bytes) -> bytes:
    return (
        _HEADER.pack(opcode, stamp & _STAMP_MASK)
        + _SIZE.pack(len(payload))
        + payload
        + bytes(-len(payload) % _ALIGNMENT)
        + _TRAILER.pack(_BROADCAST, destination, source)
    )
