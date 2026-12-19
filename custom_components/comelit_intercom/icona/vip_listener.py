"""Local VIP call handling adapted from antoiba86/hass-comelit-intercom-local."""

from __future__ import annotations

import asyncio
import logging
import re
import struct
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from .channels import Channel
from .client import IconaBridgeClient
from .exceptions import ComelitError, ProtocolError
from .protocol import encode_call_response_ack, encode_ctpp_init

# CTPP prefixes sent by the device.
PREFIX_ACK = 0x1800
PREFIX_CONFIRM = 0x1820
PREFIX_VIDEO_EVENT = 0x1840
PREFIX_VIP_EVENT = 0x1860
PREFIX_CALL_INIT = 0x18C0

# VIP FSM action codes (carried in 0x1860 messages).
ACTION_IDLE = 0x0000
ACTION_IN_ALERTING = 0x0001  # incoming call / doorbell ring
ACTION_REGISTRATION_RENEWAL = 0x0010

MIN_MSG_SIZE = 8

_LOGGER = logging.getLogger(__name__)
_VIP_ACK_TS_INCR = 0x01010000
_TAG_DIRECTION = 0x80
_STAMP_BYTES = struct.Struct("<HBB")
_ACTION = struct.Struct(">6xH")
_FLAGS = struct.Struct(">8xH")
_HEAD = struct.Struct("<HI")
_STAMP_MASK = 0xFFFFFFFF
_DEDUP_WINDOW = 8.0
_MISSED_WINDOW = 45.0
_ENTRANCE_TAG = b"PP"
_FLOOR_TAG = b"FF"
_MARKER = bytes.fromhex("ffffffff")
_TAG_SIZE = len(_FLOOR_TAG)
_INIT_PREFIX = struct.pack("<H", PREFIX_CALL_INIT)
_TAP_FLAGS = (0x0040, 0x002D)

# Generic VIP address matcher — works for both numeric 6742W addresses
# (00000100) and SB-prefixed 6741W addresses (SB100001).
_ADDR_RE = re.compile(rb"(?:SB)?[0-9A-Fa-f]{6,9}")


@dataclass(frozen=True)
class Call:
    """Keep the panel address separate from the actual floor caller."""

    wire: str
    caller: str
    started: float


@dataclass
class CallHistory:
    """Retain retransmission history across registration and socket changes."""

    last: Call | None = None
    fired: dict[tuple[str, str], float] = field(default_factory=dict)


def parse_ctpp_message(data: bytes) -> dict | None:
    """Parse a binary CTPP message into its components (model-agnostic)."""
    if len(data) < MIN_MSG_SIZE:
        return None

    prefix, timestamp = _HEAD.unpack_from(data)
    marker = data.rfind(_MARKER, MIN_MSG_SIZE)

    return {
        "prefix": prefix,
        "timestamp": timestamp,
        "action": _ACTION.unpack_from(data)[0],
        "flags": _FLAGS.unpack_from(data)[0] if len(data) >= _FLAGS.size else None,
        "addresses": [part.decode("ascii") for part in _ADDR_RE.findall(data[MIN_MSG_SIZE:])],
        "call_tag": data[marker - _TAG_SIZE : marker] if marker >= MIN_MSG_SIZE + _TAG_SIZE else None,
    }


def _extract_caller(addresses: list[str], our_apt: str) -> str:
    """Pick the caller (doorbell) address from a message's addresses.

    Prefer the first address that isn't our own apartment; fall back to the
    first address found. Mirrors the old local_events heuristic so the caller
    passed to ``address_matches`` identifies the entrance/panel that rang.
    """
    our_prefix = our_apt[:6] if our_apt else ""
    for a in addresses:
        if a and (not our_prefix or not a.upper().startswith(our_prefix.upper())):
            return a
    return addresses[0] if addresses else ""


class VipEventListener:
    """Listens for VIP ring events on the shared client's CTPP channel."""

    def __init__(self, client: IconaBridgeClient, channel: Channel, apt: str, sub: int,
                 on_ring: Callable[[dict], None], history: CallHistory, on_loss: Callable[[], None]) -> None:
        self._client = client
        self._channel = channel
        self._apt = apt
        self._sub = sub
        self._our_addr = f"{apt}{sub}"

        self._on_ring = on_ring
        self._history = history
        self._on_loss = on_loss
        self._stamp = 0
        self._ack_seen = False

        self._ready = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def running(self) -> bool:
        """Connectivity requires a live reader and an open channel."""
        return self._channel.is_open and self._task is not None and not self._task.done()

    async def register(self, stamp: int) -> None:
        """Keep reading calls while waiting for the matching ACK and renewal."""
        self._stamp = stamp
        self._ack_seen = False
        self._ready.clear()

        if self._task is None:
            self._task = asyncio.create_task(self._listen_loop())

        await self._client.send_binary(self._channel, encode_ctpp_init(self._apt, self._sub, stamp))
        await self._ready.wait()

        if not self.running or not self._ack_seen:
            raise ProtocolError("CTPP registration lost")

    async def stop(self) -> None:
        """Join the reader before releasing its socket."""
        task, self._task = self._task, None

        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _listen_loop(self) -> None:
        try:
            while True:
                await self._process_message(await self._channel.response_queue.get())
        except (asyncio.QueueShutDown, ComelitError, OSError):
            _LOGGER.debug("CTPP channel unavailable")
        except Exception:
            _LOGGER.warning("CTPP reader failed")
        finally:
            self._ack_seen = False
            self._ready.set()

            if self._task is not None:
                self._on_loss()

    async def _process_message(self, data: bytes) -> None:
        msg = parse_ctpp_message(data)

        if _ignore_frame(data, msg):
            return

        kind = msg["prefix"], msg["action"]

        if kind == (PREFIX_ACK, ACTION_IDLE) and _matches_stamp(self._stamp, msg["timestamp"]):
            self._ack_seen = True
        elif kind == (PREFIX_VIP_EVENT, ACTION_REGISTRATION_RENEWAL):
            await self._renewal(msg["addresses"])
        elif msg["prefix"] == PREFIX_CALL_INIT or kind == (PREFIX_VIP_EVENT, ACTION_IN_ALERTING):
            self._ring(msg)
            await self._send_renewal_ack(msg["addresses"])
        elif kind == (PREFIX_VIDEO_EVENT, ACTION_IDLE):
            self._missed_call()

    async def _renewal(self, addresses: list[str]) -> None:
        await self._send_renewal_ack(addresses)

        if self._ack_seen:
            self._ready.set()

    def _ring(self, msg: dict) -> None:
        wire = _extract_caller(msg["addresses"], self._apt)
        now = time.monotonic()
        caller = _caller(msg["call_tag"], wire, self._apt, self._history.last, now)
        self._history.last = Call(wire, caller, now)
        self._fire(caller, "ring", now)

    def _missed_call(self) -> None:
        last, self._history.last = self._history.last, None

        now = time.monotonic()

        if last and now - last.started <= _MISSED_WINDOW:
            self._fire(last.caller, "missed_call", now)

    def _resolve_ack_addresses(self, addresses: list[str]) -> tuple[str, str]:
        """Derive caller/callee for a renewal ACK from the message's own addresses.

        The device embeds its own binary VIP address in the renewal, which can
        DIFFER from the apt-address the JSON config API returns (e.g. binary
        SB000003 vs config SB000006). If we ACK with the config address the
        device rejects it and stops pushing events, dropping the connection
        every renewal cycle (~120s). The full address (base + subaddress digit)
        appears twice and the base once, so we return (caller=full, callee=base),
        falling back to the config addresses when the shape doesn't match.
        """
        if len(addresses) >= 2:
            counts = {a: addresses.count(a) for a in set(addresses)}
            repeated = [a for a, n in counts.items() if n >= 2]
            solo = [a for a, n in counts.items() if n == 1]
            if repeated and solo:
                return repeated[0], solo[0]
            sorted_unique = sorted(set(addresses), key=len, reverse=True)
            if len(sorted_unique) >= 2:
                return sorted_unique[0], sorted_unique[-1]
        return self._our_addr, self._apt

    async def _send_renewal_ack(self, addresses: list[str]) -> None:
        caller, callee = self._resolve_ack_addresses(addresses)
        stamp = (self._stamp + _VIP_ACK_TS_INCR) & _STAMP_MASK

        for prefix in (PREFIX_ACK, PREFIX_CONFIRM):
            frame = encode_call_response_ack(caller, callee, stamp, prefix=prefix)
            await self._client.send_binary(self._channel, frame)

    def _fire(self, caller: str, event_type: Literal["ring", "missed_call"], now: float) -> None:
        key = event_type, _canonical(caller)

        if now - self._history.fired.get(key, -_DEDUP_WINDOW) < _DEDUP_WINDOW:
            return

        self._history.fired = {
            name: stamp for name, stamp in self._history.fired.items() if now - stamp < _DEDUP_WINDOW
        }
        self._history.fired[key] = now
        self._on_ring({"caller": caller, "source": "local", "event_type": event_type})


def _canonical(address: str) -> str:
    return address.removeprefix("S")


def _caller(tag: bytes | None, wire: str, home: str, last: Call | None, now: float) -> str:
    if tag == _FLOOR_TAG:
        return home

    if tag != _ENTRANCE_TAG and last and now - last.started < _DEDUP_WINDOW:
        if not wire or _canonical(last.wire) == _canonical(wire):
            return last.caller

    return wire


def _ignore_frame(data: bytes, msg: dict | None) -> bool:
    if not data.startswith(_INIT_PREFIX):
        return msg is None

    if msg and msg["call_tag"] in (_ENTRANCE_TAG, _FLOOR_TAG):
        return False

    if not msg or msg["flags"] not in _TAP_FLAGS:
        _LOGGER.warning("Unrecognized opcode 0x%04X length %d", PREFIX_CALL_INIT, len(data))

    return True


def _matches_stamp(sent: int, reply: int) -> bool:
    if sent == reply:
        return True

    tag, sequence, ack = _STAMP_BYTES.unpack(sent.to_bytes(_STAMP_BYTES.size, "little"))

    return _STAMP_BYTES.pack(tag ^ _TAG_DIRECTION, ack, sequence) == reply.to_bytes(_STAMP_BYTES.size, "little")
