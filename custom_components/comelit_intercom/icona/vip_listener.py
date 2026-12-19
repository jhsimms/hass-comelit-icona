"""Local VIP call handling adapted from antoiba86/hass-comelit-intercom-local."""

from __future__ import annotations

import asyncio
import logging
import re
import struct
import time
from collections import Counter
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
REGISTRATION_TIMEOUT = 5.0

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
_APARTMENT_PREFIX_LENGTH = 6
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
        "wire_caller": _wire_caller(data, marker),
        "call_tag": data[marker - _TAG_SIZE : marker] if marker >= MIN_MSG_SIZE + _TAG_SIZE else None,
    }


@dataclass
class Registration:
    """Track evidence for one handshake without retaining any payload."""

    stamp: int
    acknowledged: bool = False
    detail: str = ""

    def observe(self, msg: dict) -> str:
        """Keep calls independent from pending registration replies."""
        kind = msg["prefix"], msg["action"]

        if kind == (PREFIX_ACK, ACTION_IDLE):
            return self._ack(msg["timestamp"])

        if kind == (PREFIX_VIP_EVENT, ACTION_REGISTRATION_RENEWAL):
            return "renewal accepted" if self.acknowledged else "renewal before ACK"

        if msg["prefix"] == PREFIX_CALL_INIT or kind in (
            (PREFIX_VIDEO_EVENT, ACTION_IDLE), (PREFIX_VIP_EVENT, ACTION_IN_ALERTING)
        ):
            return "call traffic"

        reason = "unexpected opcode 0x{:04X} action 0x{:04X}".format(*kind)
        self.detail = self.detail or reason

        return reason

    def failure(self) -> str:
        """Explain which reply was still outstanding when the handshake ended."""
        missing = "no renewal" if self.acknowledged else "no ACK"
        return f"{missing}, {self.detail}" if self.detail else missing

    def _ack(self, received: int) -> str:
        directed = _directed_stamp(self.stamp)

        if received in (self.stamp, directed):
            self.acknowledged = True
            self.detail = ""

            return "ACK accepted (echo)" if received == self.stamp else "ACK accepted (direction bit)"

        reason = f"stamp mismatch expected 0x{self.stamp:08X} or 0x{directed:08X} received 0x{received:08X}"

        if not self.acknowledged:
            self.detail = reason

        return reason


class VipEventListener:
    """Listens for VIP ring events on the shared client's CTPP channel."""

    def __init__(self, client: IconaBridgeClient, channel: Channel, apt: str, sub: int | str,
                 on_ring: Callable[[dict], None] | None, history: CallHistory, on_loss: Callable[[], None],
                 *, on_reply: Callable[[str], None] | None = None) -> None:
        self._client = client
        self._channel = channel
        self._apt, self._sub = apt, sub
        self._our_addr = f"{apt}{sub}"

        self._on_ring = on_ring
        self._history = history
        self._on_loss = on_loss
        self._on_reply = on_reply
        self._stamp = 0
        self._pending: Registration | None = None

        self._ready = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def running(self) -> bool:
        """Connectivity requires a live reader and an open channel."""
        return self._channel.is_open and self._task is not None and not self._task.done()

    async def register(self, stamp: int, timeout: float = REGISTRATION_TIMEOUT) -> None:
        """Keep reading calls while waiting for the matching ACK and renewal."""
        self._stamp = stamp
        self._pending = Registration(stamp)
        self._ready.clear()

        if self._task is None:
            self._task = asyncio.create_task(self._listen_loop())

        try:
            async with asyncio.timeout(timeout):
                await self._handshake(stamp)
        except Exception:
            self._report_failure(self._pending.failure())

            raise
        finally:
            self._pending = None

    async def stop(self) -> None:
        """Join the reader before releasing its socket."""
        task, self._task = self._task, None

        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def _report_failure(self, reason: str) -> None:
        if self._on_reply:
            self._on_reply(reason)
        else:
            _LOGGER.warning("CTPP registration failed, %s", reason)

    async def _handshake(self, stamp: int) -> None:
        await self._client.send_binary(self._channel, encode_ctpp_init(self._apt, self._sub, stamp))
        await self._ready.wait()

        if not self.running or not self._pending.acknowledged:
            raise ProtocolError("CTPP registration lost")

    async def _listen_loop(self) -> None:
        try:
            while True:
                await self._process_message(await self._channel.response_queue.get())
        except (asyncio.QueueShutDown, ComelitError, OSError):
            _LOGGER.debug("CTPP channel unavailable")
        except Exception:
            _LOGGER.warning("CTPP reader failed")
        finally:
            self._ready.set()

            if self._task is not None:
                self._on_loss()

    async def _process_message(self, data: bytes) -> None:
        msg = parse_ctpp_message(data)

        if _ignore_frame(data, msg):
            return

        self._observe(msg)

        kind = msg["prefix"], msg["action"]

        if kind == (PREFIX_VIP_EVENT, ACTION_REGISTRATION_RENEWAL):
            await self._renewal(msg["addresses"])
        elif self._on_ring is None:
            # The diagnostic probe observes calls without replying to the entrance.
            return
        elif msg["prefix"] == PREFIX_CALL_INIT or kind == (PREFIX_VIP_EVENT, ACTION_IN_ALERTING):
            self._ring(msg)
            await self._send_renewal_ack(msg["addresses"])
        elif kind == (PREFIX_VIDEO_EVENT, ACTION_IDLE):
            self._missed_call()

    def _observe(self, msg: dict) -> None:
        if self._pending is None:
            return

        result = self._pending.observe(msg)

        if self._on_reply:
            self._on_reply(_describe_reply(msg, result))

    async def _renewal(self, addresses: list[str]) -> None:
        await self._send_renewal_ack(addresses)

        if self._pending and self._pending.acknowledged:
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
        # A renewal can name a different apartment from the JSON configuration.
        # The full wire address repeats while the base appears once.
        counts = Counter(addresses)

        if len(counts) <= 1:
            return self._our_addr, self._apt

        full = next((address for address, n in counts.items() if n > 1), None)
        base = next((address for address, n in counts.items() if n == 1), None)

        if full and base:
            return full, base

        ordered = sorted(counts, key=len, reverse=True)

        return ordered[0], ordered[-1]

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


def _describe_reply(msg: dict, result: str) -> str:
    return (
        f"reply opcode=0x{msg['prefix']:04X} action=0x{msg['action']:04X} "
        f"stamp=0x{msg['timestamp']:08X} {result}"
    )


def _wire_caller(data: bytes, marker: int) -> str | None:
    if marker < MIN_MSG_SIZE:
        return None

    # A substring match could expose a credential prefix in a malformed frame.
    caller, separator, _ = data[marker + len(_MARKER):].partition(b"\0")

    return caller.decode("ascii") if separator and _ADDR_RE.fullmatch(caller) else None


def _extract_caller(addresses: list[str], our_apt: str) -> str:
    home = our_apt[:_APARTMENT_PREFIX_LENGTH].upper()

    for address in addresses:
        if not home or not address.upper().startswith(home):
            return address

    return addresses[0] if addresses else ""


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


def _directed_stamp(sent: int) -> int:
    tag, sequence, ack = _STAMP_BYTES.unpack(sent.to_bytes(_STAMP_BYTES.size, "little"))
    return int.from_bytes(_STAMP_BYTES.pack(tag ^ _TAG_DIRECTION, ack, sequence), "little")
