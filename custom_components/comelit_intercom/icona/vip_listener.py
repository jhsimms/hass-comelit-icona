"""Local VIP call handling adapted from antoiba86/hass-comelit-intercom-local."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import struct
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from .client import IconaBridgeClient
from .const import is_verbose_logging
from .ctpp import _VIP_ACK_TS_INCR
from .protocol import encode_call_response_ack

_LOGGER = logging.getLogger(__name__)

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

    def __init__(self, client: IconaBridgeClient, apt_address: str, apt_subaddress: int,
                 on_ring: Callable[[dict], None], init_ts: int, history: CallHistory) -> None:
        self._client = client
        self._apt = apt_address
        self._our_addr = f"{apt_address}{apt_subaddress}"
        self._on_ring = on_ring
        self._ack_ts = (init_ts + _VIP_ACK_TS_INCR) & _STAMP_MASK

        self._channel = None
        self._task: asyncio.Task | None = None
        self._running = False
        self._history = history
        self.restart_count = 0

    @property
    def running(self) -> bool:
        return self._running and self._task is not None and not self._task.done()

    async def start(self) -> None:
        """Attach to the already-open CTPP channel and begin listening.

        The coordinator opens and initialises CTPP before calling start(); we
        only look it up and read from its response queue — no channel open, no
        init, no ACK pair here.
        """
        ctpp = self._client.get_channel("CTPP")
        if ctpp is None:
            raise RuntimeError(
                "CTPP channel not open — coordinator must open/init CTPP "
                "before starting the VIP listener"
            )
        self._channel = ctpp
        self._running = True
        self._task = asyncio.create_task(self._listen_loop())
        _LOGGER.info("VIP event listener attached to CTPP (%s)", self._our_addr)

    async def stop_task(self) -> None:
        """Cancel the read loop only — LEAVE CTPP/CSPB open for video reuse."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def stop(self) -> None:
        """Stop the listener task. Channels are owned by the coordinator."""
        await self.stop_task()

    async def _listen_loop(self) -> None:
        """Read binary CTPP messages and dispatch ring events.

        Auto-restarts after unhandled exceptions, up to 5 times in 60s, then
        re-raises so the coordinator's disconnect/reconnect path takes over.
        """
        _RESTART_LIMIT = 5
        _RESTART_WINDOW = 60.0
        restart_times: list[float] = []

        while self._running:
            try:
                queue = self._channel.response_queue
                while self._running:
                    try:
                        data = await asyncio.wait_for(queue.get(), timeout=60.0)
                    except TimeoutError:
                        continue
                    await self._process_message(data)
            except asyncio.CancelledError:
                raise
            except Exception:
                now = time.time()
                restart_times = [t for t in restart_times if now - t < _RESTART_WINDOW]
                restart_times.append(now)
                self.restart_count += 1
                _LOGGER.error(
                    "VIP listener loop crashed (restart #%d)", self.restart_count,
                    exc_info=True,
                )
                if len(restart_times) > _RESTART_LIMIT:
                    _LOGGER.error("VIP listener exceeded restart limit — escalating")
                    raise
                await asyncio.sleep(1)

    async def _process_message(self, data: bytes) -> None:
        msg = parse_ctpp_message(data)

        if _ignore_frame(data, msg):
            return

        kind = msg["prefix"], msg["action"]

        if kind == (PREFIX_VIP_EVENT, ACTION_REGISTRATION_RENEWAL):
            await self._send_renewal_ack(msg["addresses"])
        elif msg["prefix"] == PREFIX_CALL_INIT or kind == (PREFIX_VIP_EVENT, ACTION_IN_ALERTING):
            await self._send_renewal_ack(msg["addresses"])
            self._ring(msg)
        elif kind == (PREFIX_VIDEO_EVENT, ACTION_IDLE):
            self._missed_call()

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

    async def _send_renewal_ack(self, addresses: list[str] | None = None) -> None:
        """Send the ACK pair (0x1800 + 0x1820) using init_ts + 0x01010000.

        Addresses are resolved from the renewal message itself when available,
        since the device's binary VIP address may differ from config.
        """
        caller, callee = (
            self._resolve_ack_addresses(addresses)
            if addresses
            else (self._our_addr, self._apt)
        )
        try:
            await self._client.send_binary(
                self._channel,
                encode_call_response_ack(caller, callee, self._ack_ts),
            )
            await self._client.send_binary(
                self._channel,
                encode_call_response_ack(
                    caller, callee, self._ack_ts, prefix=PREFIX_CONFIRM
                ),
            )
            if is_verbose_logging():
                _LOGGER.debug("VIP: sent renewal ACK pair (ack_ts=0x%08X)", self._ack_ts)
        except Exception:
            _LOGGER.warning("VIP: failed to send renewal ACK", exc_info=True)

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
