"""Inspect a local ICONA monitor without importing the HA component."""

import argparse
import asyncio
import json
import math
import os
import re
import struct
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from typing import Literal

# Loading the HA package would also load command builders.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "custom_components" / "comelit_intercom"))

from icona.address_book import BookRow, inspect_book, registration_config
from icona.client import IconaBridgeClient
from icona.ctpp import RENEWAL_INTERVAL, open_control, stamps
from icona.exceptions import ComelitError
from icona.identity import monitor_id
from icona.protocol import is_json_body
from icona.vip_listener import (
    ACTION_IN_ALERTING,
    PREFIX_CALL_INIT,
    PREFIX_VIP_EVENT,
    REGISTRATION_TIMEOUT,
    CallHistory,
    VipEventListener,
    parse_ctpp_message,
)

_DEFAULT_MINUTES = 10
_SECONDS_PER_MINUTE = 60
_ACCESS_GRANTED = 200
_TOKEN = re.compile(r"[0-9a-fA-F]{32}")
_IDENTITY_KEYS = (("serial-code", "serial"), ("mac-address", "mac-address"), ("mac", "mac"))
_REDACTED = "[redacted]"
_SENSITIVE = re.compile(r"token|pass|secret|key|auth|credential|session|cookie|pin|pwd|signature|activation.code|psk|bearer", re.I)
_OPAQUE = re.compile(r"[0-9a-f]{24,}|[A-Za-z0-9+/=_-]{32,}|bearer\s|://[^/ ]+@|-----BEGIN", re.I)
_OPCODE = struct.Struct("<H")
_TAGS = {b"PP": "ring PP", b"FF": "ring FF"}
_CONTROL_CHANNELS = ("CSPB", "CTPP")


async def run(host: str, minutes: float) -> bool:
    """Inspect the monitor using the environment credential for this process."""
    token = os.environ.get("COMELIT_TOKEN", "")

    if not _TOKEN.fullmatch(token) or not token.strip("0"):
        _print("Set COMELIT_TOKEN to a paired 32-digit hexadecimal token.")
        return False

    report = _Report()
    client = IconaBridgeClient(host, on_frame=report.frame)

    try:
        return await _inspect(client, token, minutes)
    except Exception as err:
        _print(f"Probe stopped ({type(err).__name__})")
        return False
    finally:
        await _close(client)
        report.summary()


def main() -> int:
    """Return failure for an incomplete diagnostic session."""
    args = _arguments()

    try:
        return 0 if asyncio.run(run(args.host, args.minutes)) else 1
    except KeyboardInterrupt:
        _print("Stopped")
        return 0


class _Report:
    def __init__(self) -> None:
        self._start = time.monotonic()
        self._counts = Counter(dict.fromkeys(_CONTROL_CHANNELS, 0))

    def frame(self, channel: str, body: bytes) -> None:
        """Count each inbound frame before any queue can discard it."""
        self._counts[channel] += 1
        _print(self._timed_frame(channel, body))

    def summary(self) -> None:
        """Include idle channels so silence is visible."""
        _print("Frames " + " ".join(f"{name}={n}" for name, n in sorted(self._counts.items())))

    def _timed_frame(self, channel: str, body: bytes) -> str:
        return f"+{time.monotonic() - self._start:.3f}s {_frame_line(channel, body)}"


async def _inspect(client: IconaBridgeClient, token: str, minutes: float) -> bool:
    await client.connect()

    if await client.authenticate(token) != _ACCESS_GRANTED:
        _print("Authentication refused")
        return False

    _server_info(await client.get_server_info(), token)

    config = await client.get_config()
    vip = registration_config(config)
    _books(config.get("vip"))

    if vip is None:
        _print("Missing or invalid apartment address or subaddress")
        return False

    return await _listen(client, vip, minutes)


async def _listen(client: IconaBridgeClient, vip: dict, minutes: float) -> bool:
    apt, sub = vip["apt-address"], vip["apt-subaddress"]
    channel = await open_control(client, apt, sub)

    lost = asyncio.Event()
    listener = VipEventListener(
        client, channel, apt, sub, None, CallHistory(), lost.set, on_reply=_print,
    )

    try:
        return await _session(listener, lost, stamps(int(time.time())), minutes)
    finally:
        await listener.stop()


async def _session(listener: VipEventListener, lost: asyncio.Event, seeds: Iterator[int], minutes: float) -> bool:
    confirmed = await _register(listener, next(seeds), "registration")
    deadline = time.monotonic() + minutes * _SECONDS_PER_MINUTE

    while (remaining := deadline - time.monotonic()) > 0:
        try:
            await asyncio.wait_for(lost.wait(), min(remaining, RENEWAL_INTERVAL))
            _print("CTPP disconnected")

            return False
        except TimeoutError:
            if time.monotonic() < deadline:
                renewed = await _register(listener, next(seeds), "renewal")
                confirmed = renewed and confirmed

    return confirmed


async def _register(listener: VipEventListener, stamp: int, label: Literal["registration", "renewal"]) -> bool:
    _print(f"{label} expected stamp=0x{stamp:08X}")

    try:
        await listener.register(stamp, REGISTRATION_TIMEOUT)
    except (OSError, ComelitError):
        _print(f"{label} failed")
        return False

    _print(f"{label} confirmed")

    return True


async def _close(client: IconaBridgeClient) -> None:
    try:
        for name in _CONTROL_CHANNELS:
            with suppress(OSError, ComelitError):
                await client.close_channel(name)
    finally:
        await client.disconnect()


def _server_info(info: dict, token: str) -> None:
    safe = json.dumps(_redact(info), sort_keys=True)
    _print("server-info " + re.sub(token, _REDACTED, safe, flags=re.I))

    keys = re.sub(token, _REDACTED, json.dumps(sorted(info)), flags=re.I)
    _print(f"identity source = {_identity_source(info)} server-info keys = {keys}")


def _identity_source(info: dict) -> str:
    for key, label in _IDENTITY_KEYS:
        if monitor_id({key: info.get(key)}):
            return label

    return "none"


def _redact(value: object) -> object:
    if isinstance(value, dict):
        return {
            key: _REDACTED if key == "serial-code" or _SENSITIVE.search(key) else _redact(item)
            for key, item in value.items()
        }

    if isinstance(value, list):
        return [_redact(item) for item in value]

    if isinstance(value, str) and (_OPAQUE.search(value) or _SENSITIVE.search(value)):
        return _REDACTED

    return value


def _books(vip: object) -> None:
    rows = inspect_book(vip) if isinstance(vip, dict) else ()
    _print("Address books (predicted decisions)")

    for row in rows:
        _print(_row_line(row))


def _row_line(row: BookRow) -> str:
    decision = f"reject {row.rejection}" if row.rejection else "submit"
    peer = "yes" if row.peer else "no"
    output = row.output if row.output is not None else "invalid"

    return f"{row.kind} {row.address or 'invalid'} output={output} peer={peer} {decision}"


def _frame_line(channel: str, body: bytes) -> str:
    header = f"channel={channel}"

    if is_json_body(body):
        return f"{header} opcode=JSON length={len(body)} other"

    opcode = f"0x{_OPCODE.unpack_from(body)[0]:04X}" if len(body) >= _OPCODE.size else "unknown"
    frame = parse_ctpp_message(body) if channel == "CTPP" else None
    detail = f"action=0x{frame['action']:04X} stamp=0x{frame['timestamp']:08X} " if frame else ""

    return f"{header} opcode={opcode} {detail}length={len(body)} {_classification(channel, frame)}"


def _classification(channel: str, frame: dict | None) -> str:
    if channel != "CTPP":
        return "other"

    if not frame:
        return "unrecognized"

    caller = frame["wire_caller"] or "unknown"

    if frame["prefix"] == PREFIX_CALL_INIT:
        tag = _TAGS.get(frame["call_tag"])
        return f"{tag} caller={caller}" if tag else "unrecognized"

    if (frame["prefix"], frame["action"]) == (PREFIX_VIP_EVENT, ACTION_IN_ALERTING):
        return f"ring caller={caller}"

    return "other"


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False, exit_on_error=False)
    parser.add_argument("--host", required=True)
    parser.add_argument("--minutes", type=float, default=_DEFAULT_MINUTES)

    try:
        args, unknown = parser.parse_known_args()
    except argparse.ArgumentError:
        parser.error("Provide --host and optionally --minutes.")

    if unknown or not math.isfinite(args.minutes) or args.minutes < 0:
        parser.error("Use --host and a nonnegative --minutes. Set the token in COMELIT_TOKEN.")

    return args


def _print(message: str) -> None:
    print(message, flush=True)


if __name__ == "__main__":
    sys.exit(main())
