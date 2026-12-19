"""Identify a physical relay and prepare one complete CTPP command."""

import re
from collections import Counter
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Self

from .icona.tap_door import build_peer_open_frames


class Kind(StrEnum):
    """Keep the door and actuator address books in separate namespaces."""

    DOOR = "door"
    ACTUATOR = "actuator"


class Status(StrEnum):
    """Separate submission from physical relay movement."""

    NOT_SENT = "not_sent"
    REJECTED = "rejected"
    PARTIAL = "partial"
    SUBMITTED = "submitted"
    ACKNOWLEDGED = "acknowledged"


class NotSentReason(StrEnum):
    """Explain what prevented delivery of a complete sequence."""

    DISCONNECTED = "disconnected"
    CONNECTION_CHANGED = "connection_changed"
    EXPIRED = "expired"
    BUSY_VIDEO = "busy_video"
    BUSY_KEEPALIVE = "busy_keepalive"
    DUPLICATE = "duplicate_suppressed"
    TRANSPORT = "transport_error"
    BOOK_CHANGED = "book_changed"


class Rejection(StrEnum):
    """Distinguish invalid relay identities from unverified protocols."""

    INVALID = "invalid_mapping"
    UNSUPPORTED = "unsupported_target"


DUPLICATE_SECONDS = 3.0

_BOOKS = {Kind.DOOR: "opendoor-address-book", Kind.ACTUATOR: "actuator-address-book"}
_ADDRESS = re.compile(r"[A-Za-z0-9]{8}")

# TAP has ten bytes for the base address and decimal suffix together.
_SUFFIX = re.compile(r"[0-9]{1,2}")

_PEER = "peer"


class Address(str):
    """Prevent truncation and embedded separators in a TAP address field."""

    def __new__(cls, raw: object) -> Self | None:
        if isinstance(raw, str) and _ADDRESS.fullmatch(raw):
            return super().__new__(cls, raw)

        return None


class OutputIndex(int):
    """Only decimal suffixes that fit the destination field can select a relay."""

    def __new__(cls, raw: object) -> Self | None:
        if _valid_suffix(raw):
            return super().__new__(cls, raw)

        return None


@dataclass(frozen=True)
class Opener:
    """Bind a button to an output across display name and book changes."""

    kind: Kind
    address: Address
    output: OutputIndex


@dataclass(frozen=True)
class Command:
    """Keep TAP registration separate because it needs time to settle."""

    frames: tuple[bytes, ...]
    registration: bytes


@dataclass(frozen=True)
class Outcome:
    """Count relay writes because a failed drain can leave a pulse in flight."""

    status: Status
    reason: NotSentReason | Rejection | None = None
    frames_written: int = 0
    frames_total: int = 0


def registration_config(config: dict) -> dict | None:
    """Validate both parts of the local CTPP address before replacing the book."""
    vip = config.get("vip")

    if not isinstance(vip, dict) or not isinstance(vip.get("user-parameters", {}), dict):
        return None

    if Address(vip.get("apt-address")) is None or not _valid_suffix(vip.get("apt-subaddress")):
        return None

    return vip


def openers(vip: dict[str, Any]) -> dict[Opener, str]:
    """Expose unique relay identities even when several labels coincide."""
    entries = _entries(vip)
    counts = Counter(target for target, _ in entries)

    return {target: name for target, name in entries if counts[target] == 1}


def command_for(vip: dict[str, Any], target: Opener, seed: int) -> Command | Outcome:
    """Revalidate the button before sending anything on the shared channel."""
    if target not in openers(vip):
        return Outcome(Status.REJECTED, Rejection.INVALID)

    home = Address(vip.get("apt-address"))
    peer = target.kind is Kind.DOOR and _peer_route(vip, target)

    if home is None or peer is None:
        return Outcome(Status.REJECTED, Rejection.INVALID)

    if not peer:
        return Outcome(Status.REJECTED, Rejection.UNSUPPORTED)

    return _tap(home, vip.get("apt-subaddress"), target, seed)


def decide(pressed: float, previous: float | None, command: Command | Outcome) -> Command | Outcome:
    """Suppress duplicates by press time so queuing cannot age them into valid requests."""
    if previous is not None and pressed - previous < DUPLICATE_SECONDS:
        return Outcome(Status.NOT_SENT, NotSentReason.DUPLICATE)

    return command


def delivery(written: int, total: int, reason: NotSentReason | None = None) -> Outcome:
    """Only a complete sequence lets an automation continue normally."""
    if reason is None and written == total:
        return Outcome(Status.SUBMITTED, frames_written=written, frames_total=total)

    return Outcome(Status.PARTIAL if written else Status.NOT_SENT, reason, written, total)


def _entries(vip: dict) -> tuple[tuple[Opener, str], ...]:
    books = vip.get("user-parameters")

    if not isinstance(books, dict):
        return ()

    return tuple(
        (Opener(kind, address, output), item.get("name") or address)
        for kind, key in _BOOKS.items()
        for item in _rows(books.get(key))
        if (address := Address(item.get("apt-address"))) is not None
        and (output := OutputIndex(item.get("output-index"))) is not None
    )


def _rows(book: object) -> tuple[dict, ...]:
    if not isinstance(book, list):
        return ()

    return tuple(row for row in book if isinstance(row, dict))


def _peer_route(vip: dict, target: Opener) -> bool | None:
    actions = vip["user-parameters"].get("opendoor-actions", [])

    if not isinstance(actions, list) or len(_rows(actions)) != len(actions):
        return None

    peers = [action for action in actions if action.get("action") == _PEER]

    if any(OutputIndex(row.get("output-index")) is None for row in peers):
        return None

    matching = [row for row in peers if OutputIndex(row["output-index"]) == target.output]

    return _match_address(vip, target, matching)


def _match_address(vip: dict, target: Opener, peers: list[dict]) -> bool | None:
    if not peers:
        return False

    if any("apt-address" not in peer for peer in peers):
        doors = [door for door, _ in _entries(vip) if door.kind == Kind.DOOR and door.output == target.output]
        return True if doors == [target] and len(peers) == 1 else None

    addresses = [Address(peer["apt-address"]) for peer in peers]

    if None in addresses or addresses.count(target.address) > 1:
        return None

    return target.address in addresses


def _tap(home: Address, sub: object, target: Opener, seed: int) -> Command | Outcome:
    if not _valid_suffix(sub):
        return Outcome(Status.REJECTED, Rejection.INVALID)

    registration, frames = build_peer_open_frames(home, str(sub), target.address, target.output, seed)

    return Command(frames, registration)


def _valid_suffix(raw: object) -> bool:
    return isinstance(raw, (int, str)) and _SUFFIX.fullmatch(str(raw)) is not None
