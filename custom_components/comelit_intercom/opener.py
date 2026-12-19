"""Identify a physical relay and prepare one complete CTPP command."""

import re
from collections import Counter
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, NewType

from .icona.protocol import (
    MessageType,
    encode_actuator_init,
    encode_actuator_open,
    encode_door_init,
    encode_open_door,
)
from .icona.tap_door import build_peer_open_frames

Address = NewType("Address", str)
OutputIndex = NewType("OutputIndex", int)


class Kind(StrEnum):
    """Keep the door and actuator address books in separate namespaces."""

    DOOR = "door"
    ACTUATOR = "actuator"


class Outcome(StrEnum):
    """Distinguish a local refusal from a pulse that may have reached the relay."""

    NOT_SENT = "not_sent"
    REJECTED = "rejected"
    INDETERMINATE = "indeterminate"
    ACKNOWLEDGED = "acknowledged"


@dataclass(frozen=True)
class Opener:
    """Bind a button to an output across display name and book changes."""

    kind: Kind
    address: Address
    output: OutputIndex


@dataclass(frozen=True)
class Command:
    """Separate optional TAP registration from potentially actuating frames."""

    frames: tuple[bytes, ...]
    registration: bytes | None = None


DUPLICATE_SECONDS = 3.0

_BOOKS = {Kind.DOOR: "opendoor-address-book", Kind.ACTUATOR: "actuator-address-book"}
_ADDRESS = re.compile(r"[A-Za-z0-9]{8}")

# TAP has ten bytes for the base address and decimal suffix together.
_SUFFIX = re.compile(r"[0-9]{1,2}")

_PEER = "peer"


def openers(vip: dict[str, Any]) -> dict[Opener, str]:
    """Expose unique relay identities even when several labels coincide."""
    entries = _entries(vip)
    counts = Counter(target for target, _ in entries)

    return {target: name for target, name in entries if counts[target] == 1}


def command_for(vip: dict[str, Any], target: Opener, seed: int) -> Command | None:
    """Revalidate the button against the current book before choosing a protocol."""
    if target not in openers(vip):
        return None

    home = _address(vip.get("apt-address"))

    if home is None:
        return None

    if target.kind is Kind.ACTUATOR:
        return _actuator(home, target)

    peer = _peer_route(vip, target)

    if peer is None:
        return None

    if peer:
        return _tap(home, vip.get("apt-subaddress"), target, seed)

    return _legacy(home, target)


def decide(pressed: float, previous: float | None, command: Command | None) -> Command | Outcome:
    """Suppress duplicates by press time so queuing cannot age them into valid requests."""
    if command is None:
        return Outcome.REJECTED

    if previous is not None and pressed - previous < DUPLICATE_SECONDS:
        return Outcome.NOT_SENT

    return command


def _address(raw: object) -> Address | None:
    if isinstance(raw, str) and _ADDRESS.fullmatch(raw):
        return Address(raw)

    return None


def _output(raw: object) -> OutputIndex | None:
    if isinstance(raw, (int, str)) and _SUFFIX.fullmatch(str(raw)):
        return OutputIndex(int(raw))

    return None


def _entries(vip: dict) -> tuple[tuple[Opener, str], ...]:
    books = vip.get("user-parameters")

    if not isinstance(books, dict):
        return ()

    return tuple(
        (Opener(kind, address, output), item.get("name") or address)
        for kind, key in _BOOKS.items()
        for item in _rows(books.get(key))
        if (address := _address(item.get("apt-address"))) is not None
        and (output := _output(item.get("output-index"))) is not None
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

    if any(_output(row.get("output-index")) is None for row in peers):
        return None

    matching = [row for row in peers if _output(row["output-index"]) == target.output]

    return _match_address(vip, target, matching)


def _match_address(vip: dict, target: Opener, peers: list[dict]) -> bool | None:
    if not peers:
        return False

    if any("apt-address" not in peer for peer in peers):
        doors = [door for door, _ in _entries(vip) if door.kind == Kind.DOOR and door.output == target.output]
        return True if doors == [target] and len(peers) == 1 else None

    addresses = [_address(peer["apt-address"]) for peer in peers]

    if None in addresses or addresses.count(target.address) > 1:
        return None

    return target.address in addresses


def _tap(home: Address, sub: object, target: Opener, seed: int) -> Command | None:
    if not isinstance(sub, (int, str)) or not _SUFFIX.fullmatch(str(sub)):
        return None

    registration, frames = build_peer_open_frames(home, str(sub), target.address, target.output, seed)

    return Command(frames, registration)


def _legacy(home: Address, target: Opener) -> Command:
    args = home, target.output, target.address

    pair = (
        encode_open_door(MessageType.OPEN_DOOR, *args),
        encode_open_door(MessageType.OPEN_DOOR_CONFIRM, *args),
    )

    return Command((*pair, encode_door_init(*args), *pair))


def _actuator(home: Address, target: Opener) -> Command:
    args = home, target.output, target.address

    return Command((
        encode_actuator_init(*args),
        encode_actuator_open(*args),
        encode_actuator_open(*args, confirm=True),
    ))
