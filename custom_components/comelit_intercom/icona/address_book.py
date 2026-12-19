"""Validate addresses and match peer actions without building frames."""

import re
from collections import Counter
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Self


class Kind(StrEnum):
    """Keep the door and actuator address books in separate namespaces."""

    DOOR = "door"
    ACTUATOR = "actuator"


class Rejection(StrEnum):
    """Distinguish invalid relay identities from unverified protocols."""

    INVALID = "invalid_mapping"
    UNSUPPORTED = "unsupported_target"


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
class BookRow:
    """Keep malformed and duplicate rows visible during inspection."""

    kind: Kind
    address: Address | None
    output: OutputIndex | None
    peer: bool
    rejection: Rejection | None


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


def inspect_book(vip: dict) -> tuple[BookRow, ...]:
    """Describe every output without constructing any wire messages."""
    return tuple(
        _inspect(vip, kind, Address(row.get("apt-address")), OutputIndex(row.get("output-index")))
        for kind, row in _book_rows(vip)
    )


def rejection(vip: dict, target: Opener) -> Rejection | None:
    """Apply the same mapping checks to a listing and a button press."""
    if registration_config({"vip": vip}) is None or target not in openers(vip):
        return Rejection.INVALID

    peer = target.kind is Kind.DOOR and _peer_route(vip, target)

    if peer is None:
        return Rejection.INVALID

    return None if peer else Rejection.UNSUPPORTED


def _inspect(vip: dict, kind: Kind, address: Address | None, output: OutputIndex | None) -> BookRow:
    if address is None or output is None:
        return BookRow(kind, address, output, False, Rejection.INVALID)

    target = Opener(kind, address, output)

    return BookRow(kind, address, output, _has_peer(vip, target), rejection(vip, target))


def _has_peer(vip: dict, target: Opener) -> bool:
    key = "opendoor-actions" if target.kind is Kind.DOOR else "actuator-actions"

    return any(
        row.get("action") == _PEER and OutputIndex(row.get("output-index")) == target.output
        and row.get("apt-address", target.address) == target.address
        for row in _rows(vip["user-parameters"].get(key))
    )


def _book_rows(vip: dict) -> tuple[tuple[Kind, dict], ...]:
    books = vip.get("user-parameters")

    if not isinstance(books, dict):
        return ()

    return tuple((kind, row) for kind, key in _BOOKS.items() for row in _rows(books.get(key)))


def _entries(vip: dict) -> tuple[tuple[Opener, str], ...]:
    return tuple(
        (Opener(kind, address, output), item.get("name") or address)
        for kind, item in _book_rows(vip)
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


def _valid_suffix(raw: object) -> bool:
    return isinstance(raw, (int, str)) and _SUFFIX.fullmatch(str(raw)) is not None
