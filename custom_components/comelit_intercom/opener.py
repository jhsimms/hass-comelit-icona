"""Prepare one complete CTPP command after validating the address book."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from .icona.address_book import Opener, Rejection, rejection
from .icona.tap_door import build_peer_open_frames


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


DUPLICATE_SECONDS = 3.0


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


def command_for(vip: dict[str, Any], target: Opener, seed: int) -> Command | Outcome:
    """Revalidate the button before sending anything on the shared channel."""
    if reason := rejection(vip, target):
        return Outcome(Status.REJECTED, reason)

    registration, frames = build_peer_open_frames(
        vip["apt-address"], str(vip["apt-subaddress"]), target.address, target.output, seed
    )

    return Command(frames, registration)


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
