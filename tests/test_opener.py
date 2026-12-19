"""Compare complete CTPP bodies without a transport or event loop."""

import pytest

from custom_components.comelit_intercom.opener import (
    DUPLICATE_SECONDS,
    Kind,
    Outcome,
    command_for,
    decide,
    openers,
)

_SEED = 0x01020304
_LOCAL = "SB000001"
_GATE = "SB100001"
_ACTUATOR = "SBIO0255"

_INVALID_OUTPUTS = (None, True, -1, 100, 1.5, " 1", "1x", "١")
_INVALID_ADDRESSES = ("", "SB100001000", "SB10000\0", "éB100001", None)

_TAP_REGISTRATION = (
    bytes.fromhex("c018 05030201 0011 0040 0403")
    + b"SB0000011\0"
    + bytes.fromhex("100e 00000000 ffffffff")
    + b"SB0000011\0SB000001\0\0"
)

_TAP_TRAILER = bytes.fromhex("ffffffff") + b"SB0000011\0SB100001\0\0"
_TAP_OPEN = bytes.fromhex("0018 06030201 0000") + _TAP_TRAILER
_TAP_CONFIRM = bytes.fromhex("2018 06030201 0000") + _TAP_TRAILER

_TAP_REQUEST = (
    bytes.fromhex("c018 07030201 000d 002d")
    + b"SB100001\0\0"
    + bytes.fromhex("01000000")
    + _TAP_TRAILER
)

_LEGACY_OPEN = bytes.fromhex("0018 5c8b 2c74 0000") + _TAP_TRAILER
_LEGACY_CONFIRM = b"\x20" + _LEGACY_OPEN[1:]
_LEGACY_REQUEST = bytes.fromhex("c018 70ab 299f 000d 002d") + _TAP_REQUEST[10:]

_ACTUATOR_TRAILER = bytes.fromhex("ffffffff") + b"SB0000011\0SBIO0255\0\0"
_ACTUATOR_INIT = bytes.fromhex("c018 45be 8f5c 0004 0020 ff01") + _ACTUATOR_TRAILER
_ACTUATOR_OPEN = bytes.fromhex("0018 45be 8f5c 0004") + _ACTUATOR_TRAILER
_ACTUATOR_CONFIRM = b"\x20" + _ACTUATOR_OPEN[1:]


def test_tap() -> None:
    """A TAP request needs two pairs with the same transaction stamp."""
    command = _command(_vip(), Kind.DOOR)
    assert command.registration == _TAP_REGISTRATION
    assert command.frames == (_TAP_OPEN, _TAP_CONFIRM, _TAP_REQUEST, _TAP_OPEN, _TAP_CONFIRM)


def test_legacy() -> None:
    """An explicit peer mapping for another door cannot select TAP here."""
    vip = _vip()
    vip["user-parameters"]["opendoor-actions"][0]["apt-address"] = "SB100002"

    command = _command(vip, Kind.DOOR)
    assert command.registration is None
    assert command.frames == (_LEGACY_OPEN, _LEGACY_CONFIRM, _LEGACY_REQUEST, _LEGACY_OPEN, _LEGACY_CONFIRM)


def test_actuator() -> None:
    """The same output index on an actuator requires the 45 BE variant."""
    command = _command(_vip(), Kind.ACTUATOR)
    assert command.registration is None
    assert command.frames == (_ACTUATOR_INIT, _ACTUATOR_OPEN, _ACTUATOR_CONFIRM)


@pytest.mark.parametrize("output", _INVALID_OUTPUTS)
def test_invalid_output(output: object) -> None:
    """A malformed suffix could overflow the TAP address field."""
    vip = _vip()
    vip["user-parameters"]["opendoor-address-book"][0]["output-index"] = output
    assert [target.kind for target in openers(vip)] == [Kind.ACTUATOR]


@pytest.mark.parametrize("address", _INVALID_ADDRESSES)
def test_invalid_address(address: object) -> None:
    """Truncation or embedded separators can redirect a relay command."""
    vip = _vip()
    vip["user-parameters"]["opendoor-address-book"][0]["apt-address"] = address
    assert [target.kind for target in openers(vip)] == [Kind.ACTUATOR]


def test_duplicate_identity() -> None:
    """A string and an integer can refer to the same physical output."""
    vip = _vip()
    target = next(iter(openers(vip)))
    vip["user-parameters"]["opendoor-address-book"].append({"apt-address": _GATE, "output-index": "1"})
    assert command_for(vip, target, _SEED) is None


def test_decision() -> None:
    """A duplicate expires at the boundary even when the outcome was uncertain."""
    command = _command(_vip(), Kind.DOOR)
    assert decide(0, None, command) == command
    assert decide(0, 0, command) == Outcome.NOT_SENT
    assert decide(DUPLICATE_SECONDS, 0, command) == command
    assert decide(0, None, None) == Outcome.REJECTED


def _command(vip: dict, kind: Kind):
    target = next(target for target in openers(vip) if target.kind == kind)
    return command_for(vip, target, _SEED)


def _vip() -> dict:
    return {
        "apt-address": _LOCAL,
        "apt-subaddress": 1,
        "user-parameters": {
            "opendoor-address-book": [{"apt-address": _GATE, "output-index": 1}],
            "opendoor-actions": [{"action": "peer", "output-index": "1"}],
            "actuator-address-book": [{"apt-address": _ACTUATOR, "output-index": 1}],
        },
    }
