"""Exercise the standalone diagnostic session against the in-memory monitor."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import HOST, TOKEN, Monitor, _body, _request_id

_SCRIPT = Path("tools/probe.py")

_IMPORTS = """import runpy, sys
runpy.run_path("tools/probe.py")
print(" ".join(sys.modules))
"""

_FORBIDDEN = {"opener", "tap_door", "coordinator", "button", "video_call"}
_SERIAL = "deadbeef" * 4
_MAC = "00:25:29:ab:cd:ef"
_SECRET = "private-probe-value"
_INIT = bytes.fromhex("c018")
_REGISTER = bytes.fromhex("00110040")
_ACK = bytes.fromhex("0018")
_CONFIRM = bytes.fromhex("2018")
_ACK_BODY = bytes.fromhex("0000ffffffff") + b"SB0000011\0SB000001\0\0"
_AFTER_STAMP = 6
_FLAGS = slice(6, 10)
_CLOSE = bytes.fromhex("ef01")
_OPEN = bytes.fromhex("cdab0100")
_RING = bytes.fromhex("c018 01020304 0028 5050 ffffffff") + b"SB100001\0SB0000011\0"
_ALERT = bytes.fromhex("6018 01020304 0001 ffffffff") + b"00000100\0SB0000011\0"
_UNKNOWN = _RING.replace(b"PP", b"XX")
_BAD_STAMP = bytes.fromhex("0018 01020304 0000")
_SHORT = 0.01
_LIMIT = 1
_CHANNELS = 5

_POLL_CHANNELS = 3
_POLL_CADENCE = 300
_POLL_ARGS = ["probe.py", "--host", HOST, "--minutes", "15", "--poll"]


@pytest.fixture
def probe(monkeypatch, monitor):
    """The environment is the only token source even during a simulated session."""
    from tools import probe

    monkeypatch.setenv("COMELIT_TOKEN", TOKEN)

    return probe


def test_imports() -> None:
    """Importing the integration package would pull in the command path indirectly."""
    modules = subprocess.check_output([sys.executable, "-I", "-c", _IMPORTS], text=True)
    assert _FORBIDDEN.isdisjoint(name.split(".")[-1] for name in modules.split())


def test_token_argument() -> None:
    """Even usage errors must keep accidental command line credentials private."""
    result = subprocess.run(
        [sys.executable, str(_SCRIPT), "--host", HOST, "--token", TOKEN],
        capture_output=True, text=True, check=False, env={**os.environ, "COMELIT_TOKEN": ""},
    )

    assert result.returncode and "usage" in result.stderr
    assert TOKEN not in result.stdout + result.stderr


async def test_safe_report(probe, monitor, capsys) -> None:
    """The first report may include unfamiliar fields and nested credentials."""
    monitor.info.update({"user-token": TOKEN, "other": f"echo={TOKEN.upper()}",
                         "nested": [{"password": _SECRET, "privateKey": _SECRET}], "id": "a" * len(TOKEN)})
    assert await probe.run(HOST, 0)

    out, err = capsys.readouterr()
    assert TOKEN not in (out + err).lower() and _SECRET not in out + err
    assert "a" * len(TOKEN) not in out
    assert "MSVF" in out and "user-token" in out and "redacted" in out

    assert "door SB100001 output=1 peer=yes submit" in out
    assert "actuator SBIO0255 output=1 peer=no reject unsupported_target" in out
    assert "ACK accepted" in out and "renewal accepted" in out
    assert "opcode=0x1800 action=0x0000 stamp=0x" in out
    _assert_read_only(monitor)


@pytest.mark.parametrize(("frame", "expected"), [
    (_RING, "ring PP caller=SB100001"),
    (_RING.replace(b"PP", b"FF"), "ring FF caller=SB100001"),
    (_RING.replace(b"SB100001", b"B100001"), "ring PP caller=B100001"),
    (_ALERT, "ring caller=00000100"),
])
def test_caller(probe, frame, expected) -> None:
    """Floor calls can carry the entrance address even when HA reroutes them."""
    assert expected in probe._frame_line("CTPP", frame)


def test_caller_redaction(probe) -> None:
    """An unbounded address search could print a prefix of a token."""
    line = probe._frame_line("CTPP", _RING.replace(b"SB100001", TOKEN.encode()))
    assert "caller=unknown" in line and "ababab" not in line
    assert "caller=" not in probe._frame_line("CTPP", _UNKNOWN)


@pytest.mark.parametrize(("info", "source"), [
    ({"serial-code": _SERIAL, "mac-address": _MAC, "mac": _MAC}, "serial"),
    ({"serial-code": "unknown", "mac-address": _MAC, "mac": _MAC}, "mac-address"),
    ({"mac-address": "000000000000", "mac": _MAC}, "mac"),
    ({"serial-code": "0000", "mac": "invalid", "model": "MSVF"}, "none"),
])
def test_identity(probe, info, source, capsys) -> None:
    """Redaction can hide the usable serial even when a MAC also exists."""
    probe._server_info({**info, TOKEN: TOKEN}, TOKEN)

    out = capsys.readouterr().out
    assert f"identity source = {source} " in out

    summary = out.splitlines()[-1]
    assert set(json.loads(summary.split("server-info keys = ")[1])) == {*info, "[redacted]"}
    assert _SERIAL not in out and TOKEN not in out and _MAC not in summary


async def test_probe_traffic(probe, monitor, monkeypatch, capsys) -> None:
    """CSPB and unknown call frames must stay visible during renewal."""
    monkeypatch.setattr(probe, "RENEWAL_INTERVAL", _SHORT)

    confirmed = _watch_renewal(probe, monkeypatch)
    task = asyncio.create_task(probe.run(HOST, _LIMIT))

    try:
        await _exercise(monitor, confirmed)
    finally:
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    out = capsys.readouterr().out
    _assert_traffic(out)
    _assert_read_only(monitor)


async def test_unconfirmed(probe, monitor, monkeypatch, capsys, caplog) -> None:
    """A failed registration should still explain the device response."""
    original = monitor._responses
    monkeypatch.setattr(probe, "REGISTRATION_TIMEOUT", _SHORT)
    monkeypatch.setattr(monitor, "_responses", lambda body: (
        (_BAD_STAMP + TOKEN.encode(),) if body.startswith(_INIT) else original(body)
    ))
    assert not await probe.run(HOST, 0)

    out, err = capsys.readouterr()
    assert "stamp mismatch" in out and "registration failed" in out
    assert TOKEN not in out + err + caplog.text
    assert monitor.writer.is_closing() or monitor.writer.close.called


async def test_silent(probe, monitor, monkeypatch, capsys) -> None:
    """A saved report needs the failure reason even when stderr goes elsewhere."""
    original = monitor._responses
    monkeypatch.setattr(probe, "REGISTRATION_TIMEOUT", _SHORT)
    monkeypatch.setattr(monitor, "_responses", lambda body: () if body.startswith(_INIT) else original(body))

    assert not await probe.run(HOST, 0)
    assert "no ACK" in capsys.readouterr().out
    _assert_read_only(monitor)


async def test_no_token(probe, monitor, monkeypatch) -> None:
    """A missing token should never prompt or send a packet."""
    monkeypatch.delenv("COMELIT_TOKEN")
    assert not await probe.run(HOST, 0)
    assert monitor.connections == 0


async def test_poll(probe, monitor, monkeypatch, capsys) -> None:
    """A shared frame log could hide a second registration on the polling socket."""
    monkeypatch.setattr(sys, "argv", _POLL_ARGS)

    args = probe._arguments()
    assert probe.POLL_INTERVAL == _POLL_CADENCE

    secondary = Monitor()
    done = _watch_poll(probe, monkeypatch, monitor, secondary)
    await _poll_session(probe, args, done)

    out = capsys.readouterr().out
    assert "poll ok registration=confirmed" in out
    assert TOKEN not in out
    _assert_read_only(monitor)
    _assert_poll_reads(secondary)


async def test_poll_error(probe, monitor, monkeypatch, capsys) -> None:
    """A failed poll must leave the call reader alive and hide the exception text."""
    monkeypatch.setattr(sys, "argv", _POLL_ARGS)

    secondary = Monitor()
    done = _watch_poll(probe, monkeypatch, monitor, secondary)

    def _fail(request):
        raise RuntimeError(TOKEN)

    monkeypatch.setattr(secondary, "_json", _fail)
    await _poll_session(probe, probe._arguments(), done)

    out, err = capsys.readouterr()
    assert "poll error=RuntimeError registration=confirmed" in out
    assert TOKEN not in out + err
    assert not secondary.control and secondary.writer.close.called
    _assert_read_only(monitor)


async def test_poll_disconnect(probe, monitor, monkeypatch, capsys) -> None:
    """Another login might displace the held session before the poll finishes."""
    secondary = Monitor()
    _watch_poll(probe, monkeypatch, monitor, secondary)

    original = secondary._json

    def _displace(request):
        if request["message"] == "access":
            monitor.reader.feed_eof()
        return original(request)

    monkeypatch.setattr(secondary, "_json", _displace)
    assert not await asyncio.wait_for(probe.run(HOST, _LIMIT, poll=True), _LIMIT)

    out = capsys.readouterr().out
    assert "registration=disconnected" in out and "CTPP disconnected" in out
    assert monitor.writer.close.called and secondary.writer.close.called
    assert not secondary.control


def _watch_poll(probe, monkeypatch, primary, secondary):
    async def _connect(*args):
        return await (secondary if primary.connections else primary).connect(*args)

    done = asyncio.Event()
    emit = probe._print

    def _observe(line):
        emit(line)

        if "poll " in line and "registration=" in line:
            done.set()

    monkeypatch.setattr(asyncio, "open_connection", _connect)
    monkeypatch.setattr(probe, "_print", _observe)
    monkeypatch.setattr(probe, "POLL_INTERVAL", _SHORT)

    return done


async def _poll_session(probe, args, done):
    task = asyncio.create_task(probe.run(args.host, args.minutes, poll=args.poll))

    try:
        await asyncio.wait_for(done.wait(), _LIMIT)
        assert not task.done()
    finally:
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task


def _assert_poll_reads(secondary):
    assert secondary.connections == 1
    assert secondary.writer.close.called and not secondary.control

    bodies = [_body(packet) for packet in secondary.frames]
    assert [json.loads(body)["message"] for body in bodies if body.startswith(b"{")] == [
        "access", "server-info", "get-configuration"
    ]
    assert sum(body.startswith(_CLOSE) for body in bodies) == _POLL_CHANNELS


def _assert_traffic(out):
    assert "ring PP" in out and "ring FF" in out and "unrecognized" in out
    assert "channel=CSPB opcode=0x1234" in out and "CSPB=1" in out
    assert "renewal confirmed" in out and "CTPP=" in out and "UAUT=1" in out
    assert _SECRET not in out


def _watch_renewal(probe, monkeypatch):
    confirmed = asyncio.Event()
    emit = probe._print

    def _observe(line):
        emit(line)

        if line == "renewal confirmed":
            confirmed.set()

    monkeypatch.setattr(probe, "_print", _observe)

    return confirmed


async def _exercise(monitor, confirmed):
    async with asyncio.timeout(_LIMIT):
        while not monitor.control:
            await asyncio.sleep(0)

        ctpp = _channel(monitor, b"CTPP")
        monitor.inject(bytes.fromhex("3412") + _SECRET.encode(), _channel(monitor, b"CSPB"))

        for frame in (_RING, _RING.replace(b"PP", b"FF"), _UNKNOWN):
            monitor.inject(frame, ctpp)

        await confirmed.wait()


def _channel(monitor, name):
    body = next(_body(packet) for packet in monitor.frames if _body(packet).startswith(_OPEN) and name in packet)
    return int.from_bytes(_request_id(body), "little")


def _assert_read_only(monitor):
    assert monitor.connections == 1

    bodies = [_body(packet) for packet in monitor.frames]
    assert [json.loads(body)["message"] for body in bodies if body.startswith(b"{")] == [
        "access", "server-info", "get-configuration"
    ]
    assert sum(body.startswith(_CLOSE) for body in bodies) == _CHANNELS
    assert monitor.writer.close.called and monitor.control

    for body in monitor.control:
        if body.startswith(_INIT):
            assert body[_FLAGS] == _REGISTER and b"SB100001" not in body
        else:
            assert body.startswith((_ACK, _CONFIRM)) and body[_AFTER_STAMP:] == _ACK_BODY
