"""End-to-end relay safety on a simulated shared connection."""

import asyncio
import json
import logging
import struct
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from conftest import HOST, SERIAL, TOKEN
from homeassistant.config_entries import ConfigEntryState
from homeassistant.exceptions import (
    ConfigEntryAuthFailed,
    ConfigEntryNotReady,
    HomeAssistantError,
)

from custom_components import comelit_intercom as integration
from custom_components.comelit_intercom import (
    binary_sensor,
    button,
    camera,
    coordinator,
    entity,
    event,
    sensor,
)
from custom_components.comelit_intercom.icona import client as transport
from custom_components.comelit_intercom.icona import vip_listener
from custom_components.comelit_intercom.icona.exceptions import ProtocolError

_TRANSLATIONS = Path(integration.__file__).parent / "translations" / "en.json"
_RING = bytes.fromhex("c018 04030201 0028 5050 ffffffff") + b"SB100001\0SB0000011\0"
_ALERT = bytes.fromhex("6018 04030201 0001 ffffffff") + b"B100001\0SB0000011\0"
_MISSED = bytes.fromhex("4018 04030201 0000 ffffffff") + b"B100001\0SB0000011\0"
_FLOOD = 256
_CYCLES = 64
_REBOOT = bytes.fromhex("ef01 0300 02000000")
_LE_ID = struct.Struct("<Hxx")
_EXPECTED = 0x01020304
_GOOD_ACK = bytes.fromhex("0018 04030201 0000")
_UNEXPECTED = bytes.fromhex("0018 04030201 0002") + TOKEN.encode()
_BAD_ACK = bytes.fromhex("0018 12345678 0000")
_RENEW = bytes.fromhex("6018 04030201 0010")
_FROZEN_TIME = 0xFFFFFFFE
_STAMP = slice(2, 6)
_DISTINCT_STAMPS = 10
_FIRST = "SB100001"
_SECOND = "SB100002"
_TAP_COUNT = 5
_WRITTEN_BEFORE_RESET = 4
_PREVIOUS = -2
_TARGET = bytes.fromhex("000d 002d")
_FLAGS = slice(6, 10)
_ADDRESS = slice(10, 18)
_DEADLINE = 0.02
_WAIT_LIMIT = 0.25
_INTERRUPTED_OPS = [b"\x00\x18", b"\x20\x18", b"\xc0\x18", b"\x00\x18"]

_REGISTRATION_COUNT = 4

_REGISTRATION_OPS = [b"\xc0\x18", b"\x00\x18", b"\x20\x18"]
_OP = slice(0, 2)


@pytest.fixture
async def bridge(monitor):
    """Use real entry setup so command tests share the listener's registration."""
    async with _loaded() as instance:
        yield instance


@pytest.mark.parametrize("probe", ["async_camera_image", "stream_source"])
async def test_camera_probe(bridge, monitor, monkeypatch, probe: str) -> None:
    """An unsolicited HA camera refresh must leave the gate usable."""
    bridge.vip_config["user-parameters"]["entrance-address-book"] = [_door(_FIRST)]

    forwarded = bridge.hass.config_entries.async_forward_entry_setups.call_args.args[1]

    if "camera" in forwarded:
        await _probe_camera(bridge, monkeypatch, probe)

    assert await _press(await _entity(bridge, _FIRST)) == "submitted"
    assert _targets(monitor) == [_FIRST]
    assert "camera" not in forwarded


@pytest.mark.parametrize(("tag", "caller"), [(b"PP", _FIRST), (b"FF", "SB000001")])
async def test_call_tag(bridge, tag, caller) -> None:
    """Call length can vary while the origin tag stays stable."""
    frame = _RING.replace(b"PP", tag).replace(bytes.fromhex("0028"), bytes.fromhex("0029"))
    await bridge._listener._process_message(frame)
    bridge.hass.bus.async_fire.assert_called_once()
    assert bridge.hass.bus.async_fire.call_args.args[1]["caller"] == caller


async def test_unknown_call_tag(bridge, caplog) -> None:
    """Unknown variants need diagnostics without leaking their payload."""
    frame = _RING.replace(b"PP", b"XX") + TOKEN.encode()
    caplog.clear()
    await bridge._listener._process_message(frame)
    assert caplog.messages == [f"Unrecognized opcode 0x18C0 length {len(frame)}"]
    assert caplog.records[0].levelno == logging.WARNING
    bridge.hass.bus.async_fire.assert_not_called()


@pytest.mark.parametrize("factory", [sensor.ComelitRingCountSensor, sensor.ComelitLastRingSensor,
                                     binary_sensor.ComelitRingingSensor])
async def test_missed(bridge, factory, monkeypatch) -> None:
    """Counting the missed event would double every unanswered call."""
    monkeypatch.setattr(binary_sensor, "async_call_later", Mock())

    instance = factory(bridge)
    instance.async_write_ha_state = Mock()
    instance._handle_ring({"event_type": "ring"})
    instance._handle_ring({"event_type": "missed_call"})
    instance.async_write_ha_state.assert_called_once()


async def test_floor(bridge) -> None:
    """The panel address alone would misroute a floor alert to the entrance."""
    listener = bridge._listener
    await listener._process_message(_RING.replace(b"PP", b"FF"))
    await listener._process_message(_ALERT)
    await listener._process_message(_MISSED)

    events = [call.args[1] for call in bridge.hass.bus.async_fire.call_args_list]
    assert [(item["event_type"], item["caller"]) for item in events] == [
        ("ring", "SB000001"), ("missed_call", "SB000001")
    ]


async def test_replay(bridge) -> None:
    """Retransmission after a reconnect must not notify the owner twice."""
    await bridge._listener._process_message(_RING)
    await bridge._reconnect_shared()
    await bridge._listener._process_message(_RING)
    bridge.hass.bus.async_fire.assert_called_once()


async def test_cspb_flood(bridge, monitor, caplog) -> None:
    """An idle secondary channel must not cost the owner a ring."""
    caplog.set_level(logging.DEBUG)

    client = bridge.shared_client
    secondary = client.get_channel("CSPB")

    for _ in range(_FLOOD):
        monitor.inject(TOKEN.encode(), secondary.server_channel_id)

    monitor.inject(_RING, bridge._gate_channel.server_channel_id)
    await _until(lambda: bridge.hass.bus.async_fire.called or not client.connected)
    assert client.connected and bridge.shared_client is client
    bridge.hass.bus.async_fire.assert_called_once()
    assert secondary.response_queue.empty()

    await bridge.async_shutdown()
    assert caplog.messages.count(f"Discarded {_FLOOD} unread CSPB frames") == 1
    assert TOKEN not in caplog.text


async def test_renewals(bridge, monitor, monkeypatch) -> None:
    """Ring frames can interrupt the registration handshake on every renewal."""
    original = monitor._responses
    monkeypatch.setattr(monitor, "_responses", lambda body: _interleave(original(body)))

    listener = bridge._listener

    clock = Mock()
    monkeypatch.setattr(vip_listener, "time", clock)

    for cycle in range(_CYCLES):
        clock.monotonic.return_value = cycle * coordinator._KEEPALIVE_INTERVAL
        await _renew_locked(bridge)
        assert bridge.hass.bus.async_fire.call_count == cycle + 1
        assert bridge.hass.bus.async_fire.call_args.args[1]["event_type"] == "ring"

    assert bridge._listener is listener
    assert listener.running
    assert not _targets(monitor)


@pytest.mark.parametrize("fault", ["wifi", "reboot"])
async def test_health(bridge, monitor, fault) -> None:
    """Both EOF and channel closure require a fresh registration before more calls."""
    health = binary_sensor.ComelitConnectivitySensor(bridge)
    bridge.last_update_success = False
    assert health.is_on
    bridge.last_update_success = True

    old = bridge.shared_client

    if fault == "wifi":
        monitor.reader.feed_eof()
    else:
        monitor.inject(_REBOOT + _LE_ID.pack(bridge._gate_channel.server_channel_id))

    await _until(lambda: bridge.shared_client is not old and health.is_on)
    monitor.inject(_RING, bridge._gate_channel.server_channel_id)
    await _until(lambda: bridge.hass.bus.async_fire.called)
    assert not _targets(monitor)


@pytest.mark.parametrize("replies", [(_BAD_ACK, _RENEW), (_RENEW, _RENEW), ()])
async def test_unconfirmed_health(bridge, monitor, monkeypatch, replies) -> None:
    """A silent or stale registration must not keep connectivity green."""
    health = binary_sensor.ComelitConnectivitySensor(bridge)
    monkeypatch.setattr(coordinator, "_KEEPALIVE_TIMEOUT", _DEADLINE)

    old = bridge.shared_client

    with monkeypatch.context() as fault:
        fault.setattr(monitor, "_responses", lambda body: replies if body.startswith(_REGISTRATION_OPS[0]) else ())
        await asyncio.wait_for(_renew_locked(bridge), _WAIT_LIMIT)
        assert not health.is_on

    await _until(lambda: bridge.shared_client is not old and health.is_on)
    assert not _targets(monitor)


@pytest.mark.parametrize(("replies", "warning"), [
    ((), "no ACK"),
    ((_BAD_ACK, _RENEW), "stamp mismatch expected 0x01020304 or 0x02010384 received 0x78563412"),
    ((_GOOD_ACK,), "no renewal"),
    ((_UNEXPECTED,), "unexpected opcode 0x1800 action 0x0002"),
])
async def test_registration_warning(bridge, monitor, monkeypatch, caplog, replies, warning) -> None:
    """A failed handshake needs enough evidence to distinguish firmware variants."""
    monkeypatch.setattr(coordinator, "_KEEPALIVE_TIMEOUT", _DEADLINE)
    monkeypatch.setattr(bridge, "_next_seed", lambda: _EXPECTED)

    with monkeypatch.context() as fault:
        fault.setattr(monitor, "_responses", lambda body: replies if body.startswith(_REGISTRATION_OPS[0]) else ())
        await asyncio.wait_for(_renew_locked(bridge), _WAIT_LIMIT)

    assert any(warning in r.message and r.levelno == logging.WARNING for r in caplog.records)
    assert TOKEN not in caplog.text and TOKEN.encode().hex() not in caplog.text


async def test_unexpected_start(bridge, monitor, monkeypatch, caplog) -> None:
    """A startup exception must not leave the listener down until reload."""
    await coordinator._cancel(bridge._keepalive_task)
    await bridge._drop_shared()

    original = bridge._connect_shared

    async def _fail_once():
        monkeypatch.setattr(bridge, "_connect_shared", original)

        raise RuntimeError(TOKEN)

    monkeypatch.setattr(bridge, "_connect_shared", _fail_once)
    await bridge.async_start_shared()
    await _until(lambda: bridge.registered)
    assert "Shared connection failed (RuntimeError)" in caplog.text
    assert TOKEN not in caplog.text
    assert not _targets(monitor)


async def test_reconnect_race(bridge, monitor, monkeypatch) -> None:
    """An unloaded entry must not install a late replacement connection."""
    started, release = asyncio.Event(), asyncio.Event()

    async def _pause(*args):
        started.set()
        await release.wait()

        return await monitor.connect(*args)

    monkeypatch.setattr(asyncio, "open_connection", _pause)
    bridge._on_shared_disconnect()
    await asyncio.wait_for(started.wait(), _WAIT_LIMIT)

    await asyncio.wait_for(bridge.async_shutdown(), _WAIT_LIMIT)
    release.set()
    await asyncio.sleep(0)
    assert bridge.shared_client is None
    assert not bridge._reconnecting


async def test_ring_then_press(bridge, monitor, monkeypatch) -> None:
    """A ring notification needs immediate access to the shared registration."""
    bridge.vip_config["user-parameters"]["entrance-address-book"] = [_door(_FIRST)]

    async def _preview(*args, **kwargs):
        bridge.stream._session = Mock(active=True, stop=AsyncMock())
        return False

    preview = AsyncMock(side_effect=_preview)
    monkeypatch.setattr(bridge.stream, "async_start_inbound", preview, raising=False)
    await bridge._listener._process_message(_RING)
    await asyncio.sleep(0)
    bridge.hass.bus.async_fire.assert_called_once()

    await (await _entity(bridge, _FIRST)).async_press()
    assert _targets(monitor) == [_FIRST]
    preview.assert_not_awaited()


async def test_tap_reply_is_not_ring(bridge, monitor, monkeypatch) -> None:
    """The TAP request and the call init share a prefix."""
    original = monitor._responses
    monkeypatch.setattr(monitor, "_responses", lambda body: (body,) if body[_FLAGS] == _TARGET else original(body))

    processed = _watch_reply(bridge._listener, monkeypatch)
    await (await _entity(bridge, _FIRST)).async_press()
    await asyncio.wait_for(processed.wait(), _WAIT_LIMIT)
    bridge.hass.bus.async_fire.assert_not_called()


@pytest.mark.parametrize("platform", [event, camera])
async def test_subscription(bridge, monkeypatch, platform) -> None:
    """Missing subscriptions leave entities stale after recovery."""
    added = AsyncMock()
    monkeypatch.setattr(entity.ComelitEntity, "async_added_to_hass", added)
    monkeypatch.setattr(platform, "async_dispatcher_connect", Mock(), raising=False)

    instance = _ring_event(bridge) if platform is event else camera.ComelitEntranceCamera(bridge, "Gate", _FIRST)
    instance.hass = bridge.hass
    await instance.async_added_to_hass()
    added.assert_awaited_once()


@pytest.mark.parametrize("platform", [event, sensor])
async def test_ring_metadata(bridge, platform) -> None:
    """Only local call details belong in entity history."""
    local = {"caller": _FIRST, "doorbell": "Gate", "source": "local"}
    instance = _ring_event(bridge) if platform is event else sensor.ComelitLastRingSensor(bridge)
    instance.async_write_ha_state = Mock()
    instance._trigger_event = Mock()
    instance._handle_ring({**local, "call_id": "obsolete", "notification": "obsolete"})

    if platform is event:
        instance._trigger_event.assert_called_once_with("ring", local)
    else:
        assert instance.extra_state_attributes == local


async def test_stamps(monitor, monkeypatch) -> None:
    """Two presses and a renewal can occur in the same second across a wrap."""
    monkeypatch.setattr(coordinator, "time", Mock(time=Mock(return_value=_FROZEN_TIME)))

    books = monitor.vip["user-parameters"]
    books["opendoor-address-book"].append(_door(_SECOND))
    books["opendoor-actions"] = [{"action": "peer", **_door(addr)} for addr in (_FIRST, _SECOND)]

    async with _loaded() as instance:
        await (await _entity(instance, _FIRST)).async_press()
        await _renew_locked(instance)
        await (await _entity(instance, _SECOND)).async_press()

    # Each registration uses init and ACK stamps. Each TAP uses three more.
    assert len({frame[_STAMP] for frame in monitor.control}) == _DISTINCT_STAMPS


async def test_duplicate_names(monitor) -> None:
    """Two entrances can have identical names and output numbers."""
    books = monitor.vip["user-parameters"]
    books["opendoor-address-book"].append(_door(_SECOND))
    books["opendoor-actions"] = [{"action": "peer", **_door(_SECOND)}]

    async with _loaded() as instance:
        await _press(await _entity(instance, _SECOND))
        assert _targets(monitor) == [_SECOND]


async def test_changed_address_book(bridge, monitor) -> None:
    """A replacement with the same name must never inherit a button press."""
    original = await _entity(bridge, _FIRST)
    monitor.vip["user-parameters"]["opendoor-address-book"] = [_door(_SECOND)]
    await bridge.async_refresh()
    assert await _press(original) == "invalid_mapping"
    assert not _targets(monitor)
    assert original.available


async def test_registration_failure(bridge, monitor, monkeypatch) -> None:
    """A registration timeout cannot have pulsed the relay."""
    monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)
    assert await _press(await _entity(bridge, _FIRST)) == "expired"
    assert bridge.last_outcome.status == "not_sent"
    assert bridge.last_outcome.frames_written == 0
    assert not _relay_frames(monitor, _FIRST)


@pytest.mark.parametrize("reason", ["book_changed", "connection_changed", "busy_video"])
@pytest.mark.parametrize("started", [False, True])
async def test_relay_boundary(bridge, monitor, monkeypatch, reason: str, started: bool) -> None:
    """A poll or ownership change must not truncate a pulse already in flight."""
    opener = await _entity(bridge, _FIRST)

    with monkeypatch.context() as change:
        _switch_during_drain(bridge, monitor, change, reason, started)
        assert await _press(opener) == ("submitted" if started else reason)

    assert len(_relay_frames(monitor, _FIRST)) == (_TAP_COUNT if started else 0)
    assert bridge.last_outcome.frames_written == (_TAP_COUNT if started else 0)


async def test_reset(bridge, monitor) -> None:
    """A reset after the relay request leaves the physical outcome unknown."""
    connections = monitor.connections
    monitor.writer.drain.side_effect = lambda: _reset_after_request(monitor)

    assert await _press(await _entity(bridge, _FIRST)) == "partial_write"
    assert bridge.last_outcome.frames_written == _WRITTEN_BEFORE_RESET
    assert bridge.last_outcome.frames_total == _TAP_COUNT
    assert [body[_OP] for body in _relay_frames(monitor, _FIRST)] == _INTERRUPTED_OPS
    assert _targets(monitor) == [_FIRST]
    assert monitor.connections == connections


async def test_silent_monitor(bridge, monitor, caplog) -> None:
    """A successful drain cannot confirm relay movement."""
    opener = await _entity(bridge, _FIRST)

    caplog.set_level(logging.INFO)
    await opener.async_press()
    assert "submitted" in caplog.text.lower()
    assert TOKEN not in caplog.text
    assert bridge.last_outcome.frames_written == bridge.last_outcome.frames_total == _TAP_COUNT

    assert _targets(monitor) == [_FIRST]


async def test_duplicate_press(bridge, monitor) -> None:
    """Double taps can overlap before the first command finishes."""
    opener = await _entity(bridge, _FIRST)
    results = await asyncio.gather(_press(opener), _press(opener))
    assert sorted(results) == ["duplicate_suppressed", "submitted"]
    assert _targets(monitor) == [_FIRST]


async def test_disconnect_while_queued(bridge, monitor) -> None:
    """A command waiting for ownership predates the replacement registration."""
    opener = await _entity(bridge, _FIRST)

    async with bridge.ctpp_lock:
        task = asyncio.create_task(_press(opener))
        await asyncio.sleep(0)
        assert not task.done()
        await bridge.shared_client.disconnect()

    await task
    await _until(lambda: bridge.registered)
    assert task.result() in ("disconnected", "connection_changed")
    assert bridge.shared_client.connected
    assert not _targets(monitor)


async def test_lock_deadline(bridge, monitor, monkeypatch) -> None:
    """A busy registration must consume the command budget."""
    monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)

    opener = await _entity(bridge, _FIRST)

    async with bridge.ctpp_lock:
        assert await asyncio.wait_for(_press(opener), _WAIT_LIMIT) == "expired"

    assert not _targets(monitor)


async def test_lifecycle(monitor) -> None:
    """Registration ACKs use the same opcodes as opening commands."""
    async with _loaded() as instance:
        await instance._reregister_ctpp(instance.shared_client)
        await instance._reconnect_shared()

    async with _loaded():
        pass

    assert [body[_OP] for body in monitor.control] == _REGISTRATION_OPS * _REGISTRATION_COUNT
    assert all(b"SB1000" not in body and b"SBIO" not in body for body in monitor.control)


async def test_ambiguous_peer(monitor) -> None:
    """An index alone cannot identify which door needs TAP."""
    monitor.vip["user-parameters"]["opendoor-address-book"].append(_door(_SECOND))

    async with _loaded() as instance:
        assert await _press(await _entity(instance, _FIRST)) == "invalid_mapping"
        assert not _targets(monitor)


async def test_peer_index(monitor) -> None:
    """Firmware can serialize the action index as text."""
    monitor.vip["user-parameters"]["opendoor-actions"][0]["output-index"] = "1"

    async with _loaded() as instance:
        await _press(await _entity(instance, _FIRST))
        assert _targets(monitor) == [_FIRST]


async def test_drain_deadline(bridge, monitor, monkeypatch) -> None:
    """A stalled drain can leave a partial command at the monitor."""
    monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)
    monkeypatch.setattr(coordinator, "_TAP_SETTLE_SECONDS", 0)

    async def _stall() -> None:
        if _relay_frames(monitor, _FIRST):
            await asyncio.Event().wait()

    monitor.writer.drain.side_effect = _stall

    opener = await _entity(bridge, _FIRST)
    assert await asyncio.wait_for(_press(opener), _WAIT_LIMIT) == "partial_write"
    assert len(_relay_frames(monitor, _FIRST)) == 1


async def test_actuator_names(monitor) -> None:
    """An actuator can share its display name with another relay."""
    second = "SBIO0254"
    monitor.vip["user-parameters"]["actuator-address-book"].append(_door(second))

    async with _loaded() as instance:
        assert await _press(await _entity(instance, second)) == "unsupported_target"
        assert not _relay_frames(monitor, second)
        assert not _relay_frames(monitor, "SBIO0255")


async def test_legacy_press(monitor) -> None:
    """A missing peer action cannot authorize a legacy sequence on shared CTPP."""
    monitor.vip["user-parameters"]["opendoor-actions"] = []

    async with _loaded() as instance:
        assert await _press(await _entity(instance, _FIRST)) == "unsupported_target"
        assert not _relay_frames(monitor, _FIRST)


async def test_video_active(bridge, monitor) -> None:
    """A refused press must leave the shared reader intact."""
    bridge.stream._session = Mock(active=True, stop=AsyncMock())
    assert await _press(await _entity(bridge, _FIRST)) == "busy_video"
    assert not _targets(monitor)
    assert bridge._listener.running


async def test_identity_changed(monitor) -> None:
    """A reused address between discovery and setup must not enable commands."""
    monitor.info["serial-code"] = "replacement"

    with pytest.raises(ConfigEntryNotReady):
        async with _loaded():
            pass

    assert not monitor.control


async def test_identity_shared(bridge, monitor) -> None:
    """A different device may accept the token after a shared socket reconnect."""
    monitor.info["serial-code"] = "replacement"

    controls = monitor.control

    with pytest.raises(ProtocolError):
        await bridge._connect_shared()

    assert monitor.control == controls


@pytest.mark.parametrize("field", ["apt-address", "apt-subaddress"])
async def test_incomplete_vip(bridge, monitor, field) -> None:
    """A partial configuration must not poison the next reconnect."""
    previous = bridge.vip_config
    del monitor.vip[field]
    await bridge.async_refresh()
    assert not bridge.last_update_success
    assert bridge.vip_config is previous


async def test_auth_denied(monitor) -> None:
    """Failed authentication must stop setup before CTPP registration."""
    entry = _entry()
    entry.data["token"] = "f" * len(TOKEN)

    with pytest.raises(ConfigEntryAuthFailed):
        await integration.async_setup_entry(Mock(is_stopping=False), entry)

    assert monitor.connections == 1
    assert not monitor.control


async def test_button_name(bridge) -> None:
    """A momentary relay cannot report a persistent lock state."""
    opener = await _entity(bridge, _FIRST)
    translations = json.loads(_TRANSLATIONS.read_text())

    opener.platform_data = Mock(
        platform_name="comelit_intercom", domain="button",
        platform_translations={"component.comelit_intercom.entity.button.open.name": translations["entity"]["button"]["open"]["name"]},
    )

    assert opener.name == "Open Gate"
    assert opener.has_entity_name
    assert "lock" not in integration.PLATFORMS


async def test_poll_stall(monitor, monkeypatch) -> None:
    """TCP acceptance cannot establish that setup will ever finish."""
    monkeypatch.setattr(coordinator, "_POLL_SECONDS", _DEADLINE)
    monkeypatch.setattr(monitor, "_responses", lambda body: ())

    with pytest.raises(ConfigEntryNotReady):
        await asyncio.wait_for(integration.async_setup_entry(Mock(is_stopping=False), _entry()), _WAIT_LIMIT)

    monitor.writer.close.assert_called_once()


async def test_poll_reset(bridge, monitor, monkeypatch) -> None:
    """After a reset the next access must open its own UAUT channel."""
    with monkeypatch.context() as fault:
        fault.setattr(monitor, "_json", Mock(side_effect=ConnectionResetError))
        await bridge.async_refresh()
        assert not bridge.last_update_success

    first = len(monitor.frames)
    await bridge.async_refresh()
    assert b"UAUT" in monitor.frames[first]
    assert bridge.last_update_success


async def test_poll_close(monitor, monkeypatch) -> None:
    """A peer can stop responding during cancellation cleanup."""
    monkeypatch.setattr(transport, "_CLOSE_SECONDS", _DEADLINE)

    client = transport.IconaBridgeClient(HOST)
    await client.connect()
    monitor.writer.wait_closed.side_effect = asyncio.Event().wait
    await asyncio.wait_for(client.disconnect(), _WAIT_LIMIT)
    monitor.writer.transport.abort.assert_called_once()


async def test_stale_poll(bridge, monitor) -> None:
    """An unrelated polling error must not disable the shared connection."""
    opener = await _entity(bridge, _FIRST)
    bridge.last_update_success = False
    assert opener.available
    await opener.async_press()
    assert _targets(monitor) == [_FIRST]

    bridge.entry.state = ConfigEntryState.NOT_LOADED
    assert not opener.available


async def test_diagnostic(bridge) -> None:
    """Automations need the last reason even when ring events are off."""
    bridge.events_manager = None

    entities = []
    await sensor.async_setup_entry(bridge.hass, bridge.entry, entities.extend)

    diagnostic, = entities
    opener = await _entity(bridge, _FIRST)
    await opener.async_press()
    assert diagnostic.native_value == "submitted"
    assert diagnostic.extra_state_attributes["frames_written"] == _TAP_COUNT

    assert await _press(opener) == "duplicate_suppressed"
    assert diagnostic.native_value == "not_sent"
    assert diagnostic.extra_state_attributes["reason"] == "duplicate_suppressed"
    assert datetime.fromisoformat(diagnostic.extra_state_attributes["timestamp"]).tzinfo


@pytest.mark.parametrize("reason", ["connection_changed", "busy_video"])
@pytest.mark.parametrize("hold", [False, True])
async def test_queued_owner(bridge, monitor, monkeypatch, reason: str, hold: bool) -> None:
    """An old client can still accept bytes after ownership has changed."""
    if hold:
        monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)

    opener = await _entity(bridge, _FIRST)

    with monkeypatch.context() as owner:
        async with bridge.ctpp_lock:
            task = asyncio.create_task(_press(opener))
            await asyncio.sleep(0)
            assert not task.done()
            _change_owner(bridge, reason, owner)

            if hold:
                await asyncio.wait_for(task, _WAIT_LIMIT)

        assert await task == reason

    assert not _relay_frames(monitor, _FIRST)


async def test_short_renewal(bridge, monitor, monkeypatch) -> None:
    """Rejecting every overlap would lose valid presses during routine renewal."""
    opener = await _entity(bridge, _FIRST)

    async with _held_renewal(bridge, monkeypatch):
        task = asyncio.create_task(_press(opener))
        await asyncio.sleep(0)
        assert not task.done()

    assert await task == "submitted"
    assert _targets(monitor) == [_FIRST]


async def test_keepalive_expiry(bridge, monitor, monkeypatch) -> None:
    """Waiting for renewal cannot extend the original deadline."""
    monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)

    async with _held_renewal(bridge, monkeypatch):
        assert await _press(await _entity(bridge, _FIRST)) == "busy_keepalive"

    assert not _relay_frames(monitor, _FIRST)


def _interleave(replies):
    if not replies:
        return ()

    ack, renewal = replies

    return ack, _RING, renewal


async def _until(predicate):
    async with asyncio.timeout(_WAIT_LIMIT):
        while not predicate():
            await asyncio.sleep(0)


async def _probe_camera(bridge, monkeypatch, probe: str) -> None:
    async def _start(*args):
        bridge.stream._session = Mock(active=True, stop=AsyncMock())

    monkeypatch.setattr(bridge.stream, "async_get_image", _start)
    monkeypatch.setattr(bridge.stream, "async_stream_source", _start)

    entities = []
    await camera.async_setup_entry(bridge.hass, bridge.entry, entities.extend)
    await getattr(entities[0], probe)()


def _switch_during_drain(bridge, monitor, change, reason, started):
    def _switch():
        if bool(_relay_frames(monitor, _FIRST)) != started:
            return

        if reason == "book_changed":
            change.setattr(bridge, "vip_config", {})
        elif reason == "connection_changed":
            change.setattr(bridge, "_gate_channel", Mock())
        else:
            _change_owner(bridge, reason, change)

    monitor.writer.drain.side_effect = _switch


def _change_owner(bridge, reason: str, monkeypatch) -> None:
    if reason == "connection_changed":
        monkeypatch.setattr(bridge, "_shared_client", Mock(connected=True))
    else:
        monkeypatch.setattr(bridge.stream, "_session", Mock(active=True, stop=AsyncMock()))


def _ring_event(bridge):
    return event.ComelitDoorbellEvent(bridge, _FIRST, "Gate", lambda addr: addr == _FIRST)


def _watch_reply(listener, monkeypatch):
    original = listener._process_message
    processed = asyncio.Event()

    async def _process(body):
        await original(body)

        if body[_FLAGS] == _TARGET:
            processed.set()

    monkeypatch.setattr(listener, "_process_message", _process)

    return processed


@asynccontextmanager
async def _held_renewal(bridge, monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()

    async def _renew(*args) -> None:
        started.set()
        await release.wait()

    monkeypatch.setattr(bridge._listener, "register", _renew)

    renewal = asyncio.create_task(_renew_locked(bridge))
    await started.wait()

    try:
        yield
    finally:
        release.set()
        await renewal


async def _renew_locked(bridge) -> None:
    async with bridge.ctpp_lock:
        await bridge._reregister_ctpp(bridge.shared_client)


def _door(address: str) -> dict:
    return {"name": "Gate", "apt-address": address, "output-index": 1}


def _targets(monitor) -> list[str]:
    return [body[_ADDRESS].decode() for body in monitor.control if body[_FLAGS] == _TARGET]


async def _entity(instance, address):
    entities = []
    await button.async_setup_entry(instance.hass, instance.entry, entities.extend)

    return next(e for e in entities if address in e.unique_id)


async def _press(opener: button.OpenButton) -> str:
    try:
        await opener.async_press()
    except HomeAssistantError as error:
        return error.translation_key

    return "submitted"


def _relay_frames(monitor, address: str) -> list[bytes]:
    return [body for body in monitor.control if address.encode() in body]


def _reset_after_request(monitor) -> None:
    if monitor.control[_PREVIOUS][_FLAGS] == _TARGET:
        raise ConnectionResetError


@asynccontextmanager
async def _loaded():
    hass = Mock(loop=asyncio.get_running_loop(), is_stopping=False, data={})
    hass.config_entries.async_forward_entry_setups = AsyncMock()
    hass.config_entries.async_unload_platforms = AsyncMock(return_value=True)

    entry = _entry()
    tasks = []
    entry.async_create_background_task.side_effect = lambda _, coro, name: _schedule(tasks, coro)

    await integration.async_setup_entry(hass, entry)

    try:
        await tasks[0]
        entry.state = ConfigEntryState.LOADED
        assert entry.runtime_data.shared_client.connected
        yield entry.runtime_data
    finally:
        await integration.async_unload_entry(hass, entry)


def _entry():
    return Mock(data={"host": HOST, "token": TOKEN}, options={}, unique_id=SERIAL, entry_id=HOST,
                state=ConfigEntryState.SETUP_IN_PROGRESS, pref_disable_polling=False)


def _schedule(tasks, coro):
    task = asyncio.create_task(coro)
    tasks.append(task)

    return task
