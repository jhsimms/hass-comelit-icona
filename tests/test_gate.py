"""End-to-end relay safety on a simulated shared connection."""

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from conftest import HOST, TOKEN
from homeassistant.config_entries import ConfigEntryState
from homeassistant.exceptions import (
    ConfigEntryAuthFailed,
    ConfigEntryNotReady,
    HomeAssistantError,
)

from custom_components import comelit_intercom as integration
from custom_components.comelit_intercom import button, comelit_client, coordinator

_TRANSLATIONS = Path(integration.__file__).parent / "translations" / "en.json"
_FIRST = "SB100001"
_SECOND = "SB100002"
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
    assert await _press(original) == "rejected"
    assert not _targets(monitor)
    assert not original.available


async def test_reset(bridge, monitor) -> None:
    """A reset after the relay request leaves the physical outcome unknown."""
    connections = monitor.connections
    monitor.writer.drain.side_effect = lambda: _reset_after_request(monitor)

    assert await _press(await _entity(bridge, _FIRST)) == "indeterminate"
    assert [body[_OP] for body in _relay_frames(monitor, _FIRST)] == _INTERRUPTED_OPS
    assert _targets(monitor) == [_FIRST]
    assert monitor.connections == connections


async def test_silent_monitor(bridge, monitor) -> None:
    """A successful drain cannot confirm relay movement."""
    opener = await _entity(bridge, _FIRST)

    assert await _press(opener) == "indeterminate"

    assert _targets(monitor) == [_FIRST]


async def test_duplicate_press(bridge, monitor) -> None:
    """Double taps can overlap before the first command finishes."""
    opener = await _entity(bridge, _FIRST)
    results = await asyncio.gather(_press(opener), _press(opener))
    assert sorted(results) == ["indeterminate", "not_sent"]
    assert _targets(monitor) == [_FIRST]


async def test_disconnect_while_queued(bridge, monitor) -> None:
    """A command waiting for ownership predates the replacement registration."""
    opener = await _entity(bridge, _FIRST)

    async with bridge.ctpp_lock:
        task = asyncio.create_task(_press(opener))
        await asyncio.sleep(0)
        assert not task.done()
        await bridge.shared_client.disconnect()

        reconnect = asyncio.create_task(bridge._reconnect_shared())
        await asyncio.sleep(0)

    await asyncio.gather(task, reconnect)
    assert task.result() == "not_sent"
    assert bridge.shared_client.connected
    assert not _targets(monitor)


async def test_lock_deadline(bridge, monitor, monkeypatch) -> None:
    """A busy registration must consume the command budget."""
    monkeypatch.setattr(coordinator, "_COMMAND_SECONDS", _DEADLINE)

    opener = await _entity(bridge, _FIRST)

    async with bridge.ctpp_lock:
        assert await asyncio.wait_for(_press(opener), _WAIT_LIMIT) == "not_sent"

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
        assert await _press(await _entity(instance, _FIRST)) == "rejected"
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
    monitor.writer.drain.side_effect = asyncio.Event().wait

    opener = await _entity(bridge, "SBIO0255")
    assert await asyncio.wait_for(_press(opener), _WAIT_LIMIT) == "indeterminate"
    assert len(_relay_frames(monitor, "SBIO0255")) == 1


async def test_actuator_names(monitor) -> None:
    """An actuator can share its display name with another relay."""
    second = "SBIO0254"
    monitor.vip["user-parameters"]["actuator-address-book"].append(_door(second))

    async with _loaded() as instance:
        await _press(await _entity(instance, second))
        assert [body[_OP] for body in _relay_frames(monitor, second)] == _REGISTRATION_OPS
        assert not _relay_frames(monitor, "SBIO0255")


async def test_video_active(bridge, monitor) -> None:
    """The listener must stay paused while video owns CTPP."""
    bridge.stream._session = Mock(active=True, stop=AsyncMock())
    await bridge.events_manager.async_pause_local()
    assert await _press(await _entity(bridge, _FIRST)) == "not_sent"
    assert not _targets(monitor)
    assert bridge.events_manager._local is None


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
    monkeypatch.setattr(comelit_client, "_CLOSE_SECONDS", _DEADLINE)

    client = comelit_client.IconaBridgeClient(HOST)
    await client.connect()
    monitor.writer.wait_closed.side_effect = asyncio.Event().wait
    await asyncio.wait_for(client.shutdown(), _WAIT_LIMIT)
    monitor.writer.transport.abort.assert_called_once()


def _door(address: str) -> dict:
    return {"name": "Gate", "apt-address": address, "output-index": 1}


def _targets(monitor) -> list[str]:
    return [body[_ADDRESS].decode() for body in monitor.control if body[_FLAGS] == _TARGET]


async def _entity(instance, address):
    entities = []
    await button.async_setup_entry(instance.hass, instance.entry, entities.extend)

    return next(e for e in entities if address in e.unique_id)


async def _press(opener: button.OpenButton) -> str:
    with pytest.raises(HomeAssistantError) as error:
        await opener.async_press()

    return error.value.translation_key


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
        assert entry.runtime_data.shared_client.connected
        yield entry.runtime_data
    finally:
        await integration.async_unload_entry(hass, entry)


def _entry():
    return Mock(data={"host": HOST, "token": TOKEN}, options={}, unique_id=HOST, entry_id=HOST,
                state=ConfigEntryState.SETUP_IN_PROGRESS, pref_disable_polling=False)


def _schedule(tasks, coro):
    task = asyncio.create_task(coro)
    tasks.append(task)

    return task
