"""Exercise Core directly while the test plugin trails the pinned HA release."""

import asyncio
from unittest.mock import Mock

import pytest
from conftest import HOST, MOVED, SERIAL, TOKEN
from homeassistant import config_entries, loader
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import (
    area_registry,
    device_registry,
    entity,
    entity_registry,
    frame,
    issue_registry,
    restore_state,
    translation,
)
from homeassistant.helpers.service_info.dhcp import DhcpServiceInfo

from custom_components.comelit_intercom import binary_sensor
from custom_components.comelit_intercom.const import DOMAIN

_MAC = "00:25:29:ab:cd:ef"
_RAW_MAC = "002529ABCDEF"
_DATA = {"host": HOST, "token": TOKEN}
_WAIT_LIMIT = 0.3
_RELAY_COUNT = 5
_LAST = -1
_GATE_ID = f"{SERIAL}_door_SB100001_1"


@pytest.fixture
async def hass(tmp_path, monitor):
    """Service routing depends on the registry state at setup time."""
    core = HomeAssistant(str(tmp_path))
    core.config.skip_pip = True
    core.config_entries = config_entries.ConfigEntries(core, {})
    await _registries(core)

    for dependency in ("ffmpeg", "stream"):
        core.config.components.add(dependency)

    try:
        yield core
    finally:
        for entry in core.config_entries.async_entries(DOMAIN):
            await core.config_entries.async_unload(entry.entry_id)

        await core.async_block_till_done()
        core.import_executor.shutdown()


async def test_options(hass, monitor) -> None:
    """Changing one monitor must leave the other listener attached."""
    first = await _create(hass)
    previous = first.runtime_data
    monitor.info["serial-code"] = "other"

    other = await _create(hass, MOVED)
    unchanged = other.runtime_data
    monitor.info["serial-code"] = SERIAL

    await _disable_rings(hass, first)

    assert first.runtime_data is not previous
    assert first.runtime_data.events_manager is None
    assert first.runtime_data.registered
    assert other.runtime_data is unchanged and unchanged.events_manager is not None
    assert previous.shared_client is None


async def test_translations(hass, monitor) -> None:
    """A valid strings file alone cannot guarantee that HA displays the names."""
    monitor.vip["user-parameters"]["entrance-address-book"] = [{"apt-address": "SB100001", "name": "Front"}]

    entry = await _create(hass)
    registry = entity_registry.async_get(hass)
    entities = entity_registry.async_entries_for_config_entry(registry, entry.entry_id)
    assert {item.domain for item in entities} == {"binary_sensor", "button", "event", "sensor"}
    assert all(item.translation_key and item.original_name for item in entities)

    translated = translation.async_get_cached_translations(hass, "en", "entity")
    assert translated[f"component.{DOMAIN}.entity.event.doorbell.state_attributes.event_type.state.missed_call"] == "Missed call"


async def test_ring_after_poll_failure(hass, monitor) -> None:
    """A healthy listener must keep publishing while the configuration poll is down."""
    monitor.vip["user-parameters"]["entrance-address-book"] = [{"apt-address": "SB100001", "name": "Front"}]

    entry = await _create(hass)
    bridge = entry.runtime_data
    bridge.last_update_success = False
    bridge.async_update_listeners()
    bridge.events_manager.handle_ring({"event_type": "ring", "caller": "B100001"})
    await hass.async_block_till_done()

    doorbell, = hass.states.async_all("event")
    assert doorbell.state != "unavailable"
    assert doorbell.attributes["event_type"] == "ring"


async def test_unload(hass, monkeypatch) -> None:
    """A delayed ring reset must not write state after the platform unloads."""
    entry = await _create(hass)
    bridge = entry.runtime_data
    tasks = (bridge._listener._task, bridge.shared_client._receive_task, bridge._keepalive_task)

    timer = Mock()
    monkeypatch.setattr(binary_sensor, "async_call_later", timer)
    bridge.events_manager.handle_ring({"event_type": "ring", "caller": "SB000001"})
    await hass.async_block_till_done()
    timer.assert_called_once()

    assert await hass.config_entries.async_unload(entry.entry_id)
    assert all(task.done() for task in tasks)
    timer.return_value.assert_called_once()


async def test_active_poll(hass, monitor, monkeypatch) -> None:
    """The polling socket can outlive an otherwise clean shared disconnect."""
    entry = await _create(hass)
    coordinator = entry.runtime_data
    started = asyncio.Event()
    monkeypatch.setattr(monitor, "_responses", lambda body: started.set() or ())

    refresh = asyncio.create_task(coordinator.async_refresh())

    try:
        await asyncio.wait_for(started.wait(), _WAIT_LIMIT)

        reader = coordinator.client._receive_task
        await asyncio.wait_for(hass.config_entries.async_unload(entry.entry_id), _WAIT_LIMIT)
        assert reader.done()
        assert not coordinator.client.connected
    finally:
        refresh.cancel()
        await asyncio.gather(refresh, return_exceptions=True)


async def test_identity_move(hass) -> None:
    """A new DHCP lease must preserve the automation target."""
    entry = await _create(hass)
    registry = entity_registry.async_get(hass)
    gate = registry.async_get_entity_id("button", DOMAIN, _GATE_ID)

    result = await _move(hass, entry)
    assert result["reason"] == "reconfigure_successful"
    assert entry.unique_id == SERIAL
    assert entry.data["host"] == MOVED
    assert entry.runtime_data.host == MOVED
    assert gate and registry.async_get_entity_id("button", DOMAIN, _GATE_ID) == gate


async def test_identity_mismatch(hass, monitor) -> None:
    """An address reassignment must never redirect a gate automation."""
    entry = await _create(hass)
    monitor.info["serial-code"] = "replacement"

    result = await _move(hass, entry)
    assert result["reason"] == "unique_id_mismatch"
    assert entry.data == _DATA


async def test_identity_mac(hass, monitor) -> None:
    """Some monitors can supply a MAC instead of a serial number."""
    monitor.info = {"mac-address": "00:25:29:AB:CD:EF"}

    entry = await _create(hass)
    assert entry.unique_id == "00:25:29:ab:cd:ef"


@pytest.mark.parametrize("source", ["dhcp", "user", "server"])
@pytest.mark.parametrize("serial", [None, SERIAL])
async def test_mac_fallback(hass, monitor, source, serial) -> None:
    """A new lease must find the original entry even when a serial took priority."""
    monitor.info = {"serial-code": serial}

    if source == "server":
        monitor.info["mac"] = _RAW_MAC

    entry = await _configure_mac(hass, source)
    assert entry.unique_id == (serial or _MAC)
    assert entry.data == {**_DATA, "mac": _MAC}
    assert entry.runtime_data.registered

    result = await _discover(hass, MOVED)
    assert result.get("reason") == "already_configured"
    await hass.async_block_till_done()
    await entry.runtime_data._start_task
    assert entry.runtime_data.host == MOVED and entry.runtime_data.registered
    assert entry.data["mac"] == _MAC


async def test_mac_fallback_invalid(hass, monitor) -> None:
    """Malformed input must never become the identity for a new monitor."""
    flow = hass.config_entries.flow
    form = await flow.async_init(DOMAIN, context={"source": "user"})
    result = await flow.async_configure(form["flow_id"], {**_DATA, "mac": "invalid"})
    assert result.get("errors") == {"base": "invalid_mac"}


async def test_identity_missing(hass, monitor) -> None:
    """A host or model alone could identify a replacement monitor."""
    monitor.info = {"model": "MSVF"}

    flow = hass.config_entries.flow
    form = await flow.async_init(DOMAIN, context={"source": "user"})
    result = await flow.async_configure(form["flow_id"], _DATA)
    assert result.get("errors") == {"base": "missing_identity"}


async def test_identity_duplicate(hass) -> None:
    """A second address for the same hardware must not register more buttons."""
    await _create(hass)

    flow = hass.config_entries.flow
    form = await flow.async_init(DOMAIN, context={"source": "user"})
    result = await flow.async_configure(form["flow_id"], {**_DATA, "host": MOVED})
    assert result.get("reason") == "already_configured"


async def test_entry(hass) -> None:
    """The first state matters because polling can take several minutes."""
    entry = await _create(hass)
    assert entry.data == _DATA
    assert entry.state is config_entries.ConfigEntryState.LOADED

    gate = entity_registry.async_get(hass).async_get_entity_id("button", DOMAIN, _GATE_ID)
    assert gate
    assert hass.states.get(gate).state != "unavailable"
    await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)


async def test_service(hass) -> None:
    """HA can silently skip unavailable buttons after a polling error."""
    entry = await _create(hass)
    registry = entity_registry.async_get(hass)
    gate = registry.async_get_entity_id("button", DOMAIN, _GATE_ID)
    diagnostic = registry.async_get_entity_id("sensor", DOMAIN, f"{SERIAL}_gate_outcome")
    entry.runtime_data.last_update_success = False
    entry.runtime_data.async_update_listeners()

    await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)
    assert hass.states.get(diagnostic).state == "submitted"

    with pytest.raises(HomeAssistantError, match="duplicate press was ignored"):
        await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)

    assert hass.states.get(diagnostic).attributes["reason"] == "duplicate_suppressed"


async def test_partial_message(hass, monitor) -> None:
    """An interrupted press needs a warning with the actual frame counts."""
    await _create(hass)

    gate = entity_registry.async_get(hass).async_get_entity_id("button", DOMAIN, _GATE_ID)

    def _fail_relay():
        if b"SB100001" in monitor.control[_LAST]:
            raise ConnectionResetError

    monitor.writer.drain.side_effect = _fail_relay

    with pytest.raises(HomeAssistantError, match="1 of 5 relay frames"):
        await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)


async def test_last_drain(hass, monitor) -> None:
    """The last enqueue can succeed while the transport still loses the pulse."""
    entry = await _create(hass)
    gate = entity_registry.async_get(hass).async_get_entity_id("button", DOMAIN, _GATE_ID)

    def _fail_last():
        if sum(b"SB100001" in frame for frame in monitor.control) == _RELAY_COUNT:
            raise ConnectionResetError

    monitor.writer.drain.side_effect = _fail_last

    with pytest.raises(HomeAssistantError, match="final transfer failed") as error:
        await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)

    assert "5 of 5" not in str(error.value)
    assert entry.runtime_data.last_outcome.status == "partial"


async def test_service_disconnected(hass) -> None:
    """A connection outage should reach the automation as a translated error."""
    entry = await _create(hass)
    await entry.runtime_data.async_shutdown()

    gate = entity_registry.async_get(hass).async_get_entity_id("button", DOMAIN, _GATE_ID)

    with pytest.raises(HomeAssistantError, match="monitor is disconnected"):
        await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)


async def test_unmapped_service(hass, monitor) -> None:
    """The entry stays available so the user can see why a relay was refused."""
    monitor.vip["user-parameters"]["opendoor-actions"] = []

    entry = await _create(hass)
    gate = entity_registry.async_get(hass).async_get_entity_id("button", DOMAIN, _GATE_ID)

    with pytest.raises(HomeAssistantError, match="supported peer door mapping"):
        await hass.services.async_call("button", "press", {"entity_id": gate}, blocking=True)

    assert entry.runtime_data.last_outcome.status == "rejected"


async def test_dhcp(hass, monitor) -> None:
    """Discovery can suggest a host before the owner supplies a token."""
    discovery = DhcpServiceInfo(ip=HOST, hostname="monitor", macaddress="002529000000")
    form = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "dhcp"}, data=discovery)
    assert form["step_id"] == "user"
    assert form["data_schema"]({"token": TOKEN}) == _DATA
    assert monitor.connections == 0


@pytest.mark.parametrize("source", ["reauth", "reconfigure"])
async def test_replace_credentials(hass, source) -> None:
    """A replacement token must survive reload without retaining extra fields."""
    entry = await _create(hass)
    hass.config_entries.async_update_entry(entry, data={**_DATA, "token": "0" * len(TOKEN), "extra": HOST})

    flow = hass.config_entries.flow
    context = {"source": source, "entry_id": entry.entry_id, "unique_id": entry.unique_id}
    form = await flow.async_init(DOMAIN, context=context, data=entry.data if source == "reauth" else None)

    fields = {"token": TOKEN} if source == "reauth" else _DATA
    result = await flow.async_configure(form["flow_id"], fields)
    await hass.async_block_till_done()

    assert result["reason"] == f"{source}_successful"
    assert entry.data == _DATA
    assert entry.state is config_entries.ConfigEntryState.LOADED


async def _configure_mac(hass, source):
    flow = hass.config_entries.flow

    if source == "dhcp":
        form = await _discover(hass, HOST)
    else:
        form = await flow.async_init(DOMAIN, context={"source": "user"})

    fields = {**_DATA, "mac": _RAW_MAC} if source == "user" else _DATA
    result = await flow.async_configure(form["flow_id"], fields)
    assert "result" in result, result.get("errors")
    await hass.async_block_till_done()

    entry = result["result"]
    await entry.runtime_data._start_task

    return entry


async def _discover(hass, host):
    discovery = DhcpServiceInfo(ip=host, hostname="monitor", macaddress=_RAW_MAC)
    return await hass.config_entries.flow.async_init(DOMAIN, context={"source": "dhcp"}, data=discovery)


async def _disable_rings(hass, entry):
    options = hass.config_entries.options
    form = await options.async_init(entry.entry_id)
    await options.async_configure(form["flow_id"], {"enable_notifications": False, "verbose_logging": True})
    await hass.async_block_till_done()
    await entry.runtime_data._start_task


async def _move(hass, entry):
    flow = hass.config_entries.flow
    context = {"source": "reconfigure", "entry_id": entry.entry_id}
    form = await flow.async_init(DOMAIN, context=context)
    result = await flow.async_configure(form["flow_id"], {**_DATA, "host": MOVED})
    await hass.async_block_till_done()

    return result


async def _registries(hass):
    loader.async_setup(hass)
    entity.async_setup(hass)
    frame.async_setup(hass)
    translation.async_setup(hass)
    device_registry.async_setup(hass)

    await asyncio.gather(
        hass.config_entries.async_initialize(),
        *(registry.async_load(hass, load_empty=True)
          for registry in (area_registry, device_registry, entity_registry, issue_registry, restore_state)),
    )


async def _create(hass, host=HOST):
    flow = hass.config_entries.flow
    form = await flow.async_init(DOMAIN, context={"source": "user"})
    result = await flow.async_configure(form["flow_id"], {**_DATA, "host": host})
    await hass.async_block_till_done()

    entry = result["result"]
    await entry.runtime_data._start_task

    return entry
