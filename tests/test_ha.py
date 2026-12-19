"""Exercise Core directly while the test plugin trails the pinned HA release."""

import asyncio

import pytest
from conftest import HOST, MOVED, SERIAL, TOKEN
from homeassistant import config_entries, loader
from homeassistant.const import Platform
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

from custom_components import comelit_intercom
from custom_components.comelit_intercom.const import DOMAIN

_DATA = {"host": HOST, "token": TOKEN}
_LAST = -1
_GATE_ID = f"{SERIAL}_door_SB100001_1"


@pytest.fixture
async def hass(tmp_path, monitor, monkeypatch):
    """Service routing depends on the registry state at setup time."""
    core = HomeAssistant(str(tmp_path))
    core.config.skip_pip = True
    core.config_entries = config_entries.ConfigEntries(core, {})
    await _registries(core)

    for dependency in ("ffmpeg", "stream"):
        core.config.components.add(dependency)

    monkeypatch.setattr(comelit_intercom, "PLATFORMS", [Platform.BUTTON, Platform.SENSOR])

    try:
        yield core
    finally:
        for entry in core.config_entries.async_entries(DOMAIN):
            await core.config_entries.async_unload(entry.entry_id)

        await core.async_block_till_done()
        core.import_executor.shutdown()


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


async def test_service_disconnected(hass) -> None:
    """A connection outage should reach the automation as a translated error."""
    entry = await _create(hass)
    await entry.runtime_data.async_stop_shared()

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


async def _create(hass):
    flow = hass.config_entries.flow
    form = await flow.async_init(DOMAIN, context={"source": "user"})
    result = await flow.async_configure(form["flow_id"], _DATA)
    await hass.async_block_till_done()

    return result["result"]
