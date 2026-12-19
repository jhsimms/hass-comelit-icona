"""Configure the local monitor with an existing application token."""

from __future__ import annotations

import asyncio
import re
from enum import StrEnum
from typing import Any, Literal

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.const import CONF_MAC
from homeassistant.core import callback
from homeassistant.helpers.selector import (
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)
from homeassistant.helpers.service_info.dhcp import DhcpServiceInfo

from .const import (
    CONF_ENABLE_NOTIFICATIONS,
    CONF_HOST,
    CONF_TOKEN,
    CONF_VERBOSE_LOGGING,
    DOMAIN,
)
from .icona.address_book import registration_config
from .icona.client import IconaBridgeClient
from .icona.exceptions import ComelitError
from .icona.identity import MonitorId, mac_id, monitor_id, monitor_mac

type _Step = Literal["user", "reauth_confirm", "reconfigure"]


class _Error(StrEnum):
    AUTH = "invalid_auth"
    CONNECT = "cannot_connect"
    IDENTITY = "missing_identity"
    MAC = "invalid_mac"
    ADDRESS = "invalid_address"


_TOKEN = re.compile(r"[0-9a-fA-F]{32}")
_NULL_TOKEN = "0" * 32
_VALIDATION_SECONDS = 30
_GRANTED = 200

_OPTIONS = {
    CONF_ENABLE_NOTIFICATIONS: True,
    CONF_VERBOSE_LOGGING: False,
}


class ConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Validate credentials before creating or replacing a monitor entry."""

    @staticmethod
    @callback
    def async_get_options_flow(
        config_entry: config_entries.ConfigEntry,
    ) -> OptionsFlowHandler:
        """Keep local notification and logging preferences per monitor."""
        return OptionsFlowHandler()

    _discovered_mac: MonitorId | None = None
    _discovered_host: str | None = None

    async def async_step_dhcp(
        self, discovery_info: DhcpServiceInfo
    ) -> config_entries.ConfigFlowResult:
        """Offer a discovered host without sending credentials."""
        self._discovered_host = discovery_info.ip

        self._discovered_mac = mac_id(discovery_info.macaddress)

        if self._discovered_mac:
            await self.async_set_unique_id(self._known_id(self._discovered_mac))
            self._abort_if_unique_id_configured(updates={CONF_HOST: discovery_info.ip})

        return await self.async_step_user()

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Ask for a host and an existing token."""
        return await self._configure("user", user_input)

    async def async_step_reauth(
        self, entry_data: dict[str, Any]
    ) -> config_entries.ConfigFlowResult:
        """Begin reauthentication without displaying the old token."""
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Replace the current token."""
        return await self._configure(
            "reauth_confirm", user_input, self._get_reauth_entry()
        )

    async def async_step_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Replace the host and token together."""
        return await self._configure(
            "reconfigure", user_input, self._get_reconfigure_entry()
        )

    async def _configure(
        self, step: _Step, fields: dict[str, Any] | None,
        entry: config_entries.ConfigEntry | None = None,
    ) -> config_entries.ConfigFlowResult:
        host = entry.data[CONF_HOST] if entry else self._discovered_host

        if fields is None:
            return self._form(step, host)

        if step != "reauth_confirm":
            host = fields.get(CONF_HOST, "").strip()

        raw_mac = entry.data.get(CONF_MAC) if entry else self._discovered_mac or fields.get(CONF_MAC)

        if raw_mac and not mac_id(raw_mac):
            return self._form(step, host, _Error.MAC)

        return await self._submit(step, entry, host, fields.get(CONF_TOKEN, ""), mac_id(raw_mac))

    async def _submit(
        self, step: _Step, entry: config_entries.ConfigEntry | None, host: str | None,
        token: str, fallback: MonitorId | None,
    ) -> config_entries.ConfigFlowResult:
        result = await _validate(host, token)

        if isinstance(result, _Error):
            return self._form(step, host, result)

        if not host or not (identity := monitor_id(result, fallback)):
            return self._form(step, host, _Error.IDENTITY)

        await self.async_set_unique_id(identity)

        data = {CONF_HOST: host, CONF_TOKEN: token}

        if mac := monitor_mac(result) or fallback:
            data[CONF_MAC] = mac

        return self._save(entry, data)

    def _known_id(self, mac: MonitorId) -> str:
        return next((item.unique_id for item in self._async_current_entries()
                     if item.unique_id and item.data.get(CONF_MAC) == mac), mac)

    def _form(self, step: _Step, host: str | None, error: _Error | None = None) -> config_entries.ConfigFlowResult:
        return self.async_show_form(
            step_id=step, data_schema=_schema(step, host, self._discovered_mac is None),
            errors={"base": error.value} if error else {},
        )

    def _save(self, entry: config_entries.ConfigEntry | None, data: dict[str, str]) -> config_entries.ConfigFlowResult:
        title = f"Comelit Intercom ({data[CONF_HOST]})"

        if entry is not None:
            self._abort_if_unique_id_mismatch()
            return self.async_update_reload_and_abort(entry, data=data, title=title)

        self._abort_if_unique_id_configured()

        return self.async_create_entry(title=title, data=data)


class OptionsFlowHandler(config_entries.OptionsFlowWithReload):
    """Keep runtime switches separate from the stored credentials."""

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Show and store only the supported switches."""
        if user_input is not None:
            return self.async_create_entry(title="", data=_options(user_input))
        return self.async_show_form(
            step_id="init", data_schema=_option_schema(self.config_entry)
        )


def _schema(step: _Step, host: str | None, ask_mac: bool) -> vol.Schema:
    fields = {}

    if step != "reauth_confirm":
        fields[
            vol.Required(CONF_HOST, default=host) if host else vol.Required(CONF_HOST)
        ] = str

    fields[vol.Required(CONF_TOKEN)] = TextSelector(
        TextSelectorConfig(type=TextSelectorType.PASSWORD)
    )

    if step == "user" and ask_mac:
        fields[vol.Optional(CONF_MAC)] = str

    return vol.Schema(fields)


async def _validate(host: str | None, token: str) -> _Error | dict:
    if (
        not isinstance(token, str)
        or not _TOKEN.fullmatch(token)
        or token == _NULL_TOKEN
    ):
        return _Error.AUTH

    if not host:
        return _Error.CONNECT

    try:
        async with asyncio.timeout(_VALIDATION_SECONDS):
            return await _check_monitor(IconaBridgeClient(host), token)
    except (ComelitError, OSError, EOFError, ValueError, RuntimeError):
        return _Error.CONNECT


async def _check_monitor(client: IconaBridgeClient, token: str) -> _Error | dict:
    try:
        await client.connect()

        if await client.authenticate(token) != _GRANTED:
            return _Error.AUTH

        if registration_config(await client.get_config()) is None:
            return _Error.ADDRESS

        return await client.get_server_info()
    finally:
        await client.disconnect()


def _options(fields: dict[str, Any]) -> dict[str, bool]:
    return {key: fields[key] for key in _OPTIONS if key in fields}


def _option_schema(entry: config_entries.ConfigEntry) -> vol.Schema:
    return vol.Schema(
        {
            vol.Optional(key, default=entry.options.get(key, default)): bool
            for key, default in _OPTIONS.items()
        }
    )
