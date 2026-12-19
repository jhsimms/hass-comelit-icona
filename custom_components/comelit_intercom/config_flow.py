"""Configure the local monitor with an existing application token."""

from __future__ import annotations

import asyncio
import re
from typing import Any, Literal

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.core import callback
from homeassistant.helpers.selector import (
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)
from homeassistant.helpers.service_info.dhcp import DhcpServiceInfo

from .const import (
    CONF_ENABLE_AUDIO,
    CONF_ENABLE_NOTIFICATIONS,
    CONF_HOST,
    CONF_TOKEN,
    CONF_VERBOSE_LOGGING,
    DOMAIN,
)
from .icona.client import IconaBridgeClient
from .icona.exceptions import ComelitError

type _Step = Literal["user", "reauth_confirm", "reconfigure"]
type _Error = Literal["invalid_auth", "cannot_connect"]
_TOKEN = re.compile(r"[0-9a-fA-F]{32}")
_NULL_TOKEN = "0" * 32
_VALIDATION_SECONDS = 30
_GRANTED = 200

_OPTIONS = {
    CONF_ENABLE_NOTIFICATIONS: True,
    CONF_ENABLE_AUDIO: True,
    CONF_VERBOSE_LOGGING: False,
}


class ConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Validate credentials before creating or replacing a monitor entry."""

    _discovered_host: str | None = None

    @staticmethod
    @callback
    def async_get_options_flow(
        config_entry: config_entries.ConfigEntry,
    ) -> OptionsFlowHandler:
        """Provide options for local events and media."""
        return OptionsFlowHandler()

    async def async_step_dhcp(
        self, discovery_info: DhcpServiceInfo
    ) -> config_entries.ConfigFlowResult:
        """Offer a discovered host without sending credentials."""
        self._discovered_host = discovery_info.ip
        await self.async_set_unique_id(self._discovered_host)
        self._abort_if_unique_id_configured()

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
            return self.async_show_form(step_id=step, data_schema=_schema(step, host))

        if step != "reauth_confirm":
            host = fields.get(CONF_HOST, "").strip()

        token = fields.get(CONF_TOKEN, "")

        if error := await _validate(host, token):
            return self.async_show_form(step_id=step, data_schema=_schema(step, host), errors={"base": error})

        return await self._save(entry, {CONF_HOST: host, CONF_TOKEN: token}, step)

    async def _save(
        self, entry: config_entries.ConfigEntry | None, data: dict[str, str], step: _Step,
    ) -> config_entries.ConfigFlowResult:
        if entry is not None:
            reason = "reauth_successful" if step == "reauth_confirm" else "reconfigure_successful"
            return self.async_update_reload_and_abort(entry, data=data, reason=reason)

        host = data[CONF_HOST]
        await self.async_set_unique_id(host)
        self._abort_if_unique_id_configured()

        return self.async_create_entry(title=f"Comelit Intercom ({host})", data=data)


class OptionsFlowHandler(config_entries.OptionsFlow):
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


def _schema(step: _Step, host: str | None) -> vol.Schema:
    fields = {}

    if step != "reauth_confirm":
        fields[
            vol.Required(CONF_HOST, default=host) if host else vol.Required(CONF_HOST)
        ] = str

    fields[vol.Required(CONF_TOKEN)] = TextSelector(
        TextSelectorConfig(type=TextSelectorType.PASSWORD)
    )

    return vol.Schema(fields)


async def _validate(host: str | None, token: str) -> _Error | None:
    if (
        not isinstance(token, str)
        or not _TOKEN.fullmatch(token)
        or token == _NULL_TOKEN
    ):
        return "invalid_auth"

    if not host:
        return "cannot_connect"

    try:
        async with asyncio.timeout(_VALIDATION_SECONDS):
            return await _check_monitor(IconaBridgeClient(host), token)
    except (ComelitError, OSError, EOFError, ValueError, RuntimeError):
        return "cannot_connect"


async def _check_monitor(client: IconaBridgeClient, token: str) -> _Error | None:
    try:
        await client.connect()

        if await client.authenticate(token) != _GRANTED:
            return "invalid_auth"

        config = await client.get_config()

        if not config or not isinstance(config.get("vip"), dict):
            return "cannot_connect"

        return None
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
