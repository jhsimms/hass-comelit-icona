# Comelit ICONA Intercom for Home Assistant

This local fork targets the EX-7000HW SimpleBus2 monitor. The expected
model code is `MSVF`. Compatibility still needs a hardware check.

## Setup

1. Copy `custom_components/comelit_intercom` into `custom_components` in your
   configuration directory. Restart Home Assistant.
2. Add **Comelit ICONA Intercom** under **Settings → Devices & services**.
3. Enter the host and a 32-digit hex token for a dedicated
   app user you have already paired.

The monitor receives the token in plaintext over TCP port 64100. Reserve its
address and isolate the connection from untrusted clients. Home Assistant stores
the token in its configuration. Protect your backups.

## Doorbell events

The local CTPP listener sends `comelit_intercom_doorbell` events. If the local
connection drops, calls may be missed. Ring reliability and the inherited
camera and audio features still need separate testing.

## Credits

- [nicolas-fricke/ha-component-comelit-intercom](https://github.com/nicolas-fricke/ha-component-comelit-intercom) — the original integration this is built upon.
- [antoiba86/hass-comelit-intercom-local](https://github.com/antoiba86/hass-comelit-intercom-local) — local video stack reference.
- [madchicken/comelit-client](https://github.com/madchicken/comelit-client) — ICONA Bridge protocol reference.

## License

See [LICENSE](LICENSE).

## Development

With Python 3.14 and uv installed, run the offline monitor tests and lint checks
from the repository root.

```sh
uv run pytest
uv run ruff check
```

The tests use an in-memory transport. They run without a device or credentials.
