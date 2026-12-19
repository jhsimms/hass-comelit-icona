# Local ICONA integration

This fork targets one EX-7000HW monitor on a private network. Keep all
traffic local. Use a dedicated app user that the owner has paired. Treat
the token as a secret in logs, diagnostics and test fixtures.

## Development

Run `uv run pytest` and `uv run ruff check` from the repository root.
The tests use an in-memory monitor and synthetic credentials. Keep tests
offline. Never exercise an opener against hardware during development.

The Home Assistant tests use Core 2026.12 directly. They load the button
and sensor platforms with temporary registries. The October test plugin
depends on a logger API that this Core release removed.

## Code map

- `config_flow.py` validates the host and token. `comelit_client.py`
  reads configuration over a separate connection.
- `coordinator.py` manages the shared CTPP channel. Polling and registration
  must never actuate a relay.
- `opener.py` checks the relay identity and peer mapping.
  `icona/tap_door.py` builds the command.
- `button.py` reports submission or raises a translated error.
  `sensor.py` exposes the last outcome.
- `icona/vip_listener.py` identifies calls by prefix and action.
  `events.py` forwards them without starting video.

Keep the original deadline while waiting for the lock. Drop a queued press
if the connection changes. Never retry a partial write.

See [the protocol notes](docs/PROTOCOL.md) for wire captures and open
questions about device acknowledgments.
