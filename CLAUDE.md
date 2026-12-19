# Local ICONA integration

This fork targets one EX-7000HW monitor on a private network. Keep all
traffic local. Use a dedicated app user that the owner has paired. Treat
the token as a secret in logs, diagnostics and test fixtures.

## Development

Run `uv run pytest` and `uv run ruff check` from the repository root.
The tests use an in-memory monitor and synthetic credentials. Keep tests
offline. Never exercise an opener against hardware during development.

The Home Assistant tests use Core 2026.12 directly. They load the button,
sensor, binary sensor and event platforms with temporary registries.
The October test plugin depends on a logger API that this Core release removed.

## Code map

- `config_flow.py` checks the token and binds the entry to the serial
  number or MAC address from `server-info`.
- `icona/client.py` handles framing and channel IDs on both sockets.
  Polls use their own connection.
- `coordinator.py` manages the shared CTPP channel. Polling and registration
  must never actuate a relay.
- `icona/address_book.py` checks the relay identity and peer mapping.
  `icona/tap_door.py` builds the command.
- `button.py` reports submission or raises a translated error.
  `sensor.py` exposes the last outcome.
- `icona/vip_listener.py` reads CTPP during renewal and checks origin tags.
- `events.py` forwards calls without starting video.

Keep the original deadline while waiting for the lock. Drop a queued press
if the connection changes. Never retry a partial write.

See [the protocol notes](docs/PROTOCOL.md) for wire captures and open
questions about device acknowledgments.
