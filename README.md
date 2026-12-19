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

Setup requires an apartment address, a subaddress and a hardware ID.
The integration uses the monitor’s serial number when available and falls
back to its MAC address. If the monitor omits its MAC, use DHCP discovery
or enter the MAC during setup. A matching DHCP lease updates the host
and reloads the entry. Use a trusted network because the client relies on
the lease when the monitor supplies neither identifier.

To move the entry by hand, choose **Reconfigure** and
enter the new host and the token. Home Assistant keeps the same entities
and rejects a different monitor. Check the host first. The monitor receives
the token before it reports its ID.

## Gate buttons

Use **Open Gate** to request a pulse. Each button identifies an output by
kind, address and index. Labels can repeat. Check the mapping on the monitor
before using a button in an automation. A pulse requires a door with an
unambiguous `peer` action. Other doors and actuators report an error.

A normal return from `button.press` means Home Assistant submitted all five
relay frames. **The gate position remains unknown.** A partial write raises an
error even if the gate moved. Check the gate before another press. Avoid
automatic retries.

The integration attempts one sequence per press. A request expires after
two seconds, including time waiting for registration renewal. A press can
wait for a short renewal to finish. A longer renewal
can block a press. The integration suppresses repeat presses of the same
output for three seconds.

Find **Last gate command** under Diagnostics. The sensor shows the most
recent result since setup. Its states are `submitted`, `partial`, `not_sent` and `rejected`.
The integration reserves `acknowledged` for a verified reply. Attributes
include `reason`, a UTC `timestamp`, `frames_written` and `frames_total`.
The count excludes registration. Each relay write counts even if the
following drain fails.
A duplicate raises a service error with reason `duplicate_suppressed`.

## Doorbell events

The local listener sends `comelit_intercom_doorbell` events. A ring leaves
the channel free for a gate press from a notification. It never starts a
video preview. Home Assistant leaves the camera platform unloaded.
Trigger automations on `event_type` equal to `ring`. An unanswered call
can also produce `missed_call`. A missed call leaves the count, time and
ringing indicator unchanged. The listener suppresses repeat events from the same
caller for eight seconds, even across a reconnect.

**Connectivity** tracks the local call registration. The integration renews
it every two minutes and reconnects if confirmation fails. Calls can go
missing during an outage. The separate five-minute configuration poll
can still succeed during that time.

Under **Configure**, each monitor has its own switches for local doorbell
events and debug logging of registration changes. Saving reloads that
entry. Turning off events keeps the registration active for gate presses.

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

### Probe the monitor without opening a gate

Run this on a trusted local network during a hardware session. Stop the
Home Assistant entry first if it uses the same paired app user. Two
registrations for one identity can interfere with ring delivery.

From the repository root in zsh, replace `H` with the monitor host.
The prompt hides the token. The subshell discards it on exit.

```zsh
(
  read -rs 'COMELIT_TOKEN?Application token: ' || exit 1
  echo
  export COMELIT_TOKEN
  uv run python tools/probe.py --host H --minutes 15 --poll
)
```

The probe reads the token from `COMELIT_TOKEN`. It prints server information
and predicts the result for each door and actuator. A `submit` prediction
means the mapping passes validation. The probe never sends a gate command.

With `--poll`, the probe opens a second connection every five minutes
to authenticate, check identity and read configuration. Each poll reports
its result and the status of the held registration. Look for a disconnect,
a missed ring or a failed renewal around those logins. Omit `--poll` to
compare with one connection.

The default session lasts ten minutes. Use `--minutes 0` for one handshake
or press Ctrl-C to close the channels. The probe registers and
acknowledges renewals. It observes incoming calls without answering them.
If registration fails, it reports the missing condition and keeps listening
for late replies while the socket stays open.

The identity summary lists the server keys and which one supplies a usable
identity. The probe masks the serial. Look for `ring PP` (entrance) and
`ring FF` (floor) while someone rings. Compare the caller as received
on the wire with the address book. A panel may omit the leading `S`.
Check the renewal results every two minutes and the per-channel totals
at exit. The trace includes CSPB traffic before the client discards it.
The probe masks credentials in server information. Review the report
before sharing it because it includes device IDs and local addresses.
