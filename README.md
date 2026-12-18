# starcitizen-mcp

A standalone **Model Context Protocol (MCP)** server in Rust that exposes live **Star Citizen** telemetry and triggerable in-game actions to any MCP-compatible AI client (Pi, Claude Desktop, MCP Inspector, etc.).

Built with:
- **[tonic](https://github.com/hyperium/tonic)** + **prost** for native HTTP/2 gRPC communication with Star Citizen's local telemetry service (`127.0.0.1:2942`).
- **[rmcp](https://github.com/modelcontextprotocol/rust-sdk)** (official Rust MCP SDK) for the MCP server over stdio.

This crate is the standalone Rust counterpart to the telemetry integration in the [Yoyo](https://github.com/jasonfuchs/yoyo) voice assistant. Both can be used independently.

---

## Enabling Star Citizen telemetry

Add to `user.cfg` in your Star Citizen channel folder (e.g. `~/Documents/Star Citizen/LIVE/user.cfg` or `PTU/user.cfg`):

```ini
server.game.telemetry.enabled=1
server.game.telemetry.trigger.actions.enabled=1
server.game.telemetry.debug.displayinfo=1
```

Check that the port is listening on the host:

```bash
ss -ltnp | grep 2942
```

> If Star Citizen runs under UMU/Proton and the gRPC port is not forwarded to the host, forward it locally (never expose the unauthenticated endpoint to the LAN):
> ```bash
> socat TCP-LISTEN:2942,bind=127.0.0.1,reuseaddr,fork TCP:<proton-ip>:2942
> ```

---

## Build & test

Requires Rust 1.85+ (edition 2024). `protoc` is required to compile the bundled proto3 schema in `proto/`.

```bash
cargo build --release
cargo test
```

The test suite covers partial-frame merging, proto3 presence semantics, section staleness, float32 altitude sentinels, warning hysteresis, action permissions, and a full **tonic gRPC server → tonic client → rmcp MCP client** roundtrip.

---

## MCP client configuration

Use the compiled binary (`target/release/starcitizen-mcp`):

```json
{
  "mcpServers": {
    "starcitizen": {
      "command": "/absolute/path/to/starcitizen-mcp/target/release/starcitizen-mcp",
      "env": {
        "STAR_CITIZEN_HOST": "127.0.0.1",
        "STAR_CITIZEN_PORT": "2942",
        "RUST_LOG": "info"
      }
    }
  }
}
```

All logs are written to **stderr** so stdout remains a clean JSON-RPC stream.

### Telemetry passphrase (newer 5.x PTU builds)

Builds such as `13461600` require `authorization: Bearer <passphrase>`. When `STAR_CITIZEN_PASSPHRASE` is not set, the server automatically reads `GameTelemetryPassphrase` from `<channel>/user/client/0/Profiles/default/attributes.xml` (derived from `STAR_CITIZEN_GAME_LOG`'s directory) on every (re)connection, so regenerating the token in the pause menu is picked up automatically. You can also set a fixed token in `user.cfg` with `server.game.telemetry.passphrase=your-token`.

### Configuration (XDG + env vars)

Environment variables can be set directly in the MCP client config or in `${XDG_CONFIG_HOME:-~/.config}/starcitizen-mcp/env` (`KEY=VALUE` per line):

| Variable | Default | Description |
|---|---|---|
| `STAR_CITIZEN_HOST` | `127.0.0.1` | gRPC server host |
| `STAR_CITIZEN_PORT` | `2942` | gRPC server port |
| `STAR_CITIZEN_STALE_MS` | `3000` | Section staleness threshold (ms) |
| `STAR_CITIZEN_BACKOFF_MS` | `1000` | Initial reconnect backoff (ms) |
| `STAR_CITIZEN_MAX_BACKOFF_MS` | `15000` | Max reconnect backoff (ms) |
| `STAR_CITIZEN_GAME_LOG` | `~/Documents/Star Citizen/LIVE/Game.log` | Log path for diagnostics (also used to locate `user/client/0/Profiles/default/attributes.xml`) |
| `STAR_CITIZEN_PASSPHRASE` | auto-detected | Bearer token for builds that require `authorization: Bearer <passphrase>` |
| `STAR_CITIZEN_ATTRIBUTES_PATH` | `<channel>/user/client/0/Profiles/default/attributes.xml` | Profile file containing `GameTelemetryPassphrase` |
| `STAR_CITIZEN_ALLOW_DANGEROUS` | `false` | Skip confirmation on dangerous actions |
| `STAR_CITIZEN_HYDROGEN_LOW` | — | Optional raw-unit low hydrogen alert threshold |
| `STAR_CITIZEN_QUANTUM_LOW` | — | Optional raw-unit low quantum alert threshold |
| `RUST_LOG` | `info` | Tracing filter (`debug`, `trace`, etc.) |

---

## Tools

| Tool | Description |
|---|---|
| `get_player_status` | Health, oxygen, hunger, thirst, body temperature, heart rate, gravity, pressure, intoxication, locomotion, seat, crew role, UEC, CrimeStat, environment |
| `get_ship_status` | Ship identity, hull %, shield level, power subsystems, annunciators, lights, doors, landing gear, VTOL, master mode |
| `get_flight_status` | Speed, vertical speed, altitude, radar altitude, heading, atmospheric density, boost, IFCS settings |
| `get_fuel_status` | Hydrogen fuel, quantum fuel, boost reserves (no fabricated max-capacity percentages) |
| `get_weapons_status` | Active preset, weapon power/readiness, countermeasures, weapon settings |
| `get_quantum_status` | Quantum state, spool/calibration %, destination, ETA, remaining distance |
| `get_location` | Location hierarchy, jurisdiction, armistice zone |
| `get_mission_status` | Tracked contract, giver, objective, progress |
| `get_game_performance` | Game state, FPS, frame/thread/GPU times, VRAM, ping, packet loss, server FPS, shard |
| `list_game_actions` | Dynamic action registry from `ListTriggerableActions`, optional category filter |
| `trigger_game_action` | Executes an action after registry, holdable, freshness, context, and confirmation checks |
| `get_telemetry_diagnostics` | Connection state, section freshness, and `Game.log` initialization status |
| `get_recent_events` | Recent state-diff events (landings, quantum travel, warnings, death/respawn, location) |

### Server-initiated notifications

`starcitizen-mcp` pushes spec-compliant `notifications/resources/updated` notifications when telemetry changes — no polling required:

- **Subscribable resources:** `starcitizen://snapshot`, `starcitizen://player`, `starcitizen://ship`, `starcitizen://flight`, `starcitizen://weapons`, `starcitizen://quantum`, `starcitizen://location`, `starcitizen://mission`, `starcitizen://performance`, `starcitizen://events`, and `starcitizen://actions`.
- **Protocol support:** both classic `resources/subscribe` / `resources/unsubscribe` (MCP 2024–2025) and stateless `subscriptions/listen` (MCP 2026-07-28).
- **Rate coalescing:** high-rate (~17 Hz) telemetry frames are coalesced into ~4 Hz resource update hints, while `starcitizen://events` alerts (warnings, landings, quantum transitions) are delivered immediately.
- Reading a resource (`resources/read`) returns the same structured JSON as the corresponding tool, including `available` and `stale` flags.

> **Host note:** MCP notifications are delivered to the client's notification handler; whether a notification triggers an LLM turn depends on the host application.

### Guarantees

- **Partial frames:** Sections (`actor`, `vehicle`, `weapons`, `game`) are merged independently; frames never wipe unreported sections.
- **Freshness:** Sections older than `STAR_CITIZEN_STALE_MS` return `available: false, stale: true`. Last known values remain in `data` for diagnostics only.
- **Proto3 presence:** Missing fields are `null`/omitted rather than guessed as `false` or `0`. Altitude values near `3.4e38` are treated as unavailable.
- **Action safety:** Dynamic registry validation, `holdable`-only `hold_ms`, context checks for ship actions, explicit `*_on`/`*_off` preference, and mandatory confirmation for destructive actions (`v_self_destruct`, `v_eject`, door/power unlocks, etc.).
