use serde_json::{Value, json};

use crate::integration::StarCitizenIntegration;
use crate::state::{
    flight_status, fuel_status, game_performance, location_status, mission_status, player_status,
    quantum_status, ship_status, weapons_status,
};

pub const SNAPSHOT_URI: &str = "starcitizen://snapshot";
pub const PLAYER_URI: &str = "starcitizen://player";
pub const SHIP_URI: &str = "starcitizen://ship";
pub const FLIGHT_URI: &str = "starcitizen://flight";
pub const WEAPONS_URI: &str = "starcitizen://weapons";
pub const QUANTUM_URI: &str = "starcitizen://quantum";
pub const LOCATION_URI: &str = "starcitizen://location";
pub const MISSION_URI: &str = "starcitizen://mission";
pub const PERFORMANCE_URI: &str = "starcitizen://performance";
pub const EVENTS_URI: &str = "starcitizen://events";
pub const ACTIONS_URI: &str = "starcitizen://actions";

pub const ALL_URIS: &[&str] = &[
    SNAPSHOT_URI,
    PLAYER_URI,
    SHIP_URI,
    FLIGHT_URI,
    WEAPONS_URI,
    QUANTUM_URI,
    LOCATION_URI,
    MISSION_URI,
    PERFORMANCE_URI,
    EVENTS_URI,
    ACTIONS_URI,
];

pub fn is_known_uri(uri: &str) -> bool {
    ALL_URIS.contains(&uri)
}

pub fn catalog() -> Vec<rmcp::model::Resource> {
    let entries = [
        (SNAPSHOT_URI, "snapshot", "Full merged telemetry snapshot"),
        (
            PLAYER_URI,
            "player",
            "Player vitals, locomotion, seat, balance, and environment",
        ),
        (
            SHIP_URI,
            "ship",
            "Ship identity, hull, shields, power, annunciators, and master mode",
        ),
        (
            FLIGHT_URI,
            "flight",
            "Flight instruments, boost, and IFCS assistance settings",
        ),
        (
            WEAPONS_URI,
            "weapons",
            "Weapon preset, readiness, countermeasures, and settings",
        ),
        (
            QUANTUM_URI,
            "quantum",
            "Quantum travel state, destination, ETA, and distance",
        ),
        (
            LOCATION_URI,
            "location",
            "Location hierarchy, jurisdiction, and armistice zone",
        ),
        (
            MISSION_URI,
            "mission",
            "Tracked contract, giver, objective, and progress",
        ),
        (
            PERFORMANCE_URI,
            "performance",
            "FPS, frame timings, VRAM, network, and shard info",
        ),
        (
            EVENTS_URI,
            "events",
            "Recent state-diff telemetry events and warnings",
        ),
        (
            ACTIONS_URI,
            "actions",
            "Dynamic registry of triggerable in-game actions",
        ),
    ];
    entries
        .into_iter()
        .map(|(uri, name, desc)| {
            rmcp::model::Resource::new(uri, name)
                .with_description(desc)
                .with_mime_type("application/json")
        })
        .collect()
}

pub async fn read_uri(
    uri: &str,
    integration: &StarCitizenIntegration,
    recent_events: &[Value],
) -> Option<Value> {
    let stale_ms = integration.config.stale_ms as i64;
    let snap = integration.snapshot.read().await;
    let value = match uri {
        SNAPSHOT_URI => json!({
            "connectionState": snap.connection_state,
            "lastSequence": snap.last_sequence,
            "lastGameTimeUnixMs": snap.last_game_time_unix_ms,
            "lastFrameAtMs": snap.last_frame_at_ms,
            "player": player_status(&snap, stale_ms),
            "ship": ship_status(&snap, stale_ms),
            "flight": flight_status(&snap, stale_ms),
            "fuel": fuel_status(&snap, stale_ms),
            "weapons": weapons_status(&snap, stale_ms),
            "quantum": quantum_status(&snap, stale_ms),
            "location": location_status(&snap, stale_ms),
            "mission": mission_status(&snap, stale_ms),
            "performance": game_performance(&snap, stale_ms),
        }),
        PLAYER_URI => player_status(&snap, stale_ms),
        SHIP_URI => ship_status(&snap, stale_ms),
        FLIGHT_URI => flight_status(&snap, stale_ms),
        WEAPONS_URI => weapons_status(&snap, stale_ms),
        QUANTUM_URI => quantum_status(&snap, stale_ms),
        LOCATION_URI => location_status(&snap, stale_ms),
        MISSION_URI => mission_status(&snap, stale_ms),
        PERFORMANCE_URI => game_performance(&snap, stale_ms),
        ACTIONS_URI => {
            let actions = integration.actions.lock().await;
            json!({
                "connectionState": snap.connection_state,
                "count": actions.list(None).len(),
                "actions": actions.list(None),
            })
        }
        EVENTS_URI => {
            let items = recent_events.to_vec();
            json!({ "count": items.len(), "events": items })
        }
        _ => return None,
    };
    Some(value)
}

/// Resource URIs affected when a given telemetry frame section is present.
pub fn uris_for_sections(
    actor: bool,
    vehicle: bool,
    weapons: bool,
    game: bool,
) -> Vec<&'static str> {
    let mut uris = vec![SNAPSHOT_URI];
    if actor {
        uris.extend([PLAYER_URI, LOCATION_URI, MISSION_URI]);
    }
    if vehicle {
        uris.extend([SHIP_URI, FLIGHT_URI, QUANTUM_URI]);
    }
    if weapons {
        uris.push(WEAPONS_URI);
    }
    if game {
        uris.push(PERFORMANCE_URI);
    }
    uris
}
