use serde::Serialize;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::proto as pb;
use crate::state::{Snapshot, round, valid_float};

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StarCitizenEvent {
    GameStarted,
    GameStopped,
    CharacterSpawned,
    CharacterDied,
    CharacterRespawned,
    EnteredVehicle {
        vehicle: Option<String>,
    },
    LeftVehicle,
    VehicleLanded,
    VehicleTookOff,
    LandingGearChanged {
        state: String,
    },
    QuantumTravelStarted,
    QuantumTravelCompleted,
    FuelWarning {
        fuel_type: String,
        value: f64,
        level: String,
    },
    HealthWarning {
        value: f64,
        level: String,
    },
    ShieldWarning {
        value: f64,
        level: String,
    },
    WeaponStateChanged,
    LocationChanged {
        location: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WarningLevel {
    Low,
    Critical,
    Recovered,
}

impl WarningLevel {
    fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Critical => "critical",
            Self::Recovered => "recovered",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Thresholds {
    critical: f64,
    low: f64,
    recovered: f64,
}

pub struct EventDetector {
    prev: Option<Snapshot>,
    recent_native: HashMap<i32, Instant>,
    last_warning: HashMap<&'static str, Instant>,
    warning_levels: HashMap<&'static str, WarningLevel>,
    cooldown: Duration,
    pub hydrogen_low_units: Option<f32>,
    pub quantum_low_units: Option<f32>,
}

impl Default for EventDetector {
    fn default() -> Self {
        Self::new(Duration::from_secs(60))
    }
}

impl EventDetector {
    pub fn new(cooldown: Duration) -> Self {
        Self {
            prev: None,
            recent_native: HashMap::new(),
            last_warning: HashMap::new(),
            warning_levels: HashMap::new(),
            cooldown,
            hydrogen_low_units: None,
            quantum_low_units: None,
        }
    }

    pub fn on_frame(
        &mut self,
        frame: &pb::TelemetryStreamResponse,
        snapshot: &Snapshot,
        now_ms: i64,
    ) -> Vec<StarCitizenEvent> {
        let now = Instant::now();
        let mut out = Vec::new();
        self.process_native_events(frame, now, &mut out);

        let prev = self.prev.replace(snapshot.clone());

        let game_state = snapshot.game.as_ref().and_then(|g| g.state);
        let prev_game = prev
            .as_ref()
            .and_then(|p| p.game.as_ref())
            .and_then(|g| g.state);
        if let (Some(cur), Some(old)) = (game_state, prev_game) {
            if cur != old {
                if cur == 3 {
                    out.push(StarCitizenEvent::GameStarted);
                } else if old == 3 {
                    out.push(StarCitizenEvent::GameStopped);
                }
            }
        } else if let (Some(cur), None) = (game_state, prev_game)
            && cur == 3
        {
            out.push(StarCitizenEvent::GameStarted);
        }

        let health = snapshot
            .actor
            .as_ref()
            .and_then(|a| a.health.as_ref())
            .and_then(|g| g.current);
        let prev_health = prev
            .as_ref()
            .and_then(|p| p.actor.as_ref())
            .and_then(|a| a.health.as_ref())
            .and_then(|g| g.current);
        if prev.is_some()
            && prev.as_ref().and_then(|p| p.actor.as_ref()).is_none()
            && snapshot.actor.is_some()
        {
            out.push(StarCitizenEvent::CharacterSpawned);
        } else if let (Some(cur), Some(old)) = (health, prev_health) {
            if cur <= 0.0 && old > 0.0 {
                out.push(StarCitizenEvent::CharacterDied);
            } else if cur > 0.0 && old <= 0.0 {
                out.push(StarCitizenEvent::CharacterRespawned);
            }
        }

        let seat = snapshot.actor.as_ref().and_then(|a| a.seat_name.as_deref());
        let prev_seat = prev
            .as_ref()
            .and_then(|p| p.actor.as_ref())
            .and_then(|a| a.seat_name.as_deref());
        if let (Some(cur), Some(old)) = (seat, prev_seat)
            && cur != old
        {
            if !cur.is_empty() {
                out.push(StarCitizenEvent::EnteredVehicle {
                    vehicle: snapshot
                        .vehicle
                        .as_ref()
                        .and_then(|v| v.name.clone().or_else(|| v.class_name.clone())),
                });
            } else {
                out.push(StarCitizenEvent::LeftVehicle);
            }
        }

        let landed = snapshot.vehicle.as_ref().and_then(|v| v.is_landed);
        let prev_landed = prev
            .as_ref()
            .and_then(|p| p.vehicle.as_ref())
            .and_then(|v| v.is_landed);
        if let (Some(cur), Some(old)) = (landed, prev_landed)
            && cur != old
        {
            out.push(if cur {
                StarCitizenEvent::VehicleLanded
            } else {
                StarCitizenEvent::VehicleTookOff
            });
        }

        let gear = snapshot.vehicle.as_ref().and_then(|v| v.gear);
        let prev_gear = prev
            .as_ref()
            .and_then(|p| p.vehicle.as_ref())
            .and_then(|v| v.gear);
        if let (Some(cur), Some(old)) = (gear, prev_gear)
            && cur != old
        {
            out.push(StarCitizenEvent::LandingGearChanged {
                state: match cur {
                    1 => "retracted",
                    2 => "deploying",
                    3 => "deployed",
                    4 => "retracting",
                    _ => "unknown",
                }
                .into(),
            });
        }

        let qt = snapshot.vehicle.as_ref().and_then(|v| v.quantum_state);
        let prev_qt = prev
            .as_ref()
            .and_then(|p| p.vehicle.as_ref())
            .and_then(|v| v.quantum_state);
        if let (Some(cur), Some(old)) = (qt, prev_qt)
            && cur != old
        {
            let active = matches!(cur, 3 | 4);
            let was_active = matches!(old, 3 | 4);
            if active && !was_active {
                out.push(StarCitizenEvent::QuantumTravelStarted);
            } else if !active && was_active {
                out.push(StarCitizenEvent::QuantumTravelCompleted);
            }
        }

        let ready = snapshot
            .weapons
            .as_ref()
            .map(|w| w.weapons.iter().map(|x| x.2).collect::<Vec<_>>());
        let prev_ready = prev
            .as_ref()
            .and_then(|p| p.weapons.as_ref())
            .map(|w| w.weapons.iter().map(|x| x.2).collect::<Vec<_>>());
        if let (Some(cur), Some(old)) = (ready, prev_ready)
            && cur != old
        {
            out.push(StarCitizenEvent::WeaponStateChanged);
        }

        if let (Some(cur), Some(old)) = (
            location_name(snapshot),
            prev.as_ref().and_then(location_name),
        ) && cur != old
        {
            out.push(StarCitizenEvent::LocationChanged { location: cur });
        }

        self.check_warnings(snapshot, now, now_ms, &mut out);
        out
    }

    fn process_native_events(
        &mut self,
        frame: &pb::TelemetryStreamResponse,
        now: Instant,
        out: &mut Vec<StarCitizenEvent>,
    ) {
        let Some(events) = &frame.events else { return };
        for event in &events.events {
            let last = self.recent_native.get(&event.r#type).copied();
            if last.is_some_and(|t| now.duration_since(t) < Duration::from_millis(2500)) {
                continue;
            }
            self.recent_native.insert(event.r#type, now);
            match event.r#type {
                1 => out.push(StarCitizenEvent::CharacterSpawned),
                5 => out.push(StarCitizenEvent::CharacterRespawned),
                2 => out.push(StarCitizenEvent::CharacterDied),
                3 => out.push(StarCitizenEvent::EnteredVehicle { vehicle: None }),
                4 => out.push(StarCitizenEvent::LeftVehicle),
                _ => {}
            }
        }
    }

    fn check_warnings(
        &mut self,
        snap: &Snapshot,
        now: Instant,
        now_ms: i64,
        out: &mut Vec<StarCitizenEvent>,
    ) {
        if snap.is_fresh("actor", now_ms, 3000)
            && let Some(health) = snap.actor.as_ref().and_then(|a| a.health.as_ref())
            && let (Some(cur), Some(max)) = (
                health.current.and_then(valid_float),
                health.max.and_then(valid_float),
            )
            && max > 0.0
            && let Some(evt) = self.evaluate(
                "health",
                cur / max,
                cur,
                Thresholds {
                    critical: 0.25,
                    low: 0.40,
                    recovered: 0.55,
                },
                now,
            )
        {
            out.push(evt);
        }

        if snap.is_fresh("vehicle", now_ms, 3000)
            && let Some(v) = &snap.vehicle
        {
            if let Some(level) = v.shield_level.and_then(valid_float)
                && let Some(evt) = self.evaluate(
                    "shield",
                    level,
                    level,
                    Thresholds {
                        critical: 0.25,
                        low: 0.45,
                        recovered: 0.65,
                    },
                    now,
                )
            {
                out.push(evt);
            }
            if let Some(reserves) = v.boost_reserves.and_then(valid_float)
                && let Some(evt) = self.evaluate(
                    "boost",
                    reserves,
                    reserves,
                    Thresholds {
                        critical: 0.15,
                        low: 0.30,
                        recovered: 0.45,
                    },
                    now,
                )
            {
                out.push(evt);
            }
            if let Some(limit) = self.hydrogen_low_units
                && let Some(h) = v.hydrogen_fuel
            {
                let ratio = if h <= limit { 0.0 } else { 1.0 };
                if let Some(evt) = self.evaluate(
                    "hydrogen",
                    ratio,
                    h as f64,
                    Thresholds {
                        critical: 0.2,
                        low: 0.8,
                        recovered: 1.1,
                    },
                    now,
                ) {
                    out.push(evt);
                }
            }
            if let Some(limit) = self.quantum_low_units
                && let Some(q) = v.quantum_fuel
            {
                let ratio = if q <= limit { 0.0 } else { 1.0 };
                if let Some(evt) = self.evaluate(
                    "quantum",
                    ratio,
                    q as f64,
                    Thresholds {
                        critical: 0.2,
                        low: 0.8,
                        recovered: 1.1,
                    },
                    now,
                ) {
                    out.push(evt);
                }
            }
        }
    }

    fn evaluate(
        &mut self,
        kind: &'static str,
        ratio: f64,
        raw: f64,
        t: Thresholds,
        now: Instant,
    ) -> Option<StarCitizenEvent> {
        let previous = self.warning_levels.get(kind).copied();
        let next = if ratio <= t.critical {
            Some(WarningLevel::Critical)
        } else if ratio <= t.low {
            Some(if previous == Some(WarningLevel::Critical) {
                WarningLevel::Critical
            } else {
                WarningLevel::Low
            })
        } else if ratio >= t.recovered {
            Some(WarningLevel::Recovered)
        } else {
            None
        }?;

        if Some(next) == previous {
            return None;
        }
        let is_escalation =
            previous != Some(WarningLevel::Critical) && next == WarningLevel::Critical;
        if !is_escalation
            && next != WarningLevel::Recovered
            && let Some(last) = self.last_warning.get(kind)
            && now.duration_since(*last) < self.cooldown
        {
            return None;
        }

        self.warning_levels.insert(kind, next);
        self.last_warning.insert(kind, now);
        let value = round(raw, 3);
        let level = next.as_str().to_string();
        match kind {
            "health" => Some(StarCitizenEvent::HealthWarning { value, level }),
            "shield" => Some(StarCitizenEvent::ShieldWarning { value, level }),
            _ => Some(StarCitizenEvent::FuelWarning {
                fuel_type: kind.into(),
                value,
                level,
            }),
        }
    }
}

fn location_name(snap: &Snapshot) -> Option<String> {
    let actor = snap.actor.as_ref()?;
    if actor.location_hierarchy.is_empty() {
        None
    } else {
        Some(actor.location_hierarchy.join(" → "))
    }
}
