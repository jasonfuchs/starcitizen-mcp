use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::proto as pb;

pub const FLOAT32_SENTINEL: f32 = 3.0e38;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn valid_float(value: f32) -> Option<f64> {
    if value.is_finite() && value < FLOAT32_SENTINEL && value > -FLOAT32_SENTINEL {
        Some(value as f64)
    } else {
        None
    }
}

pub fn round(value: f64, digits: i32) -> f64 {
    let factor = 10f64.powi(digits);
    (value * factor).round() / factor
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct SectionMeta {
    pub received_at_ms: Option<i64>,
    pub stale: bool,
}

#[derive(Debug, Clone, Default)]
pub struct GaugeState {
    pub current: Option<f32>,
    pub max: Option<f32>,
}

#[derive(Debug, Clone, Default)]
pub struct ActorSnapshot {
    pub health: Option<GaugeState>,
    pub oxygen: Option<GaugeState>,
    pub hunger: Option<GaugeState>,
    pub thirst: Option<GaugeState>,
    pub body_temperature: Option<GaugeState>,
    pub heart_rate: Option<f32>,
    pub gravity: Option<f32>,
    pub pressure: Option<f32>,
    pub intoxication_level: Option<i32>,
    pub locomotion: Option<i32>,
    pub crew_role: Option<i32>,
    pub seat_name: Option<String>,
    pub uec_balance: Option<i64>,
    pub operator_mode: Option<i32>,
    pub location_hierarchy: Vec<String>,
    pub location_jurisdiction: Option<String>,
    pub armistice_zone: Option<bool>,
    pub contract_title: Option<String>,
    pub contract_giver: Option<String>,
    pub contract_objective: Option<String>,
    pub contract_completed: Option<u32>,
    pub contract_total: Option<u32>,
    pub contract_ends_at_ms: Option<i64>,
    pub crime_stat: Option<u32>,
    pub player_name: Option<String>,
    pub external_temperature: Option<f32>,
    pub ambient_radiation_rate: Option<f32>,
    pub breathable_atmosphere: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct VehicleSnapshot {
    pub name: Option<String>,
    pub class_name: Option<String>,
    pub manufacturer: Option<String>,
    pub vehicle_type: Option<i32>,
    pub lights_enabled: Option<bool>,
    pub hull_health: Option<f32>,
    pub shield_level: Option<f32>,
    pub shield_faces: Vec<f32>,
    pub power: Vec<(String, bool)>,
    pub annunciators: Vec<(String, i32)>,
    pub doors_open: Option<i32>,
    pub doors_lock: Option<i32>,
    pub is_landed: Option<bool>,
    pub gear: Option<i32>,
    pub vtol: Option<i32>,
    pub speed: Option<f32>,
    pub vertical_speed: Option<f32>,
    pub altitude: Option<f32>,
    pub radar_altitude: Option<f32>,
    pub heading: Option<f32>,
    pub atmospheric_density: Option<f32>,
    pub hydrogen_fuel: Option<f32>,
    pub quantum_fuel: Option<f32>,
    pub boost_engaged: Option<bool>,
    pub boost_output: Option<f32>,
    pub boost_reserves: Option<f32>,
    pub boost_critical: Option<bool>,
    pub master_mode: Option<i32>,
    pub master_mode_spooled: Option<bool>,
    pub quantum_state: Option<i32>,
    pub quantum_spool: Option<f32>,
    pub quantum_calibration: Option<f32>,
    pub quantum_destination: Option<String>,
    pub quantum_eta_seconds: Option<f32>,
    pub quantum_remaining_m: Option<f64>,
    pub flight_settings: Vec<(String, Option<bool>, Option<bool>)>,
}

#[derive(Debug, Clone, Default)]
pub struct WeaponsSnapshot {
    pub preset_index: Option<u32>,
    pub preset_name: Option<String>,
    pub weapons: Vec<(String, bool, bool, bool)>,
    pub countermeasures: Vec<(i32, u32)>,
    pub settings: Vec<(String, bool)>,
}

#[derive(Debug, Clone, Default)]
pub struct GameSnapshot {
    pub state: Option<i32>,
    pub menu_open: Option<bool>,
    pub game_mode: Option<String>,
    pub fps: Option<f32>,
    pub frame_time_ms: Option<f32>,
    pub main_thread_ms: Option<f32>,
    pub render_thread_ms: Option<f32>,
    pub gpu_ms: Option<f32>,
    pub vram_used_mb: Option<u32>,
    pub vram_budget_mb: Option<u32>,
    pub ping_ms: Option<f32>,
    pub packet_loss_percent: Option<f32>,
    pub server_fps: Option<f32>,
    pub shard_name: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub connection_state: String,
    pub last_sequence: Option<u64>,
    pub last_game_time_unix_ms: Option<i64>,
    pub last_frame_at_ms: Option<i64>,
    pub actor: Option<ActorSnapshot>,
    pub vehicle: Option<VehicleSnapshot>,
    pub weapons: Option<WeaponsSnapshot>,
    pub game: Option<GameSnapshot>,
    pub actor_meta: SectionMeta,
    pub vehicle_meta: SectionMeta,
    pub weapons_meta: SectionMeta,
    pub game_meta: SectionMeta,
}

impl Snapshot {
    pub fn connection_state(&self) -> &str {
        &self.connection_state
    }

    pub fn apply_frame(&mut self, frame: &pb::TelemetryStreamResponse, received_at_ms: i64) {
        self.last_sequence = frame.header.as_ref().map(|h| h.sequence);
        self.last_game_time_unix_ms = frame.header.as_ref().map(|h| h.game_time_unix_ms);
        self.last_frame_at_ms = Some(received_at_ms);

        if let Some(actor) = &frame.actor {
            merge_actor(&mut self.actor, actor);
            self.actor_meta = SectionMeta {
                received_at_ms: Some(received_at_ms),
                stale: false,
            };
        }
        if let Some(vehicle) = &frame.vehicle {
            merge_vehicle(&mut self.vehicle, vehicle);
            self.vehicle_meta = SectionMeta {
                received_at_ms: Some(received_at_ms),
                stale: false,
            };
        }
        if let Some(weapons) = &frame.weapons {
            merge_weapons(&mut self.weapons, weapons);
            self.weapons_meta = SectionMeta {
                received_at_ms: Some(received_at_ms),
                stale: false,
            };
        }
        if let Some(game) = &frame.game {
            merge_game(&mut self.game, game);
            self.game_meta = SectionMeta {
                received_at_ms: Some(received_at_ms),
                stale: false,
            };
        }
    }

    pub fn refresh_staleness(&mut self, now: i64, stale_ms: i64) {
        for meta in [
            &mut self.actor_meta,
            &mut self.vehicle_meta,
            &mut self.weapons_meta,
            &mut self.game_meta,
        ] {
            if let Some(at) = meta.received_at_ms {
                meta.stale = now - at >= stale_ms;
            }
        }
    }

    pub fn mark_all_stale(&mut self) {
        for meta in [
            &mut self.actor_meta,
            &mut self.vehicle_meta,
            &mut self.weapons_meta,
            &mut self.game_meta,
        ] {
            if meta.received_at_ms.is_some() {
                meta.stale = true;
            }
        }
    }

    pub fn is_fresh(&self, section: &str, now: i64, stale_ms: i64) -> bool {
        let meta = match section {
            "actor" => &self.actor_meta,
            "vehicle" => &self.vehicle_meta,
            "weapons" => &self.weapons_meta,
            "game" => &self.game_meta,
            _ => return false,
        };
        !meta.stale && meta.received_at_ms.is_some_and(|at| now - at < stale_ms)
    }
}

fn set_if_nonempty(target: &mut Option<String>, value: &str) {
    if !value.is_empty() {
        *target = Some(value.to_string());
    }
}

fn set_if_nonzero<T: Copy + Default + PartialEq>(target: &mut Option<T>, value: T) {
    if value != T::default() {
        *target = Some(value);
    }
}

fn merge_gauge(slot: &mut Option<GaugeState>, gauge: &Option<pb::Gauge>) {
    if let Some(g) = gauge {
        let entry = slot.get_or_insert_with(GaugeState::default);
        entry.current = Some(g.current);
        entry.max = Some(g.max);
    }
}

fn merge_actor(slot: &mut Option<ActorSnapshot>, frame: &pb::ActorFrame) {
    let state = slot.get_or_insert_with(ActorSnapshot::default);
    if let Some(v) = &frame.vitals {
        merge_gauge(&mut state.health, &v.health);
        merge_gauge(&mut state.oxygen, &v.oxygen);
        merge_gauge(&mut state.hunger, &v.hunger);
        merge_gauge(&mut state.thirst, &v.thirst);
        merge_gauge(&mut state.body_temperature, &v.body_temperature);
        set_if_nonzero(&mut state.heart_rate, v.heart_rate);
        set_if_nonzero(&mut state.gravity, v.gravity);
        set_if_nonzero(&mut state.pressure, v.pressure);
        state.intoxication_level = Some(v.intoxication_level);
    }
    if let Some(s) = &frame.state {
        set_if_nonzero(&mut state.locomotion, s.locomotion);
        set_if_nonzero(&mut state.crew_role, s.crew_role);
        set_if_nonempty(&mut state.seat_name, &s.seat_name);
        set_if_nonempty(&mut state.player_name, &s.player_name);
        state.uec_balance = Some(s.uec_balance);
        state.crime_stat = Some(s.crime_stat);
        if let Some(op) = s.operator_mode {
            state.operator_mode = Some(op);
        }
        if let Some(loc) = &s.location {
            if !loc.hierarchy.is_empty() {
                state.location_hierarchy = loc
                    .hierarchy
                    .iter()
                    .map(|l| {
                        if l.display_name.is_empty() {
                            l.id.clone()
                        } else {
                            l.display_name.clone()
                        }
                    })
                    .collect();
            }
            if let Some(j) = &loc.jurisdiction {
                state.location_jurisdiction = Some(if j.display_name.is_empty() {
                    j.id.clone()
                } else {
                    j.display_name.clone()
                });
            }
            state.armistice_zone = Some(loc.armistice_zone);
        }
        if let Some(contract) = &s.tracked_contract
            && let Some(details) = &contract.details
        {
            set_if_nonempty(&mut state.contract_title, &details.title);
            set_if_nonempty(&mut state.contract_giver, &details.giver_name);
            if let Some(obj) = &details.current_objective {
                set_if_nonempty(&mut state.contract_objective, &obj.text);
            }
            state.contract_completed = Some(details.objectives_completed);
            state.contract_total = Some(details.objectives_total);
            if let Some(ends) = details.ends_at_unix_ms {
                state.contract_ends_at_ms = Some(ends);
            }
        }
    }
    if let Some(env) = &frame.environment {
        state.external_temperature = Some(env.external_temperature);
        state.ambient_radiation_rate = Some(env.ambient_radiation_rate);
        state.breathable_atmosphere = Some(env.breathable_atmosphere);
    }
}

fn merge_vehicle(slot: &mut Option<VehicleSnapshot>, frame: &pb::VehicleFrame) {
    let Some(v) = &frame.state else { return };
    let state = slot.get_or_insert_with(VehicleSnapshot::default);
    set_if_nonempty(&mut state.name, &v.name);
    set_if_nonempty(&mut state.class_name, &v.class_name);
    set_if_nonempty(&mut state.manufacturer, &v.manufacturer);
    set_if_nonzero(&mut state.vehicle_type, v.r#type);
    // Proto3 implicit presence: false may be omitted, so only record explicit true or preserve prior.
    if v.lights_enabled {
        state.lights_enabled = Some(true);
    }
    if let Some(health) = v.health {
        state.hull_health = Some(health);
    }
    if let Some(doors) = &v.doors {
        set_if_nonzero(&mut state.doors_open, doors.open_state);
        set_if_nonzero(&mut state.doors_lock, doors.lock_state);
    }
    if let Some(ann) = &v.annunciators {
        let fields = [
            ("pwr", ann.pwr),
            ("wpn", ann.wpn),
            ("thr", ann.thr),
            ("shld", ann.shld),
            ("cool", ann.cool),
            ("qdrv", ann.qdrv),
            ("radr", ann.radr),
            ("prox", ann.prox),
            ("hit", ann.hit),
            ("misl", ann.misl),
        ];
        for (name, val) in fields {
            if val != 0 {
                if let Some(entry) = state.annunciators.iter_mut().find(|(k, _)| k == name) {
                    entry.1 = val;
                } else {
                    state.annunciators.push((name.to_string(), val));
                }
            }
        }
    }
    if let Some(power) = &v.power {
        let fields = [
            ("powerplants", power.powerplants),
            ("engines", power.engines),
            ("weapons", power.weapons),
            ("coolers", power.coolers),
            ("life_support", power.life_support),
            ("gravity_generators", power.gravity_generators),
            ("sensors", power.sensors),
            ("shield_generators", power.shield_generators),
            ("shield_emitters", power.shield_emitters),
        ];
        for (name, val) in fields {
            if val {
                if let Some(entry) = state.power.iter_mut().find(|(k, _)| k == name) {
                    entry.1 = true;
                } else {
                    state.power.push((name.to_string(), true));
                }
            }
        }
    }
    if let Some(shields) = &v.shields {
        state.shield_level = Some(shields.level);
        if !shields.faces.is_empty() {
            state.shield_faces = shields.faces.clone();
        }
    }
    if let Some(master) = &v.master_mode {
        set_if_nonzero(&mut state.master_mode, master.mode);
        state.master_mode_spooled = Some(master.spooled);
    }
    if let Some(qt) = &v.quantum_travel {
        set_if_nonzero(&mut state.quantum_state, qt.state);
        state.quantum_spool = Some(qt.spool_ratio);
        state.quantum_calibration = Some(qt.calibration_ratio);
        if let Some(dest) = &qt.destination {
            state.quantum_destination = Some(if dest.display_name.is_empty() {
                dest.id.clone()
            } else {
                dest.display_name.clone()
            });
        }
        if let Some(eta) = qt.eta_seconds {
            state.quantum_eta_seconds = Some(eta);
        }
        if let Some(dist) = qt.remaining_distance_m {
            state.quantum_remaining_m = Some(dist);
        }
    }
    if let Some(flight) = &v.flight {
        if let Some(fs) = &flight.state {
            if fs.is_landed {
                state.is_landed = Some(true);
            }
            if let Some(gear) = fs.gear {
                state.gear = Some(gear);
            }
            if let Some(vtol) = fs.vtol {
                state.vtol = Some(vtol);
            }
        }
        if let Some(inst) = &flight.instruments {
            set_if_nonzero(&mut state.speed, inst.speed);
            state.vertical_speed = Some(inst.vertical_speed_indicator);
            if let Some(alt) = inst.altitude
                && valid_float(alt).is_some()
            {
                state.altitude = Some(alt);
            }
            state.radar_altitude = Some(inst.radar_altitude);
            state.heading = Some(inst.heading);
            state.atmospheric_density = Some(inst.atmospheric_density);
            state.hydrogen_fuel = Some(inst.hydrogen_fuel);
            if let Some(qf) = inst.quantum_fuel {
                state.quantum_fuel = Some(qf);
            }
            if let Some(boost) = &inst.boost {
                state.boost_engaged = Some(boost.engaged);
                state.boost_output = Some(boost.output);
                state.boost_reserves = Some(boost.reserves);
                state.boost_critical = Some(boost.critical);
            }
        }
        if let Some(settings) = &flight.settings {
            let avails = [
                ("coupled", &settings.ifcs_coupled),
                ("esp", &settings.ifcs_esp),
                ("gravity_compensation", &settings.ifcs_gravity_compensation),
                ("g_safe", &settings.ifcs_g_safe),
                ("cruise_mode", &settings.ifcs_cruise_mode),
                ("speed_limiter", &settings.ifcs_speed_limiter),
                ("proximity_assist", &settings.ifcs_proximity_assist),
                (
                    "proximity_assist_landing",
                    &settings.ifcs_proximity_assist_landing,
                ),
                ("stability", &settings.ifcs_stability),
                ("core", &settings.ifcs_core),
                ("wind_compensation", &settings.ifcs_wind_compensation),
            ];
            for (name, avail) in avails {
                if let Some(a) = avail {
                    let pair = (name.to_string(), Some(a.enabled), Some(a.active));
                    if let Some(entry) =
                        state.flight_settings.iter_mut().find(|(k, _, _)| k == name)
                    {
                        *entry = pair;
                    } else {
                        state.flight_settings.push(pair);
                    }
                }
            }
        }
    }
}

fn merge_weapons(slot: &mut Option<WeaponsSnapshot>, frame: &pb::WeaponsFrame) {
    let state = slot.get_or_insert_with(WeaponsSnapshot::default);
    state.preset_index = Some(frame.preset_index);
    set_if_nonempty(&mut state.preset_name, &frame.preset_name);
    if !frame.weapons.is_empty() {
        state.weapons = frame
            .weapons
            .iter()
            .map(|w| {
                (
                    w.name.clone(),
                    w.is_powered,
                    w.ready_to_fire,
                    w.contained_in_preset,
                )
            })
            .collect();
    }
    if !frame.countermeasures.is_empty() {
        state.countermeasures = frame
            .countermeasures
            .iter()
            .map(|c| (c.r#type, c.amount))
            .collect();
    }
    if let Some(s) = &frame.settings {
        state.settings = vec![
            ("staggered_fire".into(), s.staggered_fire),
            ("use_lag_pips".into(), s.use_lag_pips),
            ("use_single_pips".into(), s.use_single_pips),
            ("use_fading_pips".into(), s.use_fading_pips),
            ("gimbals_locked".into(), s.gimbals_locked),
        ];
    }
}

fn merge_game(slot: &mut Option<GameSnapshot>, frame: &pb::GameFrame) {
    let state = slot.get_or_insert_with(GameSnapshot::default);
    set_if_nonzero(&mut state.state, frame.state);
    state.menu_open = Some(frame.menu_open);
    set_if_nonempty(&mut state.game_mode, &frame.game_mode);
    if let Some(d) = &frame.debug {
        state.fps = Some(d.fps);
        state.frame_time_ms = Some(d.frame_time_ms);
        state.main_thread_ms = Some(d.main_thread_ms);
        state.render_thread_ms = Some(d.render_thread_ms);
        state.gpu_ms = d.gpu_ms;
        if let Some(vram) = &d.vram {
            state.vram_used_mb = Some(vram.used_mb);
            state.vram_budget_mb = Some(vram.budget_mb);
        }
        if let Some(net) = &d.network {
            state.ping_ms = Some(net.ping_ms);
            state.packet_loss_percent = Some(net.packet_loss_percent);
        }
        if let Some(server) = &d.server {
            state.server_fps = Some(server.fps);
        }
        if let Some(shard) = &d.shard_name {
            set_if_nonempty(&mut state.shard_name, shard);
        }
    }
}

fn envelope(meta: &SectionMeta, stale_ms: i64, data: Value) -> Value {
    let now = now_ms();
    let Some(at) = meta.received_at_ms else {
        return json!({ "available": false, "stale": false, "receivedAt": null, "reason": "not_received" });
    };
    let stale = meta.stale || now - at >= stale_ms;
    json!({
        "available": !stale,
        "stale": stale,
        "receivedAt": at,
        "ageMs": (now - at).max(0),
        "reason": if stale { Value::String("stale".into()) } else { Value::Null },
        "data": data,
    })
}

fn gauge_json(gauge: &Option<GaugeState>) -> Value {
    let Some(g) = gauge else { return Value::Null };
    let current = g.current.and_then(valid_float);
    let max = g.max.and_then(valid_float);
    let percent = match (current, max) {
        (Some(c), Some(m)) if m > 0.0 => Some(((c / m) * 100.0).round() as i64),
        _ => None,
    };
    json!({ "current": current.map(|v| round(v, 2)), "max": max.map(|v| round(v, 2)), "percent": percent })
}

fn deployment_label(value: Option<i32>) -> Option<String> {
    match value {
        Some(1) => Some("retracted".into()),
        Some(2) => Some("deploying".into()),
        Some(3) => Some("deployed".into()),
        Some(4) => Some("retracting".into()),
        _ => None,
    }
}

pub fn player_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.actor.as_ref().map(|a| json!({
        "vitals": {
            "health": gauge_json(&a.health),
            "oxygen": gauge_json(&a.oxygen),
            "hunger": gauge_json(&a.hunger),
            "thirst": gauge_json(&a.thirst),
            "bodyTemperature": gauge_json(&a.body_temperature),
            "heartRate": a.heart_rate.and_then(valid_float),
            "gravity": a.gravity.and_then(valid_float),
            "pressure": a.pressure.and_then(valid_float),
            "intoxicationLevel": a.intoxication_level,
        },
        "state": {
            "playerName": a.player_name,
            "locomotion": a.locomotion.map(|v| match v {
                1 => "on foot".into(), 2 => "EVA".into(), 3 => "seated".into(), other => format!("unknown({other})"),
            }),
            "crewRole": a.crew_role.map(|v| match v {
                1 => "pilot".into(), 2 => "gunner".into(), 3 => "crew".into(), other => format!("unknown({other})"),
            }),
            "seatName": a.seat_name,
            "operatorMode": a.operator_mode,
            "uecBalance": a.uec_balance,
            "crimeStat": a.crime_stat,
        },
        "environment": {
            "externalTemperatureC": a.external_temperature.and_then(valid_float),
            "ambientRadiationRate": a.ambient_radiation_rate.and_then(valid_float),
            "breathableAtmosphere": a.breathable_atmosphere,
        }
    }));
    envelope(&snap.actor_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn ship_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.vehicle.as_ref().map(|v| {
        let annunciators: serde_json::Map<String, Value> = v.annunciators.iter().map(|(k, val)| {
            let severity = match *val {
                1 => "nominal", 2 => "off", 3 | 4 => "minor", 5 | 6 => "major", _ => "unknown",
            };
            (k.clone(), json!({ "code": val, "severity": severity }))
        }).collect();
        let power: serde_json::Map<String, Value> = v.power.iter().map(|(k, val)| (k.clone(), json!(val))).collect();
        json!({
            "name": v.name,
            "className": v.class_name,
            "manufacturer": v.manufacturer,
            "type": v.vehicle_type.map(|t| match t {
                1 => "Spaceship".into(), 2 => "Ground vehicle".into(), 3 => "Gravlev vehicle".into(),
                4 => "Boat".into(), other => format!("unknown({other})"),
            }),
            "hullPercent": v.hull_health.and_then(valid_float).map(|h| (h * 100.0).round() as i64),
            "shields": v.shield_level.map(|lvl| json!({
                "percent": (lvl as f64 * 100.0).round() as i64,
                "faceValuesUnordered": v.shield_faces.iter().map(|f| (f * 100.0).round() as i64).collect::<Vec<_>>(),
            })),
            "power": power,
            "annunciators": annunciators,
            "lightsEnabled": v.lights_enabled,
            "doors": { "openState": v.doors_open, "lockState": v.doors_lock },
            "flight": {
                "isLanded": v.is_landed,
                "gear": deployment_label(v.gear),
                "vtol": deployment_label(v.vtol),
            },
            "masterMode": {
                "mode": v.master_mode.map(|m| match m {
                    1 => "NAV".into(), 2 => "SCM".into(), 3 => "Stealth".into(), other => format!("unknown({other})"),
                }),
                "spooled": v.master_mode_spooled,
            }
        })
    });
    envelope(&snap.vehicle_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn flight_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.vehicle.as_ref().map(|v| {
        let assistance: serde_json::Map<String, Value> = v.flight_settings.iter()
            .map(|(k, en, act)| (k.clone(), json!({ "enabled": en, "active": act })))
            .collect();
        json!({
            "state": {
                "isLanded": v.is_landed,
                "gear": deployment_label(v.gear),
                "vtol": deployment_label(v.vtol),
            },
            "instruments": {
                "speedMs": v.speed.and_then(valid_float).map(|x| round(x, 1)),
                "verticalSpeedMs": v.vertical_speed.and_then(valid_float).map(|x| round(x, 1)),
                "altitudeM": v.altitude.and_then(valid_float).map(|x| round(x, 1)),
                "radarAltitudeM": v.radar_altitude.and_then(valid_float).map(|x| round(x, 1)),
                "headingDeg": v.heading.and_then(valid_float).map(|x| round(x, 1)),
                "atmosphericDensity": v.atmospheric_density.and_then(valid_float).map(|x| round(x, 3)),
                "boost": {
                    "engaged": v.boost_engaged,
                    "output": v.boost_output.and_then(valid_float).map(|x| round(x, 3)),
                    "reserves": v.boost_reserves.and_then(valid_float).map(|x| round(x, 3)),
                    "critical": v.boost_critical,
                }
            },
            "assistance": assistance,
        })
    });
    envelope(&snap.vehicle_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn fuel_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.vehicle.as_ref().map(|v| json!({
        "hydrogenFuel": v.hydrogen_fuel.and_then(valid_float).map(|val| json!({ "value": round(val, 1), "unitKnown": false })),
        "quantumFuel": v.quantum_fuel.and_then(valid_float).map(|val| json!({ "value": round(val, 1), "unitKnown": false })),
        "boostReserves": v.boost_reserves.and_then(valid_float).map(|val| json!({
            "value": round(val, 3),
            "note": "Normalized reserves value; not necessarily a percentage."
        })),
        "note": "Maximum fuel capacities are not exposed by the schema; percentages are not estimated."
    }));
    envelope(&snap.vehicle_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn weapons_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.weapons.as_ref().map(|w| {
        let settings: serde_json::Map<String, Value> = w
            .settings
            .iter()
            .map(|(k, v)| (k.clone(), json!(v)))
            .collect();
        json!({
            "presetIndex": w.preset_index,
            "presetName": w.preset_name,
            "weapons": w.weapons.iter().map(|(name, powered, ready, in_preset)| json!({
                "name": name, "powered": powered, "readyToFire": ready, "inPreset": in_preset,
            })).collect::<Vec<_>>(),
            "countermeasures": w.countermeasures.iter().map(|(t, amount)| json!({
                "type": match *t { 1 => "DECOY", 2 => "NOISE", _ => "UNSPECIFIED" },
                "amount": amount,
            })).collect::<Vec<_>>(),
            "settings": settings,
        })
    });
    envelope(&snap.weapons_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn quantum_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.vehicle.as_ref().map(|v| json!({
        "state": v.quantum_state.map(|s| match s {
            1 => "off".into(), 2 => "idle".into(), 3 => "aligning".into(),
            4 => "traveling".into(), 5 => "cooldown".into(), other => format!("unknown({other})"),
        }),
        "spoolPercent": v.quantum_spool.and_then(valid_float).map(|x| (x * 100.0).round() as i64),
        "calibrationPercent": v.quantum_calibration.and_then(valid_float).map(|x| (x * 100.0).round() as i64),
        "destination": v.quantum_destination,
        "etaSeconds": v.quantum_eta_seconds.and_then(valid_float).map(|x| x.round() as i64),
        "remainingDistanceKm": v.quantum_remaining_m.filter(|m| m.is_finite() && m.abs() < 3.0e38).map(|m| round(m / 1000.0, 1)),
    }));
    envelope(&snap.vehicle_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn location_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.actor.as_ref().map(|a| {
        let formatted = if a.location_hierarchy.is_empty() {
            None
        } else {
            Some(a.location_hierarchy.join(" → "))
        };
        json!({
            "hierarchy": a.location_hierarchy,
            "formatted": formatted,
            "jurisdiction": a.location_jurisdiction,
            "armisticeZone": a.armistice_zone,
        })
    });
    envelope(&snap.actor_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn mission_status(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.actor.as_ref().map(|a| {
        json!({
            "title": a.contract_title,
            "giver": a.contract_giver,
            "objective": a.contract_objective,
            "completed": a.contract_completed,
            "total": a.contract_total,
            "endsAtUnixMs": a.contract_ends_at_ms,
        })
    });
    envelope(&snap.actor_meta, stale_ms, data.unwrap_or(Value::Null))
}

pub fn game_performance(snap: &Snapshot, stale_ms: i64) -> Value {
    let data = snap.game.as_ref().map(|g| json!({
        "state": g.state.map(|s| match s {
            1 => "FRONT_END", 2 => "LOADING", 3 => "IN_GAME", _ => "UNSPECIFIED",
        }),
        "menuOpen": g.menu_open,
        "gameMode": g.game_mode,
        "performance": {
            "fps": g.fps.and_then(valid_float).map(|x| round(x, 1)),
            "frameTimeMs": g.frame_time_ms.and_then(valid_float).map(|x| round(x, 2)),
            "mainThreadMs": g.main_thread_ms.and_then(valid_float).map(|x| round(x, 2)),
            "renderThreadMs": g.render_thread_ms.and_then(valid_float).map(|x| round(x, 2)),
            "gpuMs": g.gpu_ms.and_then(valid_float).map(|x| round(x, 2)),
            "vramUsedMb": g.vram_used_mb,
            "vramBudgetMb": g.vram_budget_mb,
            "pingMs": g.ping_ms.and_then(valid_float).map(|x| round(x, 1)),
            "packetLossPercent": g.packet_loss_percent.and_then(valid_float).map(|x| round(x, 2)),
            "serverFps": g.server_fps.and_then(valid_float).map(|x| round(x, 1)),
            "shardName": g.shard_name,
        }
    }));
    envelope(&snap.game_meta, stale_ms, data.unwrap_or(Value::Null))
}
