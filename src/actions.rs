use serde::Serialize;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::proto as pb;
use crate::state::Snapshot;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionRisk {
    Safe,
    Context,
    Dangerous,
    Toggle,
}

#[derive(Debug, Clone, Serialize)]
pub struct PolicyDecision {
    pub allowed: bool,
    pub risk: ActionRisk,
    pub requires_confirmation: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActionResult {
    pub status: String,
    pub message: String,
    pub risk: Option<ActionRisk>,
    pub requires_confirmation: bool,
    pub verified: Option<bool>,
}

pub trait ActionExecutor: Send + Sync {
    fn trigger(
        &self,
        action_name: String,
        hold_ms: Option<u32>,
    ) -> impl std::future::Future<Output = Result<pb::TriggerGameActionResponse, String>> + Send;
}

pub struct ActionManager<E: ActionExecutor> {
    executor: E,
    registry: HashMap<String, pb::TriggerableAction>,
    last_action: Option<Instant>,
    min_interval: Duration,
    allow_dangerous: bool,
}

impl<E: ActionExecutor> ActionManager<E> {
    pub fn new(executor: E, allow_dangerous: bool) -> Self {
        Self {
            executor,
            registry: HashMap::new(),
            last_action: None,
            min_interval: Duration::from_millis(500),
            allow_dangerous,
        }
    }

    pub fn update_registry(&mut self, actions: Vec<pb::TriggerableAction>) {
        self.registry = actions
            .into_iter()
            .map(|a| (a.action_name.clone(), a))
            .collect();
    }

    pub fn list(&self, category: Option<&str>) -> Vec<&pb::TriggerableAction> {
        let mut items: Vec<_> = self
            .registry
            .values()
            .filter(|a| category.is_none_or(|c| a.category == c))
            .collect();
        items.sort_by(|a, b| {
            a.category
                .cmp(&b.category)
                .then(a.action_name.cmp(&b.action_name))
        });
        items
    }

    pub fn classify(&self, action_name: &str, snap: &Snapshot, stale_ms: i64) -> PolicyDecision {
        let Some(action) = self.registry.get(action_name) else {
            return PolicyDecision {
                allowed: false,
                risk: ActionRisk::Dangerous,
                requires_confirmation: false,
                reason: Some(format!(
                    "Action \"{action_name}\" is not in the current game action registry."
                )),
            };
        };
        let _ = action;

        if is_destructive(action_name) {
            return PolicyDecision {
                allowed: true,
                risk: ActionRisk::Dangerous,
                requires_confirmation: !self.allow_dangerous,
                reason: None,
            };
        }

        let is_toggle = action_name == "v_lights"
            || action_name.contains("_toggle")
            || action_name.starts_with("toggle_");
        if is_toggle {
            let lights_known = action_name == "v_lights"
                && snap.is_fresh("vehicle", crate::state::now_ms(), stale_ms)
                && snap
                    .vehicle
                    .as_ref()
                    .is_some_and(|v| v.lights_enabled.is_some());
            return PolicyDecision {
                allowed: true,
                risk: ActionRisk::Toggle,
                requires_confirmation: !lights_known,
                reason: if lights_known {
                    None
                } else {
                    Some("Toggle state cannot be verified from fresh telemetry; prefer an explicit *_on or *_off action.".into())
                },
            };
        }

        if is_safe(action_name) {
            return PolicyDecision {
                allowed: true,
                risk: ActionRisk::Safe,
                requires_confirmation: false,
                reason: None,
            };
        }

        if action_name.starts_with("v_") {
            if !snap.is_fresh("vehicle", crate::state::now_ms(), stale_ms) || snap.vehicle.is_none()
            {
                return PolicyDecision {
                    allowed: false,
                    risk: ActionRisk::Context,
                    requires_confirmation: false,
                    reason: Some(format!(
                        "Cannot trigger \"{action_name}\" while vehicle telemetry is unavailable or stale."
                    )),
                };
            }
            return PolicyDecision {
                allowed: true,
                risk: ActionRisk::Context,
                requires_confirmation: false,
                reason: None,
            };
        }

        PolicyDecision {
            allowed: true,
            risk: ActionRisk::Context,
            requires_confirmation: true,
            reason: None,
        }
    }

    pub async fn execute(
        &mut self,
        action_name: &str,
        hold_ms: Option<u32>,
        confirmed: bool,
        snap: &Snapshot,
        stale_ms: i64,
    ) -> ActionResult {
        let action = self.registry.get(action_name);
        let decision = self.classify(action_name, snap, stale_ms);

        if !decision.allowed {
            return ActionResult {
                status: "BLOCKED".into(),
                message: decision.reason.unwrap_or_else(|| "Action blocked".into()),
                risk: Some(decision.risk),
                requires_confirmation: false,
                verified: None,
            };
        }
        if let Some(ms) = hold_ms {
            if !action.is_some_and(|a| a.holdable) {
                return ActionResult {
                    status: "TRIGGER_GAME_ACTION_STATUS_HOLD_NOT_ALLOWED".into(),
                    message: format!("Action \"{action_name}\" is not holdable; omit hold_ms."),
                    risk: Some(decision.risk),
                    requires_confirmation: false,
                    verified: None,
                };
            }
            let _ = ms;
        }
        if decision.requires_confirmation && !confirmed {
            return ActionResult {
                status: "CONFIRMATION_REQUIRED".into(),
                message: decision.reason.unwrap_or_else(|| {
                    format!(
                        "\"{action_name}\" requires explicit user confirmation before execution."
                    )
                }),
                risk: Some(decision.risk),
                requires_confirmation: true,
                verified: None,
            };
        }

        if let Some(last) = self.last_action
            && last.elapsed() < self.min_interval
        {
            return ActionResult {
                status: "TRIGGER_GAME_ACTION_STATUS_RATE_LIMITED".into(),
                message:
                    "Action rate limit reached; wait briefly before triggering another action."
                        .into(),
                risk: Some(decision.risk),
                requires_confirmation: false,
                verified: None,
            };
        }
        self.last_action = Some(Instant::now());

        let before_lights = snap.vehicle.as_ref().and_then(|v| v.lights_enabled);
        match self
            .executor
            .trigger(action_name.to_string(), hold_ms)
            .await
        {
            Ok(resp) => {
                let status_name = pb::TriggerGameActionStatus::try_from(resp.status)
                    .map(|s| s.as_str_name().to_string())
                    .unwrap_or_else(|_| format!("UNKNOWN({})", resp.status));
                let mut verified = None;
                if resp.status == pb::TriggerGameActionStatus::Ok as i32 {
                    let expected = match action_name {
                        "v_lights_on" => Some(true),
                        "v_lights_off" => Some(false),
                        _ => None,
                    };
                    if let Some(exp) = expected {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        verified = Some(before_lights != Some(exp));
                    }
                }
                ActionResult {
                    status: status_name,
                    message: resp.message,
                    risk: Some(decision.risk),
                    requires_confirmation: false,
                    verified,
                }
            }
            Err(err) => ActionResult {
                status: "ERROR".into(),
                message: err,
                risk: Some(decision.risk),
                requires_confirmation: false,
                verified: None,
            },
        }
    }
}

fn is_destructive(name: &str) -> bool {
    const EXACT: &[&str] = &[
        "v_self_destruct",
        "v_eject",
        "v_emergency_exit",
        "v_power_set_off",
        "v_power_toggle",
        "v_open_all_doors",
        "v_toggle_all_doors",
        "v_unlock_all_doors",
        "v_unlock_all_ports",
    ];
    EXACT.contains(&name)
        || [
            "self_destruct",
            "eject",
            "emergency",
            "unlock",
            "open_all",
            "power_set_off",
            "power_toggle",
        ]
        .iter()
        .any(|pat| name.contains(pat))
}

fn is_safe(name: &str) -> bool {
    name == "v_lights_on"
        || name == "v_lights_off"
        || name == "mobiglas"
        || name == "v_starmap"
        || name == "toggle_flashlight"
        || name == "visor_wipe"
        || name.starts_with("emote_")
        || name == "v_invoke_ping"
        || name == "v_target_hail"
}
