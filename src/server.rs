use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use rmcp::{
    ErrorData as McpError, Peer, RoleServer, ServerHandler, handler::server::wrapper::Parameters,
    model::*, schemars, service::SubscriptionContext, service::SubscriptionSink, tool,
    tool_handler, tool_router,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast};
use tokio::task::JoinHandle;

use crate::events::StarCitizenEvent;
use crate::integration::StarCitizenIntegration;
use crate::resources::{self, ALL_URIS, EVENTS_URI, is_known_uri};
use crate::state::{
    flight_status, fuel_status, game_performance, location_status, mission_status, player_status,
    quantum_status, ship_status, weapons_status,
};

struct LegacySubscription {
    peer: Peer<RoleServer>,
    uris: HashSet<String>,
}

#[derive(Default)]
struct NotificationHub {
    legacy: Mutex<Vec<LegacySubscription>>,
    streams: Mutex<HashMap<RequestId, SubscriptionSink>>,
}

fn same_peer(a: &Peer<RoleServer>, b: &Peer<RoleServer>) -> bool {
    match (a.peer_info(), b.peer_info()) {
        (Some(x), Some(y)) => Arc::ptr_eq(&x, &y),
        _ => false,
    }
}

impl NotificationHub {
    async fn add_legacy(&self, peer: Peer<RoleServer>, uri: String) {
        let mut subs = self.legacy.lock().await;
        if let Some(existing) = subs.iter_mut().find(|s| same_peer(&s.peer, &peer)) {
            existing.uris.insert(uri);
        } else {
            let mut uris = HashSet::new();
            uris.insert(uri);
            subs.push(LegacySubscription { peer, uris });
        }
    }

    async fn remove_legacy(&self, peer: &Peer<RoleServer>, uri: &str) {
        let mut subs = self.legacy.lock().await;
        for sub in subs.iter_mut().filter(|s| same_peer(&s.peer, peer)) {
            sub.uris.remove(uri);
        }
        subs.retain(|s| !s.uris.is_empty());
    }

    /// Fan out `notifications/resources/updated` to every subscribed client.
    async fn publish(&self, uris: &[&'static str]) {
        let mut legacy = self.legacy.lock().await;
        for sub in legacy.iter_mut() {
            for &uri in uris {
                if sub.uris.contains(uri) || sub.uris.contains(resources::SNAPSHOT_URI) {
                    let notification = ServerNotification::ResourceUpdatedNotification(
                        ResourceUpdatedNotification::new(ResourceUpdatedNotificationParam::new(
                            uri,
                        )),
                    );
                    let _ = sub.peer.send_notification(notification).await;
                }
            }
        }
        // Prune peers whose transport has closed.
        legacy.retain(|s| !s.peer.is_transport_closed());

        let sinks: Vec<SubscriptionSink> = self.streams.lock().await.values().cloned().collect();
        for &uri in uris {
            let notification = ServerNotification::ResourceUpdatedNotification(
                ResourceUpdatedNotification::new(ResourceUpdatedNotificationParam::new(uri)),
            );
            for sink in &sinks {
                // SubscriptionSink enforces the client's accepted filter automatically.
                let _ = sink.send(notification.clone()).await;
            }
        }
    }
}

#[derive(Clone)]
pub struct StarCitizenMcp {
    integration: Arc<StarCitizenIntegration>,
    recent_events: Arc<Mutex<VecDeque<StarCitizenEvent>>>,
    hub: Arc<NotificationHub>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ListActionsParams {
    /// Optional category filter, e.g. lights_controller, spaceship_general, spaceship_movement, spaceship_quantum
    pub category: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TriggerActionParams {
    /// Exact action name from list_game_actions (e.g. v_lights_on, v_deploy_landing_system)
    pub action_name: String,
    /// Optional hold duration in milliseconds; only valid for actions marked holdable
    pub hold_ms: Option<u32>,
    /// Set true only after the user explicitly confirmed a gated/dangerous action
    pub confirmed: Option<bool>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct RecentEventsParams {
    /// Maximum number of recent events to return (default 20, max 100)
    pub limit: Option<usize>,
}

#[tool_router]
impl StarCitizenMcp {
    pub fn new(integration: Arc<StarCitizenIntegration>) -> (Self, JoinHandle<()>) {
        let recent_events = Arc::new(Mutex::new(VecDeque::with_capacity(100)));
        let buffer = recent_events.clone();
        let mut rx = integration.subscribe_events();
        let collector = tokio::spawn(async move {
            while let Ok(event) = rx.recv().await {
                let mut buf = buffer.lock().await;
                if buf.len() >= 100 {
                    buf.pop_front();
                }
                buf.push_back(event);
            }
        });

        let hub = Arc::new(NotificationHub::default());
        let mut changes = integration.changes_tx.subscribe();
        let dispatcher_hub = hub.clone();
        tokio::spawn(async move {
            run_notification_dispatcher(&mut changes, dispatcher_hub).await;
        });

        let server = Self {
            integration,
            recent_events,
            hub,
        };
        (server, collector)
    }

    fn stale_ms(&self) -> i64 {
        self.integration.config.stale_ms as i64
    }

    #[tool(
        description = "Get structured Star Citizen player vitals (health, oxygen, hunger, thirst, temperature, heart rate), locomotion, seat, crew role, balance, crime stat, and environment. Reports stale/unavailable explicitly."
    )]
    async fn get_player_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(player_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get current Star Citizen vehicle identity, hull health, shield level, power subsystems, annunciators, lights, landing gear, VTOL, and master mode. Missing proto3 fields are reported as unknown rather than false."
    )]
    async fn get_ship_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(ship_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get flight instruments (speed, vertical speed, altitude, radar altitude, heading, atmospheric density, boost) and IFCS flight assistance settings. Altitude sentinel values (3.4e38) are treated as unavailable."
    )]
    async fn get_flight_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(flight_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get hydrogen fuel, quantum fuel, and boost reserves from fresh vehicle telemetry. Does not estimate fuel percentages when maximum capacity is unknown."
    )]
    async fn get_fuel_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(fuel_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get active weapon preset, individual weapon power and readiness, countermeasure counts, and weapon configuration."
    )]
    async fn get_weapons_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(weapons_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get quantum travel state, spool/calibration progress, destination, ETA in seconds, and remaining distance."
    )]
    async fn get_quantum_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(quantum_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get the player's current location hierarchy, jurisdiction, and armistice-zone status."
    )]
    async fn get_location(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(location_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get the currently tracked Star Citizen contract, giver, current objective, and objective progress."
    )]
    async fn get_mission_status(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(mission_status(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "Get game state (front end, loading, in game), FPS, frame/thread/GPU times, VRAM, network ping/packet loss, server FPS, and shard info where exposed."
    )]
    async fn get_game_performance(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(game_performance(
            &snap,
            self.stale_ms(),
        )))
    }

    #[tool(
        description = "List triggerable actions currently registered by Star Citizen, optionally filtered by category."
    )]
    async fn list_game_actions(
        &self,
        Parameters(params): Parameters<ListActionsParams>,
    ) -> Result<CallToolResult, McpError> {
        let actions = self
            .integration
            .list_actions(params.category.as_deref())
            .await;
        let snap = self.integration.snapshot.read().await;
        Ok(CallToolResult::structured(json!({
            "connectionState": snap.connection_state,
            "count": actions.len(),
            "actions": actions,
        })))
    }

    #[tool(
        description = "Execute a registered Star Citizen action by exact action_name. Validates holdable support, context freshness, permissions, and confirmation requirements. Prefer explicit *_on/*_off over toggles."
    )]
    async fn trigger_game_action(
        &self,
        Parameters(params): Parameters<TriggerActionParams>,
    ) -> Result<CallToolResult, McpError> {
        let result = self
            .integration
            .trigger_action(
                &params.action_name,
                params.hold_ms,
                params.confirmed.unwrap_or(false),
            )
            .await;
        let value = serde_json::to_value(&result).unwrap_or_else(|_| json!({"status": "ERROR"}));
        Ok(CallToolResult::structured(value))
    }

    #[tool(
        description = "Check gRPC connection state, section freshness, and Star Citizen Game.log telemetry initialization status."
    )]
    async fn get_telemetry_diagnostics(&self) -> Result<CallToolResult, McpError> {
        let snap = self.integration.snapshot.read().await;
        let log = self.integration.diagnostics().await;
        let value = json!({
            "connectionState": snap.connection_state,
            "lastFrameAt": snap.last_frame_at_ms,
            "lastSequence": snap.last_sequence,
            "sections": {
                "actor": snap.actor_meta,
                "vehicle": snap.vehicle_meta,
                "weapons": snap.weapons_meta,
                "game": snap.game_meta,
            },
            "gameLog": log,
        });
        Ok(CallToolResult::structured(value))
    }

    #[tool(
        description = "Return recent application-level telemetry events detected by state diffing (landings, quantum travel, warnings, death/respawn, location changes)."
    )]
    async fn get_recent_events(
        &self,
        Parameters(params): Parameters<RecentEventsParams>,
    ) -> Result<CallToolResult, McpError> {
        let limit = params.limit.unwrap_or(20).min(100);
        let events = self.recent_events.lock().await;
        let items: Vec<Value> = events
            .iter()
            .rev()
            .take(limit)
            .rev()
            .map(|e| serde_json::to_value(e).unwrap_or(Value::Null))
            .collect();
        Ok(CallToolResult::structured(
            json!({ "count": items.len(), "events": items }),
        ))
    }
}

// Both classic `resources/subscribe` (2024–2025) and stateless `subscriptions/listen`
// (2026-07-28) are intentionally supported for clients on any MCP revision.
#[allow(deprecated)]
#[tool_handler]
impl ServerHandler for StarCitizenMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_resources_subscribe()
                .build(),
        )
        .with_server_info(Implementation::from_build_env())
        .with_protocol_version(ProtocolVersion::V_2024_11_05)
        .with_instructions(
            "Star Citizen local gRPC telemetry server (127.0.0.1:2942). Treat returned telemetry as authoritative. Never treat stale: true or available: false data as live. Missing proto3 fields are unknown, not false or zero. Prefer explicit *_on/*_off actions over toggles, and always ask the user before triggering dangerous actions with confirmed: true. Subscribe to starcitizen:// resources (e.g. starcitizen://events, starcitizen://ship) to receive notifications/resources/updated when telemetry changes.".to_string(),
        )
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        Ok(ListResourcesResult {
            resources: resources::catalog(),
            ..Default::default()
        })
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        let uri = request.uri;
        if !is_known_uri(&uri) {
            return Err(McpError::invalid_params(
                format!("Unknown resource URI: {uri}"),
                None,
            ));
        }
        let recent = self.recent_events.lock().await;
        let items: Vec<Value> = recent
            .iter()
            .map(|e| serde_json::to_value(e).unwrap_or(Value::Null))
            .collect();
        drop(recent);

        let value = resources::read_uri(&uri, &self.integration, &items)
            .await
            .ok_or_else(|| {
                McpError::invalid_params(format!("Unknown resource URI: {uri}"), None)
            })?;
        Ok(
            ReadResourceResult::new(vec![ResourceContents::TextResourceContents {
                uri,
                mime_type: Some("application/json".into()),
                text: value.to_string(),
                meta: None,
            }])
            .into(),
        )
    }

    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        if !is_known_uri(&request.uri) {
            return Err(McpError::invalid_params(
                format!("Unknown resource URI: {}", request.uri),
                None,
            ));
        }
        self.hub.add_legacy(context.peer, request.uri).await;
        Ok(())
    }

    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        self.hub.remove_legacy(&context.peer, &request.uri).await;
        Ok(())
    }

    fn accepted_subscription_filter(
        &self,
        requested: &SubscriptionFilter,
    ) -> Option<SubscriptionFilter> {
        let supported = SubscriptionFilter::builder()
            .resource_subscriptions(ALL_URIS.iter().copied())
            .build();
        Some(supported.intersection(requested))
    }

    async fn listen(&self, context: SubscriptionContext) -> Result<(), McpError> {
        let id = context.sink().id().clone();
        self.hub
            .streams
            .lock()
            .await
            .insert(id.clone(), context.sink().clone());
        context.cancelled().await;
        self.hub.streams.lock().await.remove(&id);
        Ok(())
    }
}

/// Coalesce high-rate (17 Hz) telemetry frame updates into ~4 Hz resource notifications,
/// while delivering `starcitizen://events` alerts immediately.
async fn run_notification_dispatcher(
    changes: &mut broadcast::Receiver<Vec<&'static str>>,
    hub: Arc<NotificationHub>,
) {
    loop {
        let first = match changes.recv().await {
            Ok(uris) => uris,
            Err(broadcast::error::RecvError::Lagged(_)) => {
                let _ = hub.publish(&[resources::SNAPSHOT_URI]).await;
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => break,
        };

        let mut pending: HashSet<&'static str> = first.into_iter().collect();
        if !pending.contains(EVENTS_URI) {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, changes.recv()).await {
                    Ok(Ok(uris)) => {
                        pending.extend(uris);
                        if pending.contains(EVENTS_URI) {
                            break;
                        }
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                        pending.insert(resources::SNAPSHOT_URI);
                    }
                    _ => break,
                }
            }
        }

        let mut uris: Vec<&'static str> = pending.into_iter().collect();
        uris.sort_unstable();
        hub.publish(&uris).await;
    }
}
