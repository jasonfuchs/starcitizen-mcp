use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Endpoint};

use crate::actions::{ActionExecutor, ActionManager};
use crate::config::Config;
use crate::events::{EventDetector, StarCitizenEvent};
use crate::proto as pb;
use crate::proto::game_telemetry_service_client::GameTelemetryServiceClient;
use crate::state::{Snapshot, now_ms};

pub type SharedSnapshot = Arc<RwLock<Snapshot>>;
pub type SharedActions = Arc<Mutex<ActionManager<GrpcExecutor>>>;
pub type SharedDetector = Arc<Mutex<EventDetector>>;

#[derive(Clone)]
pub struct GrpcExecutor {
    channel: Arc<RwLock<Option<Channel>>>,
    endpoint: String,
}

impl GrpcExecutor {
    pub fn new(endpoint: String) -> Self {
        Self {
            channel: Arc::new(RwLock::new(None)),
            endpoint,
        }
    }

    pub async fn client(&self) -> Result<GameTelemetryServiceClient<Channel>, String> {
        let channel = match self.channel.read().await.clone() {
            Some(ch) => ch,
            None => Channel::from_shared(self.endpoint.clone())
                .map_err(|e| e.to_string())?
                .connect_timeout(Duration::from_secs(3))
                .connect()
                .await
                .map_err(|e| e.to_string())?,
        };
        Ok(GameTelemetryServiceClient::new(channel))
    }
}

impl ActionExecutor for GrpcExecutor {
    async fn trigger(
        &self,
        action_name: String,
        hold_ms: Option<u32>,
    ) -> Result<pb::TriggerGameActionResponse, String> {
        let mut client = self.client().await?;
        let response = client
            .trigger_game_action(pb::TriggerGameActionRequest {
                action_name,
                hold_ms,
            })
            .await
            .map_err(|e| e.to_string())?;
        Ok(response.into_inner())
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GameLogDiagnostics {
    pub telemetry_config_enabled: bool,
    pub service_registered: bool,
    pub player_initialized: bool,
}

pub async fn inspect_game_log(path: Option<&std::path::Path>) -> GameLogDiagnostics {
    let mut diag = GameLogDiagnostics {
        telemetry_config_enabled: false,
        service_registered: false,
        player_initialized: false,
    };
    let Some(path) = path else { return diag };
    if let Ok(content) = tokio::fs::read_to_string(path).await {
        diag.telemetry_config_enabled = content.contains("server.game.telemetry.enabled=true");
        diag.service_registered =
            content.contains("Service 'sc.game.telemetry.v1.GameTelemetryService' registered");
        diag.player_initialized =
            content.contains("<Initializing Game Telemetry> Initializing game telemetry component");
    }
    diag
}

/// Broadcast channel of resource URIs whose backing telemetry changed.
pub type ChangeSender = broadcast::Sender<Vec<&'static str>>;

pub struct TelemetryRunner {
    config: Config,
    snapshot: SharedSnapshot,
    actions: SharedActions,
    detector: SharedDetector,
    events_tx: broadcast::Sender<StarCitizenEvent>,
    changes_tx: ChangeSender,
    executor: GrpcExecutor,
}

impl TelemetryRunner {
    pub fn new(
        config: Config,
        snapshot: SharedSnapshot,
        actions: SharedActions,
        detector: SharedDetector,
        events_tx: broadcast::Sender<StarCitizenEvent>,
        changes_tx: ChangeSender,
        executor: GrpcExecutor,
    ) -> Self {
        Self {
            config,
            snapshot,
            actions,
            detector,
            events_tx,
            changes_tx,
            executor,
        }
    }

    pub fn spawn(self, cancel: CancellationToken) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            self.run(cancel).await;
        })
    }

    async fn run(self, cancel: CancellationToken) {
        let mut attempt = 0u32;
        loop {
            if cancel.is_cancelled() {
                break;
            }
            let state = if attempt == 0 {
                "CONNECTING"
            } else {
                "RECONNECTING"
            };
            self.set_state(state).await;

            match self.connect_and_stream(&cancel).await {
                Ok(()) => {
                    if cancel.is_cancelled() {
                        break;
                    }
                    attempt = 0;
                }
                Err(err) => {
                    tracing::debug!("gRPC connection ended: {err}");
                }
            }

            self.executor.channel.write().await.take();
            self.snapshot.write().await.mark_all_stale();
            if cancel.is_cancelled() {
                break;
            }

            let backoff_ms = (self.config.base_backoff_ms * 2u64.pow(attempt.min(4)))
                .min(self.config.max_backoff_ms);
            attempt = attempt.saturating_add(1);
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
        }
        self.set_state("DISCONNECTED").await;
    }

    async fn connect_and_stream(&self, cancel: &CancellationToken) -> Result<(), String> {
        let endpoint = format!("http://{}:{}", self.config.host, self.config.port);
        let channel = Endpoint::from_shared(endpoint)
            .map_err(|e| e.to_string())?
            .connect_timeout(Duration::from_secs(3))
            .connect()
            .await
            .map_err(|e| e.to_string())?;

        *self.executor.channel.write().await = Some(channel.clone());
        self.set_state("CONNECTED").await;

        let mut client = GameTelemetryServiceClient::new(channel);

        // Dynamically rebuild the action registry on every (re)connection.
        let actions = client
            .list_triggerable_actions(pb::ListTriggerableActionsRequest {})
            .await
            .map_err(|e| e.to_string())?
            .into_inner()
            .actions;
        self.actions.lock().await.update_registry(actions);
        self.set_state("WAITING_FOR_PLAYER").await;

        let mut stream = client
            .telemetry_stream(pb::TelemetryStreamRequest {})
            .await
            .map_err(|e| e.to_string())?
            .into_inner();

        let mut received_any = false;
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                item = stream.message() => {
                    match item {
                        Ok(Some(frame)) => {
                            if !received_any {
                                received_any = true;
                                self.set_state("STREAMING").await;
                            }
                            let mut snap = self.snapshot.write().await;
                            snap.apply_frame(&frame, now_ms());
                            let mut detector = self.detector.lock().await;
                            let events = detector.on_frame(&frame, &snap, now_ms());
                            drop(snap);
                            drop(detector);

                            let uris = crate::resources::uris_for_sections(
                                frame.actor.is_some(),
                                frame.vehicle.is_some(),
                                frame.weapons.is_some(),
                                frame.game.is_some(),
                            );
                            if uris.len() > 1 {
                                let _ = self.changes_tx.send(uris);
                            }
                            if !events.is_empty() {
                                let _ = self.changes_tx.send(vec![crate::resources::EVENTS_URI]);
                            }
                            for evt in events {
                                let _ = self.events_tx.send(evt);
                            }
                        }
                        Ok(None) => return Ok(()),
                        Err(status) => return Err(status.to_string()),
                    }
                }
            }
        }
    }

    async fn set_state(&self, state: &str) {
        let mut snap = self.snapshot.write().await;
        snap.connection_state = state.to_string();
        if matches!(state, "RECONNECTING" | "DISCONNECTED" | "UNAVAILABLE") {
            snap.mark_all_stale();
        }
        tracing::info!("Connection state: {state}");
    }
}
