use std::sync::Arc;

use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_util::sync::CancellationToken;

use crate::actions::{ActionManager, ActionResult};
use crate::client::{
    ChangeSender, GrpcExecutor, SharedActions, SharedDetector, SharedSnapshot, TelemetryRunner,
    inspect_game_log,
};
use crate::config::Config;
use crate::events::{EventDetector, StarCitizenEvent};
use crate::proto as pb;
use crate::state::Snapshot;

pub struct StarCitizenIntegration {
    pub config: Config,
    pub snapshot: SharedSnapshot,
    pub actions: SharedActions,
    pub detector: SharedDetector,
    pub events_tx: broadcast::Sender<StarCitizenEvent>,
    pub changes_tx: ChangeSender,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl StarCitizenIntegration {
    pub fn start(config: Config) -> Arc<Self> {
        let snapshot = Arc::new(RwLock::new(Snapshot {
            connection_state: "DISCONNECTED".into(),
            ..Snapshot::default()
        }));
        let mut detector = EventDetector::default();
        detector.hydrogen_low_units = config.hydrogen_low_units;
        detector.quantum_low_units = config.quantum_low_units;
        let detector = Arc::new(Mutex::new(detector));

        let (events_tx, _) = broadcast::channel(256);
        let (changes_tx, _) = broadcast::channel(512);
        let endpoint = format!("http://{}:{}", config.host, config.port);
        let executor = GrpcExecutor::new(endpoint, config.clone());
        let actions = Arc::new(Mutex::new(ActionManager::new(
            executor.clone(),
            config.allow_dangerous,
        )));

        let runner = TelemetryRunner::new(
            config.clone(),
            snapshot.clone(),
            actions.clone(),
            detector.clone(),
            events_tx.clone(),
            changes_tx.clone(),
            executor,
        );
        let cancel = CancellationToken::new();
        let task = runner.spawn(cancel.clone());

        Arc::new(Self {
            config,
            snapshot,
            actions,
            detector,
            events_tx,
            changes_tx,
            cancel,
            task,
        })
    }

    pub async fn trigger_action(
        &self,
        action_name: &str,
        hold_ms: Option<u32>,
        confirmed: bool,
    ) -> ActionResult {
        let snap = self.snapshot.read().await.clone();
        self.actions
            .lock()
            .await
            .execute(
                action_name,
                hold_ms,
                confirmed,
                &snap,
                self.config.stale_ms as i64,
            )
            .await
    }

    pub async fn list_actions(&self, category: Option<&str>) -> Vec<pb::TriggerableAction> {
        self.actions
            .lock()
            .await
            .list(category)
            .into_iter()
            .cloned()
            .collect()
    }

    pub async fn diagnostics(&self) -> crate::client::GameLogDiagnostics {
        inspect_game_log(self.config.game_log_path.as_deref()).await
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<StarCitizenEvent> {
        self.events_tx.subscribe()
    }

    pub async fn shutdown(&self) {
        self.cancel.cancel();
        self.snapshot.write().await.mark_all_stale();
        self.task.abort();
    }
}

impl Drop for StarCitizenIntegration {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}
