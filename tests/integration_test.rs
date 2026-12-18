#![allow(deprecated)] // Test both classic resources/subscribe and modern APIs
use std::pin::Pin;
use std::time::Duration;

use rmcp::{
    ServiceExt,
    model::{
        CallToolRequestParams, ReadResourceRequestParams, SubscribeRequestParams,
        UnsubscribeRequestParams,
    },
};
use starcitizen_mcp::{
    actions::ActionManager,
    config::Config,
    events::{EventDetector, StarCitizenEvent},
    integration::StarCitizenIntegration,
    proto::{
        self as pb,
        game_telemetry_service_server::{GameTelemetryService, GameTelemetryServiceServer},
    },
    server::StarCitizenMcp,
    state::{Snapshot, flight_status, now_ms, ship_status},
};
use tokio::sync::mpsc;
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Request, Response, Status};

#[test]
fn partial_frames_merge_and_respect_proto3_presence() {
    let mut snap = Snapshot::default();
    snap.apply_frame(
        &pb::TelemetryStreamResponse {
            header: Some(pb::FrameHeader {
                sequence: 1,
                game_time_unix_ms: 100,
            }),
            vehicle: Some(pb::VehicleFrame {
                state: Some(pb::VehicleState {
                    name: "MISC_Prospector".into(),
                    lights_enabled: true,
                    ..Default::default()
                }),
            }),
            ..Default::default()
        },
        1000,
    );

    snap.apply_frame(
        &pb::TelemetryStreamResponse {
            header: Some(pb::FrameHeader {
                sequence: 2,
                game_time_unix_ms: 200,
            }),
            vehicle: Some(pb::VehicleFrame {
                state: Some(pb::VehicleState {
                    flight: Some(pb::VehicleFlight {
                        state: Some(pb::VehicleFlightState {
                            is_landed: true,
                            gear: Some(pb::VehicleComponentDeploymentState::Deployed as i32),
                            vtol: None,
                            transformation: None,
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        },
        1100,
    );

    let vehicle = snap.vehicle.as_ref().unwrap();
    assert_eq!(vehicle.name.as_deref(), Some("MISC_Prospector"));
    assert_eq!(vehicle.lights_enabled, Some(true));
    assert_eq!(vehicle.gear, Some(3));
    assert_eq!(snap.last_sequence, Some(2));
}

#[test]
fn sentinel_altitude_is_unavailable_and_stale_sections_are_flagged() {
    let mut snap = Snapshot::default();
    let start = now_ms();
    snap.apply_frame(
        &pb::TelemetryStreamResponse {
            vehicle: Some(pb::VehicleFrame {
                state: Some(pb::VehicleState {
                    health: Some(1.0),
                    flight: Some(pb::VehicleFlight {
                        instruments: Some(pb::VehicleFlightInstruments {
                            altitude: Some(3.4028235e38),
                            speed: 42.0,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        },
        start,
    );

    let status = flight_status(&snap, 3000);
    assert_eq!(status["available"], true);
    assert_eq!(
        status["data"]["instruments"]["altitudeM"],
        serde_json::Value::Null
    );
    assert_eq!(status["data"]["instruments"]["speedMs"], 42.0);

    snap.refresh_staleness(start + 5000, 3000);
    let ship = ship_status(&snap, 3000);
    assert_eq!(ship["available"], false);
    assert_eq!(ship["stale"], true);
    assert_eq!(ship["reason"], "stale");
    assert_eq!(ship["data"]["hullPercent"], 100);
}

#[test]
fn warning_hysteresis_allows_critical_escalation() {
    let mut detector = EventDetector::new(Duration::from_secs(60));
    let mut snap = Snapshot::default();
    let mut events = Vec::new();

    for level in [0.3f32, 0.1, 0.35, 0.9] {
        let frame = pb::TelemetryStreamResponse {
            vehicle: Some(pb::VehicleFrame {
                state: Some(pb::VehicleState {
                    shields: Some(pb::VehicleShields {
                        level,
                        faces: vec![],
                    }),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        };
        snap.apply_frame(&frame, 1000);
        events.extend(detector.on_frame(&frame, &snap, 1000));
    }

    let shield_levels: Vec<&str> = events
        .iter()
        .filter_map(|e| match e {
            StarCitizenEvent::ShieldWarning { level, .. } => Some(level.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(shield_levels, vec!["low", "critical", "recovered"]);
}

struct MockExecutor;

impl starcitizen_mcp::actions::ActionExecutor for MockExecutor {
    async fn trigger(
        &self,
        _name: String,
        _hold: Option<u32>,
    ) -> Result<pb::TriggerGameActionResponse, String> {
        Ok(pb::TriggerGameActionResponse {
            status: pb::TriggerGameActionStatus::Ok as i32,
            message: "ok".into(),
        })
    }
}

#[tokio::test]
async fn action_policy_enforces_registry_holdable_and_confirmation() {
    let mut mgr = ActionManager::new(MockExecutor, false);
    mgr.update_registry(vec![
        pb::TriggerableAction {
            action_name: "v_lights_on".into(),
            category: "lights_controller".into(),
            holdable: false,
        },
        pb::TriggerableAction {
            action_name: "v_self_destruct".into(),
            category: "spaceship_general".into(),
            holdable: false,
        },
        pb::TriggerableAction {
            action_name: "v_invoke_ping".into(),
            category: "spaceship_radar".into(),
            holdable: true,
        },
    ]);
    let snap = Snapshot {
        connection_state: "STREAMING".into(),
        ..Snapshot::default()
    };

    assert!(!mgr.classify("v_unknown", &snap, 3000).allowed);
    assert!(
        !mgr.classify("v_lights_on", &snap, 3000)
            .requires_confirmation
    );
    assert!(
        mgr.classify("v_self_destruct", &snap, 3000)
            .requires_confirmation
    );

    let hold_err = mgr
        .execute("v_lights_on", Some(500), false, &snap, 3000)
        .await;
    assert_eq!(
        hold_err.status,
        "TRIGGER_GAME_ACTION_STATUS_HOLD_NOT_ALLOWED"
    );

    let blocked = mgr
        .execute("v_self_destruct", None, false, &snap, 3000)
        .await;
    assert_eq!(blocked.status, "CONFIRMATION_REQUIRED");
}

struct MockScServer {
    rx: tokio::sync::Mutex<Option<mpsc::Receiver<Result<pb::TelemetryStreamResponse, Status>>>>,
}

#[tonic::async_trait]
impl GameTelemetryService for MockScServer {
    async fn list_triggerable_actions(
        &self,
        _req: Request<pb::ListTriggerableActionsRequest>,
    ) -> Result<Response<pb::ListTriggerableActionsResponse>, Status> {
        Ok(Response::new(pb::ListTriggerableActionsResponse {
            actions: vec![pb::TriggerableAction {
                action_name: "v_lights_on".into(),
                category: "lights_controller".into(),
                holdable: false,
            }],
        }))
    }

    async fn trigger_game_action(
        &self,
        req: Request<pb::TriggerGameActionRequest>,
    ) -> Result<Response<pb::TriggerGameActionResponse>, Status> {
        Ok(Response::new(pb::TriggerGameActionResponse {
            status: pb::TriggerGameActionStatus::Ok as i32,
            message: format!("accepted {}", req.into_inner().action_name),
        }))
    }

    type TelemetryStreamStream =
        Pin<Box<dyn Stream<Item = Result<pb::TelemetryStreamResponse, Status>> + Send>>;

    async fn telemetry_stream(
        &self,
        _req: Request<pb::TelemetryStreamRequest>,
    ) -> Result<Response<Self::TelemetryStreamStream>, Status> {
        let rx = self
            .rx
            .lock()
            .await
            .take()
            .unwrap_or_else(|| mpsc::channel(1).1);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tokio::test]
async fn grpc_client_and_mcp_server_end_to_end() {
    let (tx, rx) = mpsc::channel(8);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tonic::transport::Server::builder()
        .add_service(GameTelemetryServiceServer::new(MockScServer {
            rx: tokio::sync::Mutex::new(Some(rx)),
        }))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener));
    let server_handle = tokio::spawn(server);

    let config = Config {
        host: "127.0.0.1".into(),
        port,
        stale_ms: 500,
        ..Config::default()
    };
    let integration = StarCitizenIntegration::start(config);

    tx.send(Ok(pb::TelemetryStreamResponse {
        header: Some(pb::FrameHeader {
            sequence: 42,
            game_time_unix_ms: 123,
        }),
        vehicle: Some(pb::VehicleFrame {
            state: Some(pb::VehicleState {
                name: "ANVL_Hornet_F7C".into(),
                health: Some(0.9),
                ..Default::default()
            }),
        }),
        actor: Some(pb::ActorFrame {
            vitals: Some(pb::ActorVitals {
                health: Some(pb::Gauge {
                    current: 100.0,
                    max: 100.0,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }))
    .await
    .unwrap();

    // Connect a real MCP client to the StarCitizenMcp server over an in-memory duplex stream.
    let (mcp, _collector) = StarCitizenMcp::new(integration.clone());
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let _server_task =
        tokio::spawn(async move { mcp.serve(server_io).await.unwrap().waiting().await });
    let client = ().serve(client_io).await.unwrap();

    // Wait for telemetry frames to arrive through the tonic client.
    let mut attempts = 0;
    loop {
        let tools = client.peer().list_tools(Default::default()).await.unwrap();
        assert!(tools.tools.len() >= 12);
        let res = client
            .peer()
            .call_tool(CallToolRequestParams::new("get_ship_status"))
            .await
            .unwrap();
        let json = res.structured_content.unwrap();
        if json["available"] == true {
            assert_eq!(json["data"]["name"], "ANVL_Hornet_F7C");
            assert_eq!(json["data"]["hullPercent"], 90);
            break;
        }
        attempts += 1;
        assert!(attempts < 50, "timed out waiting for telemetry stream");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let actions_res = client
        .peer()
        .call_tool(CallToolRequestParams::new("list_game_actions"))
        .await
        .unwrap();
    assert_eq!(actions_res.structured_content.unwrap()["count"], 1);

    let trigger_res = client
        .peer()
        .call_tool(
            CallToolRequestParams::new("trigger_game_action").with_arguments(
                serde_json::from_value(serde_json::json!({ "action_name": "v_lights_on" }))
                    .unwrap(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        trigger_res.structured_content.unwrap()["status"],
        "TRIGGER_GAME_ACTION_STATUS_OK"
    );

    let tools_list = client.peer().list_tools(Default::default()).await.unwrap();
    assert!(
        tools_list
            .tools
            .iter()
            .any(|t| t.name == "get_quantum_status")
    );

    client.cancel().await.unwrap();
    integration.shutdown().await;
    server_handle.abort();
}

#[derive(Clone)]
struct TestClientHandler {
    updates_tx: mpsc::UnboundedSender<String>,
}

impl rmcp::ClientHandler for TestClientHandler {
    fn on_resource_updated(
        &self,
        params: rmcp::model::ResourceUpdatedNotificationParam,
        _context: rmcp::service::NotificationContext<rmcp::RoleClient>,
    ) -> impl std::future::Future<Output = ()> + Send + '_ {
        let _ = self.updates_tx.send(params.uri);
        std::future::ready(())
    }
}

#[tokio::test]
async fn mcp_resource_subscription_delivers_update_notifications() {
    let (tx, rx) = mpsc::channel(8);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tonic::transport::Server::builder()
        .add_service(GameTelemetryServiceServer::new(MockScServer {
            rx: tokio::sync::Mutex::new(Some(rx)),
        }))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener));
    let server_handle = tokio::spawn(server);

    let config = Config {
        host: "127.0.0.1".into(),
        port,
        stale_ms: 500,
        ..Config::default()
    };
    let integration = StarCitizenIntegration::start(config);
    let (mcp, _collector) = StarCitizenMcp::new(integration.clone());
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let _server_task =
        tokio::spawn(async move { mcp.serve(server_io).await.unwrap().waiting().await });

    let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
    let client = TestClientHandler { updates_tx }
        .serve(client_io)
        .await
        .unwrap();

    // Wait until the gRPC client is connected before subscribing.
    for _ in 0..50 {
        let list = client
            .peer()
            .list_resources(Default::default())
            .await
            .unwrap();
        if list.resources.iter().any(|r| r.uri == "starcitizen://ship") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    client
        .peer()
        .subscribe(SubscribeRequestParams::new("starcitizen://ship"))
        .await
        .unwrap();

    // Wait for the stream to be live, then push a vehicle update.
    for _ in 0..50 {
        let diag = client
            .peer()
            .call_tool(CallToolRequestParams::new("get_telemetry_diagnostics"))
            .await
            .unwrap();
        if diag.structured_content.unwrap()["connectionState"] == "STREAMING" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    tx.send(Ok(pb::TelemetryStreamResponse {
        vehicle: Some(pb::VehicleFrame {
            state: Some(pb::VehicleState {
                name: "RSI_Constellation".into(),
                health: Some(0.75),
                ..Default::default()
            }),
        }),
        ..Default::default()
    }))
    .await
    .unwrap();

    let notified = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let uri = updates_rx.recv().await.expect("update channel closed");
            if uri == "starcitizen://ship" {
                break uri;
            }
        }
    })
    .await
    .expect("timed out waiting for resources/updated notification");
    assert_eq!(notified, "starcitizen://ship");

    let read = client
        .peer()
        .read_resource(ReadResourceRequestParams::new("starcitizen://ship"))
        .await
        .unwrap();
    let rmcp::model::ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else {
        panic!("expected text resource contents");
    };
    let value: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(value["available"], true);
    assert_eq!(value["data"]["name"], "RSI_Constellation");
    assert_eq!(value["data"]["hullPercent"], 75);

    client
        .peer()
        .unsubscribe(UnsubscribeRequestParams::new("starcitizen://ship"))
        .await
        .unwrap();
    client.cancel().await.unwrap();
    integration.shutdown().await;
    server_handle.abort();
}

#[test]
fn parses_telemetry_passphrase_from_profile_attributes() {
    let xml = r#"<Attributes Version="35">
      <Attr name="GameTelemetryEnabled" value="1"/>
      <Attr name="GameTelemetryPassphrase" value="rapid-plume-bear"/>
    </Attributes>"#;
    assert_eq!(
        starcitizen_mcp::client::parse_attribute(xml, "GameTelemetryPassphrase").as_deref(),
        Some("rapid-plume-bear")
    );
    assert_eq!(
        starcitizen_mcp::client::parse_attribute(r#"<Attr name="GameTelemetryPassphrase" value=""/>"#, "GameTelemetryPassphrase"),
        None
    );
}

#[test]
fn detects_most_recently_active_channel_in_documents() {
    let tmp = std::env::temp_dir().join(format!("sc-docs-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let ptu = tmp.join("Star Citizen/PTU");
    let live = tmp.join("Star Citizen/LIVE");
    std::fs::create_dir_all(&ptu).unwrap();
    std::fs::create_dir_all(&live).unwrap();
    std::fs::write(live.join("Game.log"), "old").unwrap();
    std::thread::sleep(Duration::from_millis(20));
    std::fs::write(ptu.join("Game.log"), "new").unwrap();

    let detected = starcitizen_mcp::config::detect_channel_in(&tmp).unwrap();
    assert_eq!(detected, ptu);

    std::fs::write(live.join("Game.log"), "newest").unwrap();
    let detected = starcitizen_mcp::config::detect_channel_in(&tmp).unwrap();
    assert_eq!(detected, live);
    let _ = std::fs::remove_dir_all(&tmp);
}
