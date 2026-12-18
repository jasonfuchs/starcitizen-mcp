pub mod actions;
pub mod client;
pub mod config;
pub mod events;
pub mod integration;
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/sc.game.telemetry.v1.rs"));
}
pub mod resources;
pub mod server;
pub mod state;
