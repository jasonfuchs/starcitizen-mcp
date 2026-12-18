use anyhow::Result;
use rmcp::{ServiceExt, transport::stdio};
use starcitizen_mcp::{
    config::Config, integration::StarCitizenIntegration, server::StarCitizenMcp,
};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    // Stdout carries MCP JSON-RPC frames; all logs MUST go to stderr.
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive(tracing::Level::INFO.into()))
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();

    let config = Config::default();
    tracing::info!(
        "Starting starcitizen-mcp (target {}:{})",
        config.host,
        config.port
    );

    let integration = StarCitizenIntegration::start(config);
    let (server, collector) = StarCitizenMcp::new(integration.clone());

    let service = server.serve(stdio()).await.inspect_err(|e| {
        tracing::error!("MCP serving error: {e:?}");
    })?;

    service.waiting().await?;
    integration.shutdown().await;
    collector.abort();
    Ok(())
}
