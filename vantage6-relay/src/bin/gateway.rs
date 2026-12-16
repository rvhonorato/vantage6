use std::io::IsTerminal;
use std::path::PathBuf;

use clap::Parser;
use tracing_subscriber::EnvFilter;
use vantage6_relay::gateway::{self, Config};

/// n2n gateway v0: plain TCP, no authentication. Use it only in a lab.
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "/etc/n2n/gateway.json")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        // Colors broke the log search in the prototype lab
        .with_ansi(std::io::stdout().is_terminal())
        .init();

    let config = Config::load(&args.config)?;
    tracing::info!(relay = %config.relay, node_id = config.node_id, "gateway v0 (plain TCP, no authentication)");
    gateway::run(config).await
}
