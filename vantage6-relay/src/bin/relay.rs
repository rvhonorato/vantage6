use std::io::IsTerminal;
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use vantage6_relay::relay::Relay;

/// n2n relay v0: plain TCP, no authentication. Use it only in a lab.
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "0.0.0.0:7700")]
    listen: SocketAddr,
    /// Seconds that a dial waits for the peer to accept
    #[arg(long, default_value_t = 10)]
    pending_timeout: u64,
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

    let listener = TcpListener::bind(args.listen).await?;
    tracing::info!(addr = %listener.local_addr()?, "relay v0 (plain TCP, no authentication)");
    Relay::new(Duration::from_secs(args.pending_timeout))
        .serve(listener)
        .await?;
    Ok(())
}
