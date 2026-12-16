use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;
use tokio::io::copy_bidirectional_with_sizes;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{info, warn};

use crate::frame::{read_msg, write_msg};
use crate::msg::{Hello, Incoming, JobId, NodeId, Reply, StreamId};
use crate::relay::COPY_BUF;

const RETRY: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// `host:port` of the relay
    pub relay: String,
    pub node_id: NodeId,
    pub jobs: Vec<Job>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub job_id: JobId,
    #[serde(default)]
    pub expose: Vec<Expose>,
    #[serde(default)]
    pub forward: Vec<Forward>,
}

/// Offer a local service to the other nodes of the job.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expose {
    pub port: u16,
    /// `host:port` of the local service
    pub target: String,
}

/// Local port that leads to `port` on `peer_node`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Forward {
    pub listen: SocketAddr,
    pub peer_node: NodeId,
    pub port: u16,
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        let config: Self = serde_json::from_str(&text)
            .with_context(|| format!("bad config {}", path.display()))?;
        // The relay keeps only the last listen for a key, so two would replace each other
        let mut seen = HashSet::new();
        for job in &config.jobs {
            for expose in &job.expose {
                if !seen.insert((job.job_id, expose.port)) {
                    bail!("job {} exposes port {} twice", job.job_id, expose.port);
                }
            }
        }
        Ok(config)
    }
}

pub async fn run(config: Config) -> anyhow::Result<()> {
    let relay: Arc<str> = config.relay.into();
    let node_id = config.node_id;
    let mut tasks = JoinSet::new();
    for job in config.jobs {
        for expose in job.expose {
            tasks.spawn(run_expose(relay.clone(), job.job_id, node_id, expose));
        }
        for forward in job.forward {
            let listener = TcpListener::bind(forward.listen)
                .await
                .with_context(|| format!("cannot listen on {}", forward.listen))?;
            tasks.spawn(run_forward(
                relay.clone(),
                job.job_id,
                node_id,
                forward.peer_node,
                forward.port,
                listener,
            ));
        }
    }
    if tasks.is_empty() {
        // Every node runs a gateway, also a node with no jobs
        info!("no jobs, waiting");
        std::future::pending::<()>().await;
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    Ok(())
}

async fn run_expose(
    relay: Arc<str>,
    job_id: JobId,
    node_id: NodeId,
    expose: Expose,
) -> io::Result<()> {
    let target: Arc<str> = expose.target.into();
    let port = expose.port;
    let hello = Hello::Listen {
        job_id,
        node_id,
        port,
    };
    // Log a failure only when it changes, not on every retry
    let mut last: Option<String> = None;
    loop {
        let reason = match handshake(&relay, &hello).await {
            Ok(conn) => {
                info!(job_id, port, target = &*target, "listening");
                last = None;
                match listen(conn, &relay, job_id, node_id, port, &target).await {
                    Ok(()) => "relay closed the connection".to_owned(),
                    Err(err) => err.to_string(),
                }
            }
            Err(err) => err.to_string(),
        };
        if last.as_deref() != Some(reason.as_str()) {
            warn!(job_id, port, %reason, retry = ?RETRY, "listen ended");
            last = Some(reason);
        }
        sleep(RETRY).await;
    }
}

/// Opens a stream for each `Incoming` event, until the relay closes the connection.
async fn listen(
    mut conn: TcpStream,
    relay: &Arc<str>,
    job_id: JobId,
    node_id: NodeId,
    port: u16,
    target: &Arc<str>,
) -> io::Result<()> {
    // Send nothing here: the relay closes a listen connection on any data
    loop {
        let incoming: Incoming = match read_msg(&mut conn).await {
            Ok(incoming) => incoming,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        };
        let stream_id = incoming.incoming;
        let relay = relay.clone();
        let target = target.clone();
        tokio::spawn(async move {
            if let Err(err) = accept(&relay, job_id, node_id, stream_id, &target).await {
                warn!(job_id, port, stream_id, %err, "stream failed");
            }
        });
    }
}

async fn accept(
    relay: &str,
    job_id: JobId,
    node_id: NodeId,
    stream_id: StreamId,
    target: &str,
) -> io::Result<()> {
    // Connect to the target first. If it is down, the dialer is refused after
    // the relay's pending timeout, and does not get a dead stream.
    let mut local = TcpStream::connect(target)
        .await
        .map_err(|err| io::Error::new(err.kind(), format!("target {target}: {err}")))?;
    let hello = Hello::Accept {
        job_id,
        node_id,
        stream_id,
    };
    let mut conn = handshake(relay, &hello).await?;
    info!(job_id, stream_id, "stream open");
    let (sent, received) = pipe(&mut local, &mut conn).await?;
    info!(job_id, stream_id, sent, received, "stream closed");
    Ok(())
}

async fn run_forward(
    relay: Arc<str>,
    job_id: JobId,
    node_id: NodeId,
    peer_node: NodeId,
    port: u16,
    listener: TcpListener,
) -> io::Result<()> {
    info!(job_id, addr = %listener.local_addr()?, peer_node, port, "forwarding");
    loop {
        let (local, addr) = listener.accept().await?;
        let relay = relay.clone();
        tokio::spawn(async move {
            if let Err(err) = dial(&relay, job_id, node_id, peer_node, port, local).await {
                warn!(job_id, %addr, peer_node, port, %err, "stream failed");
            }
        });
    }
}

async fn dial(
    relay: &str,
    job_id: JobId,
    node_id: NodeId,
    peer_node: NodeId,
    port: u16,
    mut local: TcpStream,
) -> io::Result<()> {
    let hello = Hello::Dial {
        job_id,
        node_id,
        peer_node,
        port,
    };
    let mut conn = handshake(relay, &hello).await?;
    info!(job_id, peer_node, port, "stream open");
    let (sent, received) = pipe(&mut local, &mut conn).await?;
    info!(job_id, peer_node, port, sent, received, "stream closed");
    Ok(())
}

/// Ends each direction on its own, so a half-close passes through.
async fn pipe(local: &mut TcpStream, conn: &mut TcpStream) -> io::Result<(u64, u64)> {
    copy_bidirectional_with_sizes(local, conn, COPY_BUF, COPY_BUF).await
}

/// Connects to the relay, sends `hello` and waits for `ok`.
async fn handshake(relay: &str, hello: &Hello) -> io::Result<TcpStream> {
    let mut conn = TcpStream::connect(relay).await?;
    write_msg(&mut conn, hello).await?;
    let reply: Reply = read_msg(&mut conn).await?;
    if reply.ok {
        Ok(conn)
    } else {
        let error = reply.error.unwrap_or_default();
        Err(io::Error::other(format!("refused: {error}")))
    }
}
