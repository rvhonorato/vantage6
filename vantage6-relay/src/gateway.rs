use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::routing::{delete, get};
use axum::{Json, Router};
use serde::Deserialize;
use tokio::io::copy_bidirectional_with_sizes;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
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

impl Job {
    fn check(&self) -> anyhow::Result<()> {
        // The relay keeps only the last listen for a key, so two would replace each other
        let mut seen = HashSet::new();
        for expose in &self.expose {
            if !seen.insert(expose.port) {
                bail!("job {} exposes port {} twice", self.job_id, expose.port);
            }
        }
        Ok(())
    }
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        let config: Self = serde_json::from_str(&text)
            .with_context(|| format!("bad config {}", path.display()))?;
        let mut seen = HashSet::new();
        for job in &config.jobs {
            job.check()?;
            if !seen.insert(job.job_id) {
                bail!("job {} is in the config twice", job.job_id);
            }
        }
        Ok(config)
    }
}

/// The running jobs. The static config fills it at start, the control API
/// changes it while the gateway runs.
struct Gateway {
    relay: Arc<str>,
    node_id: NodeId,
    jobs: Mutex<HashMap<JobId, JoinSet<()>>>,
}

impl Gateway {
    /// Starts `job`, or replaces it if it runs. Streams that are open stay open.
    async fn put(&self, job: Job) -> anyhow::Result<()> {
        job.check()?;
        let mut jobs = self.jobs.lock().await;
        // Stop the old listeners first, so the new ones can bind the same ports
        if let Some(mut old) = jobs.remove(&job.job_id) {
            old.shutdown().await;
        }
        let mut tasks = JoinSet::new();
        for forward in &job.forward {
            let listener = TcpListener::bind(forward.listen)
                .await
                .with_context(|| format!("cannot listen on {}", forward.listen))?;
            let (relay, job_id, node_id) = (self.relay.clone(), job.job_id, self.node_id);
            let (peer_node, port) = (forward.peer_node, forward.port);
            tasks.spawn(async move {
                let result = run_forward(relay, job_id, node_id, peer_node, port, listener);
                if let Err(err) = result.await {
                    warn!(job_id, peer_node, port, %err, "forward ended");
                }
            });
        }
        for expose in job.expose {
            tasks.spawn(run_expose(
                self.relay.clone(),
                job.job_id,
                self.node_id,
                expose,
            ));
        }
        info!(job_id = job.job_id, "job started");
        jobs.insert(job.job_id, tasks);
        Ok(())
    }

    async fn delete(&self, job_id: JobId) -> bool {
        let Some(mut tasks) = self.jobs.lock().await.remove(&job_id) else {
            return false;
        };
        tasks.shutdown().await;
        info!(job_id, "job stopped");
        true
    }
}

pub async fn run(config: Config, control: Option<SocketAddr>) -> anyhow::Result<()> {
    let gateway = Arc::new(Gateway {
        relay: config.relay.into(),
        node_id: config.node_id,
        jobs: Mutex::default(),
    });
    for job in config.jobs {
        gateway.put(job).await?;
    }
    let Some(control) = control else {
        if gateway.jobs.lock().await.is_empty() {
            info!("no jobs, waiting");
        }
        std::future::pending::<()>().await;
        unreachable!()
    };
    let app = Router::new()
        .route("/jobs", get(list_jobs).put(put_job))
        .route("/jobs/{job_id}", delete(delete_job))
        .with_state(gateway);
    let listener = TcpListener::bind(control)
        .await
        .with_context(|| format!("cannot listen on {control}"))?;
    info!(%control, "control API");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn list_jobs(State(gateway): State<Arc<Gateway>>) -> Json<Vec<JobId>> {
    let mut ids: Vec<_> = gateway.jobs.lock().await.keys().copied().collect();
    ids.sort_unstable();
    Json(ids)
}

async fn put_job(
    State(gateway): State<Arc<Gateway>>,
    Json(job): Json<Job>,
) -> Result<StatusCode, (StatusCode, String)> {
    let job_id = job.job_id;
    gateway.put(job).await.map_err(|err| {
        warn!(job_id, err = format!("{err:#}"), "job refused");
        (StatusCode::BAD_REQUEST, format!("{err:#}\n"))
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_job(
    State(gateway): State<Arc<Gateway>>,
    AxumPath(job_id): AxumPath<JobId>,
) -> StatusCode {
    if gateway.delete(job_id).await {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn run_expose(relay: Arc<str>, job_id: JobId, node_id: NodeId, expose: Expose) {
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
