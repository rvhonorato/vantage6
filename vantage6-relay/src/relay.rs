use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::io::{AsyncReadExt, copy_bidirectional_with_sizes};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tracing::{info, warn};

use crate::frame::{read_msg, write_msg};
use crate::msg::{Hello, Incoming, JobId, NodeId, Reply, StreamId};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
// The tokio default of 8 KiB made the prototype about 2x slower
pub(crate) const COPY_BUF: usize = 64 * 1024;

type ListenKey = (JobId, NodeId, u16);

struct Listener {
    id: u64,
    events: mpsc::Sender<Incoming>,
}

struct Pending {
    job_id: JobId,
    node_id: NodeId,
    accept: oneshot::Sender<TcpStream>,
}

#[derive(Default)]
struct State {
    listeners: HashMap<ListenKey, Listener>,
    pending: HashMap<StreamId, Pending>,
}

#[derive(Clone)]
pub struct Relay {
    state: Arc<Mutex<State>>,
    pending_timeout: Duration,
}

impl Relay {
    pub fn new(pending_timeout: Duration) -> Self {
        Self {
            state: Arc::default(),
            pending_timeout,
        }
    }

    pub async fn serve(self, listener: TcpListener) -> io::Result<()> {
        loop {
            let (conn, addr) = listener.accept().await?;
            let relay = self.clone();
            tokio::spawn(async move {
                if let Err(err) = relay.handle(conn).await {
                    warn!(%addr, %err, "connection failed");
                }
            });
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("relay state lock poisoned")
    }

    async fn handle(&self, mut conn: TcpStream) -> io::Result<()> {
        let hello = match timeout(HANDSHAKE_TIMEOUT, read_msg::<Hello, _>(&mut conn)).await {
            Ok(Ok(hello)) => hello,
            Ok(Err(err)) => {
                let _ = refuse(&mut conn, "bad hello").await;
                return Err(err);
            }
            Err(_) => return refuse(&mut conn, "no hello in time").await,
        };
        match hello {
            Hello::Listen {
                job_id,
                node_id,
                port,
            } => self.listen(conn, (job_id, node_id, port)).await,
            Hello::Dial {
                job_id,
                node_id,
                peer_node,
                port,
            } => self.dial(conn, job_id, node_id, peer_node, port).await,
            Hello::Accept {
                job_id,
                node_id,
                stream_id,
            } => self.accept(conn, job_id, node_id, stream_id).await,
        }
    }

    async fn listen(&self, mut conn: TcpStream, key: ListenKey) -> io::Result<()> {
        let (job_id, node_id, port) = key;
        let id = rand::random();
        let (events, mut rx) = mpsc::channel(16);
        // Replacing drops the old sender, which ends the old listen connection
        self.lock().listeners.insert(key, Listener { id, events });
        info!(job_id, node_id, port, "listen");

        let (mut reader, mut writer) = conn.split();
        let result: io::Result<()> = async {
            write_msg(&mut writer, &Reply::ok()).await?;
            let mut probe = [0u8; 1];
            loop {
                tokio::select! {
                    event = rx.recv() => match event {
                        Some(event) => write_msg(&mut writer, &event).await?,
                        None => return Ok(()),
                    },
                    // The gateway sends nothing after the hello, so this only ends on close
                    read = reader.read(&mut probe) => {
                        return match read? {
                            0 => Ok(()),
                            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "data on a listen connection")),
                        };
                    }
                }
            }
        }
        .await;

        let mut state = self.lock();
        if state.listeners.get(&key).is_some_and(|l| l.id == id) {
            state.listeners.remove(&key);
        }
        info!(job_id, node_id, port, "listen closed");
        result
    }

    async fn dial(
        &self,
        mut conn: TcpStream,
        job_id: JobId,
        node_id: NodeId,
        peer_node: NodeId,
        port: u16,
    ) -> io::Result<()> {
        if peer_node == node_id {
            return refuse(&mut conn, "cannot dial own node").await;
        }
        let (accept, accepted) = oneshot::channel();
        let registered = {
            let mut state = self.lock();
            let events = state
                .listeners
                .get(&(job_id, peer_node, port))
                .map(|l| l.events.clone());
            events.map(|events| {
                let stream_id = loop {
                    let id = rand::random();
                    if !state.pending.contains_key(&id) {
                        break id;
                    }
                };
                state.pending.insert(
                    stream_id,
                    Pending {
                        job_id,
                        node_id: peer_node,
                        accept,
                    },
                );
                (stream_id, events)
            })
        };
        let Some((stream_id, events)) = registered else {
            return refuse(&mut conn, "no such listener").await;
        };

        let incoming = Incoming {
            incoming: stream_id,
            port,
            peer_node: node_id,
        };
        if events.send(incoming).await.is_err() {
            self.lock().pending.remove(&stream_id);
            return refuse(&mut conn, "listener closed").await;
        }
        let mut peer = match timeout(self.pending_timeout, accepted).await {
            Ok(Ok(peer)) => peer,
            _ => {
                self.lock().pending.remove(&stream_id);
                return refuse(&mut conn, "peer did not accept").await;
            }
        };

        write_msg(&mut peer, &Reply::ok()).await?;
        write_msg(&mut conn, &Reply::ok()).await?;
        info!(job_id, node_id, peer_node, port, stream_id, "stream open");
        // Ends each direction on its own, so a half-close passes through
        let (sent, received) =
            copy_bidirectional_with_sizes(&mut conn, &mut peer, COPY_BUF, COPY_BUF).await?;
        info!(job_id, stream_id, sent, received, "stream closed");
        Ok(())
    }

    async fn accept(
        &self,
        mut conn: TcpStream,
        job_id: JobId,
        node_id: NodeId,
        stream_id: StreamId,
    ) -> io::Result<()> {
        let pending = {
            let mut state = self.lock();
            let matches = state
                .pending
                .get(&stream_id)
                .is_some_and(|p| p.job_id == job_id && p.node_id == node_id);
            if matches {
                state.pending.remove(&stream_id)
            } else {
                None
            }
        };
        let Some(pending) = pending else {
            return refuse(&mut conn, "no such stream").await;
        };
        // The dial task replies to the two sides and copies the bytes
        if pending.accept.send(conn).is_err() {
            warn!(job_id, stream_id, "dial side closed before accept");
        }
        Ok(())
    }
}

async fn refuse(conn: &mut TcpStream, error: &str) -> io::Result<()> {
    warn!(error, "refused");
    write_msg(conn, &Reply::err(error)).await
}
