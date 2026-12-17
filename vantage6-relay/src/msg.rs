use serde::{Deserialize, Serialize};

pub type JobId = u64;
pub type NodeId = u64;
pub type StreamId = u64;

/// First frame that a gateway sends on a new connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Hello {
    /// Offer `port` to the other nodes of the job. The connection stays open
    /// and gets an `Incoming` event for each new stream.
    Listen {
        job_id: JobId,
        node_id: NodeId,
        port: u16,
    },
    /// Open a stream to `port` on `peer_node`.
    Dial {
        job_id: JobId,
        node_id: NodeId,
        peer_node: NodeId,
        port: u16,
    },
    /// Data connection of the listening side for an `Incoming` stream.
    Accept {
        job_id: JobId,
        node_id: NodeId,
        stream_id: StreamId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Reply {
    pub fn ok() -> Self {
        Self {
            ok: true,
            error: None,
        }
    }

    pub fn err(error: impl Into<String>) -> Self {
        Self {
            ok: false,
            error: Some(error.into()),
        }
    }
}

/// Sent on a listen connection when a peer dials its port.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Incoming {
    pub incoming: StreamId,
    pub port: u16,
    /// A hint only: v0 does not authenticate nodes.
    pub peer_node: NodeId,
}
