//! A frame is one control message (`Hello`, `Reply`, `Incoming`): one line of
//! JSON, ended by `\n`. After the handshake, a connection carries raw stream
//! bytes, not frames.

use std::io;

use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Max frame size, without the `\n`.
pub const MAX_FRAME: usize = 4096;

/// Read one frame. Reads one byte at a time: raw stream bytes can follow the
/// `\n`, and a buffered read would take them.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    loop {
        let byte = reader.read_u8().await?;
        if byte == b'\n' {
            return Ok(buf);
        }
        if buf.len() == MAX_FRAME {
            return Err(invalid("frame too large"));
        }
        buf.push(byte);
    }
}

pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, frame: &[u8]) -> io::Result<()> {
    if frame.len() > MAX_FRAME {
        return Err(invalid("frame too large"));
    }
    if frame.contains(&b'\n') {
        return Err(invalid("frame contains a newline"));
    }
    let mut buf = Vec::with_capacity(frame.len() + 1);
    buf.extend_from_slice(frame);
    buf.push(b'\n');
    writer.write_all(&buf).await?;
    writer.flush().await
}

pub async fn read_msg<T: DeserializeOwned, R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<T> {
    let frame = read_frame(reader).await?;
    serde_json::from_slice(&frame).map_err(invalid)
}

pub async fn write_msg<T: Serialize, W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &T,
) -> io::Result<()> {
    let frame = serde_json::to_vec(msg).map_err(invalid)?;
    write_frame(writer, &frame).await
}

fn invalid<E: Into<Box<dyn std::error::Error + Send + Sync>>>(err: E) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}
