use std::io;

use futures::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use libp2p::StreamProtocol;
use libp2p::request_response::Codec;

use flink_types::limits::{MAX_CHUNK_CIPHERTEXT, MAX_FRAME, MAX_MAILBOX_RESPONSE};

/// Kind of a Flink RPC frame, carried as the first byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RpcKind {
    Handshake = 1,
    Direct = 2,
    Mailbox = 3,
    Registry = 4,
    Manifest = 5,
    Blob = 6,
    /// A packet that travels over several members; an empty one asks for the key.
    Onion = 7,
}

impl RpcKind {
    pub fn try_from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Handshake),
            2 => Some(Self::Direct),
            3 => Some(Self::Mailbox),
            4 => Some(Self::Registry),
            5 => Some(Self::Manifest),
            6 => Some(Self::Blob),
            7 => Some(Self::Onion),
            _ => None,
        }
    }

    fn max_request(self) -> usize {
        match self {
            Self::Handshake => 512,
            Self::Direct | Self::Mailbox | Self::Registry | Self::Manifest => MAX_FRAME + 1024,
            Self::Blob => MAX_CHUNK_CIPHERTEXT + 1024,
            Self::Onion => flink_crypto::ONION_LARGE,
        }
    }

    fn max_response(self) -> usize {
        match self {
            Self::Handshake => 512,
            Self::Mailbox => MAX_MAILBOX_RESPONSE,
            Self::Direct => 64,
            Self::Registry | Self::Manifest => 1024 * 1024,
            Self::Blob => MAX_CHUNK_CIPHERTEXT + 128 * 1024,
            Self::Onion => flink_crypto::ONION_LARGE,
        }
    }
}

/// A request or response frame: kind and payload. The protocol version comes from the
/// negotiated libp2p protocol id (`/flink/<v>/rpc`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcFrame {
    pub kind: RpcKind,
    pub version: u16,
    pub payload: Vec<u8>,
}

/// Length-prefixed frames with a size limit per kind, checked before reading the body.
#[derive(Debug, Clone, Default)]
pub struct FrameCodec;

fn version_of(protocol: &StreamProtocol) -> io::Result<u16> {
    match flink_types::try_parse_protocol_id(protocol.as_ref()) {
        Some((flink_types::ProtocolKind::Rpc, v)) => Ok(v),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "protocol")),
    }
}

async fn read_frame<T: AsyncRead + Unpin + Send>(
    io: &mut T,
    version: u16,
    response: bool,
) -> io::Result<RpcFrame> {
    let mut head = [0u8; 5];
    io.read_exact(&mut head).await?;
    let [kind, a, b, c, d] = head;
    let kind = RpcKind::try_from_byte(kind)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "kind"))?;
    let len = usize::try_from(u32::from_be_bytes([a, b, c, d]))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "len"))?;
    let max = if response {
        kind.max_response()
    } else {
        kind.max_request()
    };
    if len > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut payload = vec![0u8; len];
    io.read_exact(&mut payload).await?;
    Ok(RpcFrame {
        kind,
        version,
        payload,
    })
}

async fn write_frame<T: AsyncWrite + Unpin + Send>(io: &mut T, frame: &RpcFrame) -> io::Result<()> {
    let len = u32::try_from(frame.payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "len"))?;
    io.write_all(&[frame.kind as u8]).await?;
    io.write_all(&len.to_be_bytes()).await?;
    io.write_all(&frame.payload).await?;
    io.close().await
}

impl Codec for FrameCodec {
    type Protocol = StreamProtocol;
    type Request = RpcFrame;
    type Response = RpcFrame;

    async fn read_request<T: AsyncRead + Unpin + Send>(
        &mut self,
        protocol: &StreamProtocol,
        io: &mut T,
    ) -> io::Result<RpcFrame> {
        read_frame(io, version_of(protocol)?, false).await
    }

    async fn read_response<T: AsyncRead + Unpin + Send>(
        &mut self,
        protocol: &StreamProtocol,
        io: &mut T,
    ) -> io::Result<RpcFrame> {
        read_frame(io, version_of(protocol)?, true).await
    }

    async fn write_request<T: AsyncWrite + Unpin + Send>(
        &mut self,
        _protocol: &StreamProtocol,
        io: &mut T,
        req: RpcFrame,
    ) -> io::Result<()> {
        write_frame(io, &req).await
    }

    async fn write_response<T: AsyncWrite + Unpin + Send>(
        &mut self,
        _protocol: &StreamProtocol,
        io: &mut T,
        res: RpcFrame,
    ) -> io::Result<()> {
        write_frame(io, &res).await
    }
}
