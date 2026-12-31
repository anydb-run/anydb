//! Unified transport adapter across plaintext (`PlainConn`) and mTLS (`QuicConn`) RPC peers.

use std::net::SocketAddr;

use hio_quic::{QuicConn, QuicResetWatch, QuicStream};
use hio_quic_core::recovery::PathTelemetry;
use hio_quic_plain::{PlainConn, PlainStream, ResetWatch};
use hio_trait::UdpDriver;

use crate::{
  conn::{RpcConn, RpcStream},
  error::RpcResult,
  frame::{map_hio_quic_err, map_quic_err},
};

/// Detached reset watcher over either a plaintext or mTLS QUIC stream.
pub enum PeerResetWatch {
  /// Plaintext QUIC stream reset watcher.
  Plain(ResetWatch),
  /// mTLS QUIC stream reset watcher.
  Mtls(QuicResetWatch),
}

impl PeerResetWatch {
  /// Waits until the peer resets the stream or closes the connection.
  pub async fn wait(&self) {
    match self {
      Self::Plain(w) => w.wait().await,
      Self::Mtls(w) => w.wait().await,
    }
  }
}

/// Bidirectional RPC stream backed by either plaintext CRC32C QUIC or mTLS QUIC.
pub enum PeerRpcStream<D: UdpDriver> {
  /// Plaintext CRC32C intra-DC stream.
  Plain(PlainStream<D>),
  /// Encrypted mTLS cross-DC stream.
  Mtls(QuicStream),
}

impl<D: UdpDriver> From<PlainStream<D>> for PeerRpcStream<D> {
  #[inline]
  fn from(stream: PlainStream<D>) -> Self {
    Self::Plain(stream)
  }
}

impl<D: UdpDriver> From<QuicStream> for PeerRpcStream<D> {
  #[inline]
  fn from(stream: QuicStream) -> Self {
    Self::Mtls(stream)
  }
}

impl<D: UdpDriver + 'static> PeerRpcStream<D> {
  /// Returns `true` if this stream runs over plaintext QUIC.
  #[must_use]
  #[inline]
  pub const fn is_plain(&self) -> bool {
    matches!(self, Self::Plain(_))
  }

  /// Returns `true` if this stream runs over mTLS QUIC.
  #[must_use]
  #[inline]
  pub const fn is_mtls(&self) -> bool {
    matches!(self, Self::Mtls(_))
  }

  /// Creates a detached watcher that resolves when the peer resets this stream.
  #[must_use]
  pub fn reset_watch(&self) -> PeerResetWatch {
    match self {
      Self::Plain(s) => PeerResetWatch::Plain(s.reset_watch()),
      Self::Mtls(s) => PeerResetWatch::Mtls(s.reset_watch()),
    }
  }
}

impl<D: UdpDriver + 'static> RpcStream for PeerRpcStream<D> {
  #[inline]
  fn id(&self) -> u64 {
    match self {
      Self::Plain(s) => RpcStream::id(s),
      Self::Mtls(s) => RpcStream::id(s),
    }
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    match self {
      Self::Plain(s) => RpcStream::send_pair(s, head, body, finish).await,
      Self::Mtls(s) => RpcStream::send_pair(s, head, body, finish).await,
    }
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    match self {
      Self::Plain(s) => RpcStream::recv_chunk_into(s, dst).await,
      Self::Mtls(s) => RpcStream::recv_chunk_into(s, dst).await,
    }
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    match self {
      Self::Plain(s) => RpcStream::recv_exact(s, len).await,
      Self::Mtls(s) => RpcStream::recv_exact(s, len).await,
    }
  }

  #[inline]
  fn reset(&mut self, code: u64) -> RpcResult<()> {
    match self {
      Self::Plain(s) => RpcStream::reset(s, code),
      Self::Mtls(s) => RpcStream::reset(s, code),
    }
  }
}

/// Multiplexed RPC connection adapter dispatching uniformly over plaintext or mTLS QUIC.
pub enum PeerRpcConn<D: UdpDriver> {
  /// Plaintext CRC32C intra-DC connection.
  Plain(PlainConn<D>),
  /// Encrypted mTLS cross-DC connection.
  Mtls(QuicConn),
}

impl<D: UdpDriver> Clone for PeerRpcConn<D> {
  #[inline]
  fn clone(&self) -> Self {
    match self {
      Self::Plain(c) => Self::Plain(c.clone()),
      Self::Mtls(c) => Self::Mtls(c.clone()),
    }
  }
}

impl<D: UdpDriver> From<PlainConn<D>> for PeerRpcConn<D> {
  #[inline]
  fn from(conn: PlainConn<D>) -> Self {
    Self::Plain(conn)
  }
}

impl<D: UdpDriver> From<QuicConn> for PeerRpcConn<D> {
  #[inline]
  fn from(conn: QuicConn) -> Self {
    Self::Mtls(conn)
  }
}

impl<D: UdpDriver + 'static> PeerRpcConn<D> {
  /// Returns `true` if this connection uses plaintext QUIC.
  #[must_use]
  #[inline]
  pub const fn is_plain(&self) -> bool {
    matches!(self, Self::Plain(_))
  }

  /// Returns `true` if this connection uses mTLS QUIC.
  #[must_use]
  #[inline]
  pub const fn is_mtls(&self) -> bool {
    matches!(self, Self::Mtls(_))
  }

  /// Accepts the next peer-initiated bidirectional stream on this connection.
  pub async fn accept_bidi(&self) -> RpcResult<PeerRpcStream<D>> {
    match self {
      Self::Plain(c) => c
        .accept_bidi()
        .await
        .map(PeerRpcStream::Plain)
        .map_err(map_quic_err),
      Self::Mtls(c) => c
        .accept_bidi()
        .await
        .map(PeerRpcStream::Mtls)
        .map_err(map_hio_quic_err),
    }
  }
}

impl<D: UdpDriver + 'static> RpcConn for PeerRpcConn<D> {
  type Stream = PeerRpcStream<D>;

  #[inline]
  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    match self {
      Self::Plain(c) => RpcConn::open_bidi(c).map(PeerRpcStream::Plain),
      Self::Mtls(c) => RpcConn::open_bidi(c).map(PeerRpcStream::Mtls),
    }
  }

  #[inline]
  fn is_peer_draining(&self) -> bool {
    match self {
      Self::Plain(c) => RpcConn::is_peer_draining(c),
      Self::Mtls(c) => RpcConn::is_peer_draining(c),
    }
  }

  #[inline]
  fn is_closed(&self) -> bool {
    match self {
      Self::Plain(c) => RpcConn::is_closed(c),
      Self::Mtls(c) => RpcConn::is_closed(c),
    }
  }

  #[inline]
  fn peer_addr(&self) -> SocketAddr {
    match self {
      Self::Plain(c) => RpcConn::peer_addr(c),
      Self::Mtls(c) => RpcConn::peer_addr(c),
    }
  }

  #[inline]
  fn telemetry(&self) -> PathTelemetry {
    match self {
      Self::Plain(c) => RpcConn::telemetry(c),
      Self::Mtls(c) => RpcConn::telemetry(c),
    }
  }
}
