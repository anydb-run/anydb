//! Per-core async byte stream, aligned I/O stream, raw connection, and frame codec traits.

use core::{future::Future, net::SocketAddr};

use hio_buf::AlignedBuf;

use crate::error::NetResult;

/// Accepted raw transport before protocol negotiation or TLS upgrade.
pub enum RawConn<T, U> {
  /// Plain TCP stream and its peer socket address.
  Tcp(T, SocketAddr),
  /// Local Unix domain socket stream.
  Uds(U),
}

/// Per-core `!Send` asynchronous byte stream contract.
pub trait AsyncByteStream {
  /// Reads available bytes into `dst`, returning `0` on clean EOF.
  fn read_into(&mut self, dst: &mut [u8]) -> impl Future<Output = NetResult<usize>>;

  /// Writes the entire `src` slice to the stream.
  fn write_all(&mut self, src: &[u8]) -> impl Future<Output = NetResult<()>>;

  /// Flushes any buffered outbound bytes to the peer.
  fn flush(&mut self) -> impl Future<Output = NetResult<()>>;

  /// Half-closes the outbound write direction so the peer observes EOF.
  fn shutdown(&mut self) -> impl Future<Output = NetResult<()>>;
}

/// Companion stream contract supporting `hio_buf::AlignedBuf` transfers.
pub trait AlignedByteStream: AsyncByteStream {
  /// Reads into `dst`'s initialized prefix, truncates `dst` to the byte count
  /// read, and returns that count (`0` on clean EOF).
  fn read_aligned(&mut self, dst: &mut AlignedBuf) -> impl Future<Output = NetResult<usize>>;

  /// Writes the visible initialized prefix of `src` completely.
  fn write_aligned(&mut self, src: &AlignedBuf) -> impl Future<Output = NetResult<()>>;
}

/// Stateless or stateful wire frame encoder and decoder over a byte buffer.
pub trait FrameCodec {
  /// Decoded protocol frame type.
  type Frame;

  /// Attempts to decode one complete frame from the front of `src`.
  ///
  /// Consumes decoded bytes from `src` when returning `Ok(Some(_))`, or leaves
  /// partial data intact and returns `Ok(None)` when more bytes are needed.
  fn decode_frame(&mut self, src: &mut Vec<u8>) -> NetResult<Option<Self::Frame>>;

  /// Encodes `frame` onto the end of `dst`.
  fn encode_frame(&mut self, frame: &Self::Frame, dst: &mut Vec<u8>) -> NetResult<()>;
}
