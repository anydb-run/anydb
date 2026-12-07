//! Physical Valkey transport and buffered RESP request framing.
//!
//! The wire keeps at most [`MAX_PACKET_LEN`] bytes of one command and rejects
//! any frame that grows past it before allocating the reply. Inline lines are
//! bounded by [`MAX_INLINE_LINE`] inside the RESP decoder, so an unauthenticated
//! peer can never make the server preallocate a hostile payload.

use core::mem::take;
use std::{io::Error as StdIoError, net::SocketAddr};

use anydb_engine_spi::IdleTls;
use anydb_valkey_proto::{
  CmdArgList, Error as RespError, INLINE_MAX_BYTES, Request, RequestDecoder,
};
use hio::{
  IoError as HioError,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  tcp::TcpStream,
  tls::TlsStream,
};
use hio_buf::LocalBufMut;

use crate::error::{Error, Result};

/// Bytes of one socket read used to refill the command buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;
/// Buffered prefix that triggers an in-place compaction.
const COMPACT_THRESHOLD_BYTE: usize = 64 * 1024;
/// Maximum bytes of one command frame accepted from a peer.
pub const MAX_PACKET_LEN: usize = 64 * 1024 * 1024;
/// Maximum inline command length accepted from a peer.
pub const MAX_INLINE_LINE: usize = INLINE_MAX_BYTES;

const _: () = assert!(MAX_PACKET_LEN > MAX_INLINE_LINE);

/// Transport behind one Valkey session.
pub enum ValkeyIo {
  /// Plaintext TCP.
  Tcp(TcpStream),
  /// Userspace TLS over TCP.
  Tls(TlsStream<TcpStream>),
  /// Kernel-offloaded TLS over TCP.
  Ktls(TcpStream),
}

impl ValkeyIo {
  /// Whether the transport protects its records with TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_) | Self::Ktls(_))
  }

  async fn read(&mut self, buf: Vec<u8>) -> Result<(usize, Vec<u8>)> {
    let (res, buf) = match self {
      Self::Tcp(io) => io.read(buf).await,
      Self::Tls(io) => io.read(buf).await,
      Self::Ktls(io) => io.read(buf).await,
    };
    Ok((res.map_err(io_error)?, buf))
  }

  async fn write_all(&mut self, raw: Vec<u8>) -> Result<()> {
    let (res, _buf) = match self {
      Self::Tcp(io) => io.write_all(raw).await,
      Self::Tls(io) => io.write_all(raw).await,
      Self::Ktls(io) => io.write_all(raw).await,
    };
    res.map_err(io_error)?;
    let res = match self {
      Self::Tcp(io) => io.flush().await,
      Self::Tls(io) => io.flush().await,
      Self::Ktls(io) => io.flush().await,
    };
    res.map_err(io_error)
  }

  /// Detaches the plain transport and its parked TLS state.
  #[must_use]
  pub fn into_idle(self) -> (TcpStream, IdleTls) {
    match self {
      Self::Tcp(io) => (io, IdleTls::Plain),
      Self::Ktls(io) => (io, IdleTls::Ktls),
      Self::Tls(tls) => {
        if tls.is_ktls_offloaded() {
          match tls.into_inner_ktls() {
            Ok(io) => (io, IdleTls::Ktls),
            Err(tls) => {
              let (io, state) = tls.into_parts();
              (io, IdleTls::UserTls(Box::new(state)))
            }
          }
        } else {
          let (io, state) = tls.into_parts();
          (io, IdleTls::UserTls(Box::new(state)))
        }
      }
    }
  }

  /// Rebuilds a transport from its parked state.
  #[must_use]
  pub fn from_idle(io: TcpStream, tls: IdleTls) -> Self {
    match tls {
      IdleTls::Plain => Self::Tcp(io),
      IdleTls::Ktls => Self::Ktls(io),
      IdleTls::UserTls(state) => Self::Tls(TlsStream::from_parts(io, *state)),
    }
  }
}

/// Converts one driver failure into the crate error.
fn io_error(err: HioError) -> Error {
  Error::Io(StdIoError::from(err))
}

/// Buffered RESP request reader over one Valkey transport.
pub struct ValkeyWire {
  io: ValkeyIo,
  peer: Option<SocketAddr>,
  buf: Vec<u8>,
  pos: usize,
  tx_byte: u64,
}

impl ValkeyWire {
  /// Wraps one transport without any buffered prefix.
  #[must_use]
  pub fn new(io: ValkeyIo, peer: Option<SocketAddr>) -> Self {
    Self {
      io,
      peer,
      buf: Vec::new(),
      pos: 0,
      tx_byte: 0,
    }
  }

  /// Wraps one transport with bytes already drained from an inline attempt.
  #[must_use]
  pub fn with_prefix(io: ValkeyIo, peer: Option<SocketAddr>, prefix: &[u8]) -> Self {
    let mut wire = Self::new(io, peer);
    wire.buf.extend_from_slice(prefix);
    wire
  }

  /// Peer address of this connection.
  #[inline]
  #[must_use]
  pub const fn peer(&self) -> Option<SocketAddr> {
    self.peer
  }

  /// Whether the transport negotiated TLS.
  #[inline]
  #[must_use]
  pub fn is_tls(&self) -> bool {
    self.io.is_tls()
  }

  /// Bytes of a partially received command still buffered.
  #[inline]
  #[must_use]
  pub fn buffered_byte(&self) -> usize {
    self.buf.len().saturating_sub(self.pos)
  }

  /// Whether no byte of a command is buffered.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    self.buffered_byte() == 0
  }

  /// Detaches the transport for idle parking.
  #[must_use]
  pub fn into_idle(self) -> (TcpStream, IdleTls) {
    self.io.into_idle()
  }

  /// Reads one complete command as owned argument bytes.
  ///
  /// Returns `None` at a clean end of stream.
  ///
  /// # Errors
  ///
  /// Returns a transport failure, a malformed frame or a command larger than
  /// [`MAX_PACKET_LEN`].
  pub async fn read_command(&mut self) -> Result<Option<Vec<Vec<u8>>>> {
    loop {
      if let Some(arg_li) = self.take_command()? {
        return Ok(Some(arg_li));
      }
      if self.buffered_byte() > MAX_PACKET_LEN {
        return Err(Error::Protocol("command frame exceeds the limit"));
      }
      let (cnt, chunk) = self.io.read(vec![0_u8; READ_CHUNK_BYTE]).await?;
      if cnt == 0 {
        return Ok(None);
      }
      self.buf.extend_from_slice(&chunk[..cnt]);
      if self.buffered_byte() > MAX_PACKET_LEN {
        return Err(Error::Protocol("command frame exceeds the limit"));
      }
    }
  }

  /// Writes one encoded reply and clears the transmit buffer.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn write_reply(&mut self, out: &mut LocalBufMut) -> Result<()> {
    if out.is_empty() {
      return Ok(());
    }
    let raw = out.as_slice().to_vec();
    out.clear();
    self.tx_byte = self
      .tx_byte
      .saturating_add(u64::try_from(raw.len()).unwrap_or(u64::MAX));
    self.io.write_all(raw).await
  }

  /// Takes the number of wire bytes written since the previous call.
  #[inline]
  pub fn take_tx_byte(&mut self) -> u64 {
    take(&mut self.tx_byte)
  }

  /// Takes one complete request out of the buffer.
  fn take_command(&mut self) -> Result<Option<Vec<Vec<u8>>>> {
    if self.pos >= self.buf.len() {
      self.reset_buf();
      return Ok(None);
    }
    let mut decoder = RequestDecoder::new(&self.buf[self.pos..]);
    let request = match decoder.next_request() {
      Ok(Some(request)) => request,
      Ok(None) => {
        // Consumed blank inline lines still advance the buffer, otherwise a
        // peer could pin them until the packet bound triggers.
        let consumed = decoder.position();
        self.advance(consumed);
        return Ok(None);
      }
      // The frame continues past the buffered prefix; the caller reads the
      // remaining TCP chunks and retries from the same offset.
      Err(RespError::Incomplete) => return Ok(None),
      Err(err) => return Err(err.into()),
    };
    let consumed = decoder.position();
    let arg_li = owned_arg_li(request)?;
    self.advance(consumed);
    Ok(Some(arg_li))
  }

  /// Advances the read cursor and compacts the consumed prefix.
  fn advance(&mut self, consumed: usize) {
    self.pos += consumed;
    if self.pos >= self.buf.len() {
      self.reset_buf();
    } else if self.pos >= COMPACT_THRESHOLD_BYTE {
      self.buf.drain(..self.pos);
      self.pos = 0;
    }
  }

  /// Drops every fully consumed byte.
  fn reset_buf(&mut self) {
    self.buf.clear();
    self.pos = 0;
  }
}

/// Copies one decoded request into owned argument bytes.
fn owned_arg_li(request: Request<'_>) -> Result<Vec<Vec<u8>>> {
  match request {
    Request::Frame(frame) => {
      let arg_li = CmdArgList::from_frame(&frame)?;
      Ok(
        arg_li
          .arg_li()
          .iter()
          .map(|arg| arg.as_bytes().to_vec())
          .collect(),
      )
    }
    Request::Inline(arg_li) => Ok(arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect()),
  }
}
