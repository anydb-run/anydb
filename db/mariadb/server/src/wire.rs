//! Physical MariaDB transport and packet framing.

use core::mem::take;
use std::{io::Error as StdIoError, net::SocketAddr};

use anydb_engine_spi::IdleTls;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  AuthPlugin, EOF_HEADER, ER_UNKNOWN_ERROR, ErrPacket, HEADER_LEN, MAX_PAYLOAD_LEN, OkPacket,
  PacketHeader, PacketSplitter,
};
use hio::{
  IoError as HioError,
  buf::{AsyncReadRent, AsyncWriteRent, ReadRentExt, WriteRentExt},
  tcp::TcpStream,
  tls::TlsStream,
};

use crate::error::{Error, Result};

/// Bytes of one socket read used to refill the frame buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;

/// One physical frame decoded from the receive buffer.
type Frame = (PacketHeader, Vec<u8>);

/// Transport behind one MariaDB session.
pub enum MariaDbIo {
  /// Plaintext TCP.
  Tcp(TcpStream),
  /// Userspace TLS over TCP.
  Tls(TlsStream<TcpStream>),
  /// Kernel-offloaded TLS over TCP.
  Ktls(TcpStream),
}

impl MariaDbIo {
  /// Whether the transport protects its records with TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_) | Self::Ktls(_))
  }

  /// Reads one chunk into `buf`.
  async fn read(&mut self, buf: Vec<u8>) -> Result<(usize, Vec<u8>)> {
    let (res, buf) = match self {
      Self::Tcp(io) => io.read(buf).await,
      Self::Tls(io) => io.read(buf).await,
      Self::Ktls(io) => io.read(buf).await,
    };
    Ok((res.map_err(io_error)?, buf))
  }

  /// Reads exactly `buf.len()` bytes.
  async fn read_exact(&mut self, buf: Vec<u8>) -> Result<Vec<u8>> {
    let (res, buf) = match self {
      Self::Tcp(io) => io.read_exact(buf).await,
      Self::Tls(io) => io.read_exact(buf).await,
      Self::Ktls(io) => io.read_exact(buf).await,
    };
    res.map_err(io_error)?;
    Ok(buf)
  }

  /// Writes `raw` completely and flushes it.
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

/// Buffered packet reader and writer over one MariaDB transport.
pub struct MariaDbWire {
  io: MariaDbIo,
  peer: Option<SocketAddr>,
  buf: Vec<u8>,
  piece: Option<(Vec<u8>, u8)>,
  tx_byte: u64,
}

impl MariaDbWire {
  /// Wraps one transport without any buffered prefix.
  #[must_use]
  pub fn new(io: MariaDbIo, peer: Option<SocketAddr>) -> Self {
    Self {
      io,
      peer,
      buf: Vec::new(),
      piece: None,
      tx_byte: 0,
    }
  }

  /// Wraps one transport with bytes already drained from an inline attempt.
  #[must_use]
  pub fn with_prefix(io: MariaDbIo, peer: Option<SocketAddr>, prefix: &[u8]) -> Self {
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

  /// Bytes received but not yet decoded as a command.
  #[inline]
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.buf.len()
  }

  /// Detaches the transport for idle parking.
  #[must_use]
  pub fn into_idle(self) -> (TcpStream, IdleTls) {
    self.io.into_idle()
  }

  /// Reads one complete logical packet, returning its last sequence id.
  ///
  /// Returns `None` at a clean end of stream. A payload split over several
  /// physical frames is reassembled before it is returned.
  ///
  /// # Errors
  ///
  /// Returns a transport failure or a malformed frame header.
  pub async fn read_packet(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    loop {
      while let Some((header, payload)) = self.take_frame()? {
        let more = header.payload_len as usize == MAX_PAYLOAD_LEN;
        if let Some((mut piece, first_seq)) = self.piece.take() {
          piece.extend_from_slice(&payload);
          if more {
            self.piece = Some((piece, first_seq));
          } else {
            return Ok(Some((header.sequence_id, piece)));
          }
        } else if more {
          self.piece = Some((payload, header.sequence_id));
        } else {
          return Ok(Some((header.sequence_id, payload)));
        }
      }
      let (cnt, chunk) = self.io.read(vec![0_u8; READ_CHUNK_BYTE]).await?;
      if cnt == 0 {
        return Ok(None);
      }
      self.buf.extend_from_slice(&chunk[..cnt]);
    }
  }

  /// Reads exactly one packet without draining bytes beyond it.
  ///
  /// This is the handshake variant: the caller may hand the plain transport to
  /// a TLS acceptor afterwards, so no ciphertext may sit in the frame buffer.
  ///
  /// # Errors
  ///
  /// Returns a transport failure or a malformed frame header.
  pub async fn read_packet_exact(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    if !self.buf.is_empty() || self.piece.is_some() {
      return Err(Error::Protocol("handshake buffer is not empty"));
    }
    let head = self.io.read_exact(vec![0_u8; HEADER_LEN]).await?;
    let header = PacketHeader::decode(&head)?;
    let len = header.payload_len as usize;
    if len == 0 {
      return Ok(Some((header.sequence_id, Vec::new())));
    }
    let payload = self.io.read_exact(vec![0_u8; len]).await?;
    Ok(Some((header.sequence_id, payload)))
  }

  /// Takes the plain transport out before a TLS upgrade.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when bytes are buffered or the transport is
  /// already encrypted.
  pub fn into_tcp(self) -> Result<TcpStream> {
    if !self.buf.is_empty() || self.piece.is_some() {
      return Err(Error::Protocol("bytes buffered before TLS upgrade"));
    }
    match self.io {
      MariaDbIo::Tcp(io) => Ok(io),
      MariaDbIo::Tls(_) | MariaDbIo::Ktls(_) => {
        Err(Error::Protocol("transport is already encrypted"))
      }
    }
  }

  /// Writes one logical packet starting at `seq`.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn write_packet(&mut self, payload: &[u8], seq: u8) -> Result<()> {
    let mut raw = Vec::with_capacity(payload.len() + HEADER_LEN);
    for frame in PacketSplitter::new(payload, seq) {
      frame.encode_into(&mut raw);
    }
    self.tx_byte = self.tx_byte.saturating_add(raw.len() as u64);
    self.io.write_all(raw).await
  }

  /// Takes the number of wire bytes written since the previous call.
  #[inline]
  pub fn take_tx_byte(&mut self) -> u64 {
    take(&mut self.tx_byte)
  }

  /// Takes one physical frame from the buffer.
  fn take_frame(&mut self) -> Result<Option<Frame>> {
    if self.buf.len() < HEADER_LEN {
      return Ok(None);
    }
    let header = PacketHeader::decode(&self.buf)?;
    let end = header.frame_len();
    if self.buf.len() < end {
      return Ok(None);
    }
    let payload = self.buf[HEADER_LEN..end].to_vec();
    self.buf.drain(..end);
    Ok(Some((header, payload)))
  }
}

/// Builds one plain OK packet payload.
#[must_use]
pub fn ok_payload(status: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(7);
  OkPacket::new(0, 0, status).encode(&mut out);
  out
}

/// Builds one legacy EOF payload.
#[must_use]
pub fn eof_payload(status: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(5);
  anydb_mariadb_proto::EofPacket::new(0, status).encode(&mut out);
  out
}

/// Builds the result-set terminator used when `CLIENT_DEPRECATE_EOF` is on.
///
/// The payload stays at least nine bytes so a peer never mistakes it for a
/// legacy EOF packet.
#[must_use]
pub fn result_terminator(status: u16) -> Vec<u8> {
  let packet = OkPacket {
    header: EOF_HEADER,
    affected_row: 0,
    last_insert_id: 0,
    status,
    warning_count: 0,
    info: &[0, 0],
  };
  let mut out = Vec::with_capacity(9);
  packet.encode(&mut out);
  out
}

/// Builds one ERR packet payload.
#[must_use]
pub fn err_payload(diag: &MariaDbDiag) -> Vec<u8> {
  let code = u16::try_from(diag.errno).unwrap_or(ER_UNKNOWN_ERROR);
  let packet = ErrPacket::new(code, diag.sqlstate.as_bytes(), diag.message.as_bytes());
  let mut out = Vec::with_capacity(diag.message.len() + 9);
  let _ = packet.encode(&mut out);
  out
}

/// Appends one length-encoded integer.
pub fn write_lenenc_int(out: &mut Vec<u8>, value: u64) {
  if value < 251 {
    out.push(value as u8);
  } else if let Ok(narrow) = u16::try_from(value) {
    out.push(0xfc);
    out.extend_from_slice(&narrow.to_le_bytes());
  } else if let Ok(narrow) = u32::try_from(value) {
    out.push(0xfd);
    out.extend_from_slice(&narrow.to_le_bytes()[..3]);
  } else {
    out.push(0xfe);
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Builds one result-set column count payload.
#[must_use]
pub fn column_count_payload(count: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  write_lenenc_int(&mut out, count as u64);
  out
}

/// Builds one `AuthSwitchRequest` payload.
#[must_use]
pub fn auth_switch_payload(plugin: AuthPlugin, scramble: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(plugin.name().len() + scramble.len() + 3);
  out.push(EOF_HEADER);
  out.extend_from_slice(plugin.name().as_bytes());
  out.push(0);
  // The scramble never contains a zero byte, so a NUL terminator is safe and
  // keeps C-string parsers interoperable; `string[EOF]` peers ignore it.
  out.extend_from_slice(scramble);
  out.push(0);
  out
}
