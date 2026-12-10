//! Physical MariaDB transport and packet framing.

use core::mem::take;
use std::{io::Error as StdIoError, net::SocketAddr};

use anydb_engine_spi::IdleTls;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  AuthPlugin, EOF_HEADER, ER_UNKNOWN_ERROR, EofPacket, ErrPacket, Error as ProtoError, HEADER_LEN,
  MAX_PAYLOAD_LEN, OkPacket, PacketHeader, PacketSplitter,
};
use hio::{
  IoError as HioError,
  buf::{AsyncReadRent, AsyncWriteRent, ReadRentExt, WriteRentExt},
  net::AsyncReadable,
  tcp::TcpStream,
  tls::TlsStream,
};

use crate::error::{Error, Result};

/// Bytes of one socket read used to refill the frame buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;

/// Largest packet accepted during the login handshake.
///
/// The handshake carries only fixed fields, the user, the database, the plugin
/// name and the connection attributes, so an unauthenticated peer must never be
/// able to trigger a larger allocation.
const MAX_HANDSHAKE_PACKET: usize = 64 * 1024;

/// Largest logical message reassembled from several physical frames.
const MAX_REASSEMBLED_MESSAGE: usize = 32 * 1024 * 1024;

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

  /// Whether the transport still holds decrypted bytes not yet consumed.
  #[inline]
  #[must_use]
  pub fn has_buffered_read(&self) -> bool {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.has_buffered_read(),
      Self::Tls(io) => <TlsStream<TcpStream> as AsyncReadable>::has_buffered_read(io),
    }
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
  ///
  /// A userspace TLS record machine can hold decrypted bytes below the wire
  /// buffer; parking such a transport would lose them, so the call reports
  /// [`Error::IdleWouldBlock`] instead.
  pub fn into_idle(self) -> Result<(TcpStream, IdleTls)> {
    if self.has_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    Ok(match self {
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
    })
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

  /// Whether the wire holds no buffered bytes and no partial message.
  ///
  /// Only such a connection can be dehydrated: parking it drops `buf` and
  /// `piece`, so a pipelined command or half a frame would be lost.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    self.buf.is_empty() && self.piece.is_none() && !self.io.has_buffered_read()
  }

  /// Detaches the transport for idle parking.
  pub fn into_idle(self) -> Result<(TcpStream, IdleTls)> {
    self.io.into_idle()
  }

  /// Reads one complete logical packet, returning its last sequence id.
  ///
  /// Returns `None` at a clean end of stream. A payload split over several
  /// physical frames is reassembled before it is returned, with every
  /// continuation validating the sequence id the previous frame announced and
  /// the reassembled message staying below [`MAX_REASSEMBLED_MESSAGE`].
  ///
  /// # Errors
  ///
  /// Returns a transport failure, a malformed frame header or a broken
  /// continuation chain.
  pub async fn read_packet(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    loop {
      while let Some((header, payload)) = self.take_frame()? {
        let more = header.payload_len as usize == MAX_PAYLOAD_LEN;
        if let Some((mut piece, expected_seq)) = self.piece.take() {
          if header.sequence_id != expected_seq {
            return Err(Error::Proto(ProtoError::SequenceMismatch {
              expected: expected_seq,
              got: header.sequence_id,
            }));
          }
          let total = piece.len().saturating_add(payload.len());
          if total > MAX_REASSEMBLED_MESSAGE {
            return Err(Error::Protocol("reassembled message is too large"));
          }
          piece.extend_from_slice(&payload);
          if more {
            self.piece = Some((piece, header.sequence_id.wrapping_add(1)));
          } else {
            return Ok(Some((header.sequence_id, piece)));
          }
        } else if more {
          if payload.len() > MAX_REASSEMBLED_MESSAGE {
            return Err(Error::Protocol("reassembled message is too large"));
          }
          self.piece = Some((payload, header.sequence_id.wrapping_add(1)));
        } else {
          if payload.len() > MAX_REASSEMBLED_MESSAGE {
            return Err(Error::Protocol("reassembled message is too large"));
          }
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
  /// The announced length is capped at [`MAX_HANDSHAKE_PACKET`] before any
  /// payload allocation, so an unauthenticated peer cannot request a 16 MiB
  /// buffer.
  ///
  /// # Errors
  ///
  /// Returns a transport failure, a malformed frame header or an oversized
  /// handshake packet.
  pub async fn read_packet_exact(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    if !self.buf.is_empty() || self.piece.is_some() {
      return Err(Error::Protocol("handshake buffer is not empty"));
    }
    let head = self.io.read_exact(vec![0_u8; HEADER_LEN]).await?;
    let header = PacketHeader::decode(&head)?;
    let len = header.payload_len as usize;
    if len > MAX_HANDSHAKE_PACKET {
      return Err(Error::Protocol("handshake packet is too large"));
    }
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
  ok_payload_result(status, 0, 0)
}

/// Builds one OK packet payload carrying statement counters.
#[must_use]
pub fn ok_payload_result(status: u16, affected_row: u64, last_insert_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(15);
  OkPacket::new(affected_row, last_insert_id, status).encode(&mut out);
  out
}

/// Builds one legacy EOF payload.
#[must_use]
pub fn eof_payload(status: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(5);
  EofPacket::new(0, status).encode(&mut out);
  out
}

/// Builds the result-set terminator of one negotiated capability set.
///
/// A peer that did not negotiate `CLIENT_DEPRECATE_EOF` still expects the
/// five-byte legacy EOF packet. The deprecate-EOF variant stays at least nine
/// bytes so a peer never mistakes it for a legacy EOF packet.
#[must_use]
pub fn result_terminator(status: u16, deprecate_eof: bool) -> Vec<u8> {
  if !deprecate_eof {
    return eof_payload(status);
  }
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
///
/// The plugin data is a `string[EOF]`. `client_ed25519` requires its nonce as an
/// exact 32-byte string, so it is never NUL terminated; the password plugins
/// keep MySQL's 20-byte scramble followed by one NUL byte.
#[must_use]
pub fn auth_switch_payload(plugin: AuthPlugin, scramble: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(plugin.name().len() + scramble.len() + 3);
  out.push(EOF_HEADER);
  out.extend_from_slice(plugin.name().as_bytes());
  out.push(0);
  out.extend_from_slice(scramble);
  if plugin != AuthPlugin::ClientEd25519 {
    out.push(0);
  }
  out
}
