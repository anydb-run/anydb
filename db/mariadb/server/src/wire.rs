//! Physical MariaDB transport and packet framing.
//!
//! The login exchange keeps a raw exact-read state: the server must not drain a
//! single byte beyond the SSL request before the plain socket is handed to the
//! TLS acceptor. Once authentication completes the connection switches to
//! [`FramedStream`], so the operational path shares the pooled 8 KiB read
//! buffer, poisoning and idle dehydration of the other protocols.

use core::{mem::take, time::Duration};
use std::{io::Error as StdIoError, net::SocketAddr};

use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  AuthPlugin, DEPRECATE_EOF_MIN_LEN, EOF_HEADER, ER_UNKNOWN_ERROR, EofPacket, ErrPacket,
  Error as ProtoError, HEADER_LEN, MAX_PAYLOAD_LEN, OkPacket, PacketHeader, PacketSplitter,
  buf::write_lenenc_int,
};
use anydb_net::{
  Error as AnydbNetError, FRAME_HEAD_MAX, FrameCfg, FrameCodec, FrameHead, FramedStream,
  IdleFramed, IoStream,
};
use hio::{
  Either, IoError as HioError,
  buf::{AsyncWriteRent, ReadRentExt, WriteRentExt},
  current_net_core,
  net::AsyncReadable,
  select,
  sync::AbortToken,
  tcp::TcpStream,
  time::timeout,
};

use crate::error::{Error, Result};

/// Bytes of one pooled socket read used to refill the frame buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;

/// Largest packet accepted during the login handshake.
///
/// The handshake carries only fixed fields, the user, the database, the plugin
/// name and the connection attributes, so an unauthenticated peer must never be
/// able to trigger a larger allocation.
const MAX_HANDSHAKE_PACKET: usize = 64 * 1024;

/// Bound on one complete login negotiation.
pub(crate) const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Largest logical message reassembled from several physical frames.
const MAX_REASSEMBLED_MESSAGE: usize = 32 * 1024 * 1024;

/// Largest physical frame accepted by the operational channel.
const MAX_PHYSICAL_FRAME: usize = MAX_PAYLOAD_LEN + HEADER_LEN;

/// MariaDB packet framing: three-byte little-endian length and a sequence id.
///
/// The sequence id travels as the frame tag, so a reassembled logical message
/// still validates the continuation chain announced by the peer.
pub struct MariaDbCodec;

impl FrameCodec for MariaDbCodec {
  const HEAD_LEN: usize = HEADER_LEN;

  fn parse(head: &[u8], max_frame: usize) -> anydb_net::Result<FrameHead> {
    let len = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
    let total = Self::HEAD_LEN + len;
    if total > max_frame {
      return Err(AnydbNetError::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[3],
      total,
      body_at: Self::HEAD_LEN,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]) {
    let raw = (body_len as u32).to_le_bytes();
    head[..3].copy_from_slice(&raw[..3]);
    head[3] = tag;
  }
}

/// Framed-channel tuning shared by every authenticated connection.
fn frame_cfg() -> FrameCfg {
  FrameCfg {
    read_chunk: READ_CHUNK_BYTE,
    max_frame: MAX_PHYSICAL_FRAME,
    ..FrameCfg::default()
  }
}

/// Rejects one handshake step when the driver began draining the core.
pub(crate) fn ensure_alive(abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    Err(Error::Canceled)
  } else {
    Ok(())
  }
}

/// Reads one exact handshake packet while racing the shutdown token.
pub(crate) async fn read_packet_abort(
  wire: &mut MariaDbWire,
  abort: &AbortToken,
) -> Result<(u8, Vec<u8>)> {
  ensure_alive(abort)?;
  match select(
    abort.aborted(),
    timeout(STARTUP_TIMEOUT, wire.read_packet_exact()),
  )
  .await
  {
    Either::Left(()) => Err(Error::Canceled),
    Either::Right(Err(_)) => Err(Error::Protocol("handshake timed out")),
    Either::Right(Ok(Ok(Some(packet)))) => Ok(packet),
    Either::Right(Ok(Ok(None))) => Err(Error::Protocol("peer closed during handshake")),
    Either::Right(Ok(Err(err))) => Err(err),
  }
}

/// One transport state of a MariaDB session.
enum WireState {
  /// Exact-read login state; over-reading would steal TLS handshake bytes.
  Raw {
    /// Underlying plain or userspace-TLS transport.
    io: IoStream,
    /// Bytes already handed to this state, only used by a resumed session.
    buf: Vec<u8>,
  },
  /// Operational framed state backed by the shared per-core buffer pool.
  Framed(FramedStream<IoStream, MariaDbCodec>),
}

/// Converts one driver failure into the crate error.
fn io_error(err: HioError) -> Error {
  Error::Io(StdIoError::from(err))
}

/// Converts one framed-channel failure into the crate error.
fn net_error(err: anydb_net::Error) -> Error {
  Error::Io(StdIoError::from(err))
}

/// Buffered packet reader and writer over one MariaDB transport.
pub struct MariaDbWire {
  state: WireState,
  peer: Option<SocketAddr>,
  tx_byte: u64,
}

impl MariaDbWire {
  /// Wraps one transport without any buffered prefix.
  ///
  /// The connection starts in the exact-read login state and switches to
  /// [`FramedStream`] once authentication completes.
  #[must_use]
  pub fn new(io: IoStream, peer: Option<SocketAddr>) -> Self {
    Self {
      state: WireState::Raw {
        io,
        buf: Vec::new(),
      },
      peer,
      tx_byte: 0,
    }
  }

  /// Wraps one resumed transport as an already authenticated framed channel.
  ///
  /// `prefix` holds the bytes an inline idle attempt already drained, so they
  /// are decoded before any further socket read.
  #[must_use]
  pub fn with_prefix(io: IoStream, peer: Option<SocketAddr>, prefix: &[u8]) -> Self {
    let pool = current_net_core().shared_pool();
    Self {
      state: WireState::Framed(FramedStream::with_prelude(io, frame_cfg(), pool, prefix)),
      peer,
      tx_byte: 0,
    }
  }

  /// Switches an authenticated connection to the pooled framed channel.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when the login state still holds bytes that
  /// were not consumed as a packet.
  pub fn into_framed(self) -> Result<Self> {
    match self.state {
      WireState::Framed(stream) => Ok(Self {
        state: WireState::Framed(stream),
        ..self
      }),
      WireState::Raw { io, buf } => {
        if !buf.is_empty() {
          return Err(Error::Protocol("login state still holds buffered bytes"));
        }
        Ok(Self {
          state: WireState::Framed(FramedStream::new(io, frame_cfg())),
          peer: self.peer,
          tx_byte: self.tx_byte,
        })
      }
    }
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
    match &self.state {
      WireState::Raw { io, .. } => io.is_tls(),
      WireState::Framed(stream) => stream.io().is_tls(),
    }
  }

  /// Whether the wire holds no buffered bytes and no partial message.
  ///
  /// Only such a connection can be dehydrated: parking it drops the receive
  /// buffer, so a pipelined command or half a frame would be lost.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    match &self.state {
      WireState::Raw { io, buf } => buf.is_empty() && !io.has_buffered_read(),
      WireState::Framed(stream) => {
        stream.buffered_in() == 0
          && stream.pending_out() == 0
          && !stream.is_poisoned()
          && !stream.io().has_buffered_read()
      }
    }
  }

  /// Detaches the transport for idle parking.
  ///
  /// A userspace TLS record machine can hold decrypted bytes below the wire
  /// buffer; parking such a transport would lose them, so the call reports
  /// [`Error::IdleWouldBlock`] instead.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when input is still buffered, and the
  /// transport failure of the dehydration.
  pub fn into_idle(self) -> Result<IdleFramed> {
    match self.state {
      WireState::Framed(stream) => stream.into_idle().map_err(net_error),
      WireState::Raw { io, buf } => {
        if !buf.is_empty() {
          return Err(Error::IdleWouldBlock);
        }
        let pool = current_net_core().shared_pool();
        let transport = io.into_idle(pool).map_err(net_error)?;
        Ok(IdleFramed {
          io: transport.io,
          tls: transport.tls,
          pool: transport.pool,
          cfg: frame_cfg(),
        })
      }
    }
  }
}

impl MariaDbWire {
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
    let WireState::Framed(stream) = &mut self.state else {
      return Err(Error::Protocol(
        "operational read requested before authentication",
      ));
    };
    let mut piece: Option<(Vec<u8>, u8)> = None;
    loop {
      let Some(frame) = stream.read_frame().await.map_err(net_error)? else {
        return if piece.is_some() {
          Err(Error::Protocol("peer closed inside a reassembled message"))
        } else {
          Ok(None)
        };
      };
      let seq = frame.tag;
      let payload = frame.body.to_vec();
      let more = payload.len() == MAX_PAYLOAD_LEN;
      if let Some((mut held, expected_seq)) = piece.take() {
        if seq != expected_seq {
          return Err(Error::Proto(ProtoError::SequenceMismatch {
            expected: expected_seq,
            got: seq,
          }));
        }
        let total = held.len().saturating_add(payload.len());
        if total > MAX_REASSEMBLED_MESSAGE {
          return Err(Error::Protocol("reassembled message is too large"));
        }
        held.extend_from_slice(&payload);
        if more {
          piece = Some((held, seq.wrapping_add(1)));
        } else {
          return Ok(Some((seq, held)));
        }
      } else if more {
        if payload.len() > MAX_REASSEMBLED_MESSAGE {
          return Err(Error::Protocol("reassembled message is too large"));
        }
        piece = Some((payload, seq.wrapping_add(1)));
      } else {
        if payload.len() > MAX_REASSEMBLED_MESSAGE {
          return Err(Error::Protocol("reassembled message is too large"));
        }
        return Ok(Some((seq, payload)));
      }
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
    let WireState::Raw { io, buf } = &mut self.state else {
      return Err(Error::Protocol("exact read requested on a framed channel"));
    };
    if !buf.is_empty() {
      return Err(Error::Protocol("handshake buffer is not empty"));
    }
    let head = io.read_exact(vec![0_u8; HEADER_LEN]).await;
    let (res, head) = head;
    res.map_err(io_error)?;
    let header = PacketHeader::decode(&head)?;
    let len = header.payload_len as usize;
    if len > MAX_HANDSHAKE_PACKET {
      return Err(Error::Protocol("handshake packet is too large"));
    }
    if len == 0 {
      return Ok(Some((header.sequence_id, Vec::new())));
    }
    let (res, payload) = io.read_exact(vec![0_u8; len]).await;
    res.map_err(io_error)?;
    Ok(Some((header.sequence_id, payload)))
  }

  /// Takes the plain transport out before a TLS upgrade.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when bytes are buffered or the transport is
  /// already encrypted.
  pub fn into_tcp(self) -> Result<TcpStream> {
    match self.state {
      WireState::Raw { io, buf } => {
        if !buf.is_empty() {
          return Err(Error::Protocol("bytes buffered before TLS upgrade"));
        }
        match io {
          IoStream::Tcp(stream) => Ok(stream),
          IoStream::Tls(_) | IoStream::Uds(_) => {
            Err(Error::Protocol("transport is already encrypted"))
          }
        }
      }
      WireState::Framed(_) => Err(Error::Protocol("connection is already framed")),
    }
  }

  /// Writes one logical packet starting at `seq`.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn write_packet(&mut self, payload: &[u8], seq: u8) -> Result<()> {
    match &mut self.state {
      WireState::Raw { io, .. } => {
        let mut raw = Vec::with_capacity(payload.len() + HEADER_LEN);
        for frame in PacketSplitter::new(payload, seq) {
          frame.encode_into(&mut raw);
        }
        let byte = raw.len() as u64;
        io.write_all(raw).await.0.map_err(io_error)?;
        io.flush().await.map_err(io_error)?;
        self.tx_byte = self.tx_byte.saturating_add(byte);
        Ok(())
      }
      WireState::Framed(stream) => {
        let mut byte = 0_usize;
        for frame in PacketSplitter::new(payload, seq) {
          byte = byte.saturating_add(frame.payload.len().saturating_add(HEADER_LEN));
          stream
            .push_frame(frame.header.sequence_id, frame.payload)
            .map_err(net_error)?;
        }
        stream.flush().await.map_err(net_error)?;
        self.tx_byte = self.tx_byte.saturating_add(byte as u64);
        Ok(())
      }
    }
  }

  /// Takes the number of wire bytes written since the previous call.
  #[inline]
  pub fn take_tx_byte(&mut self) -> u64 {
    take(&mut self.tx_byte)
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
  let mut out = Vec::with_capacity(DEPRECATE_EOF_MIN_LEN);
  OkPacket::deprecate_eof(status).encode(&mut out);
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
