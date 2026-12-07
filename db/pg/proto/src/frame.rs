//! Incremental frame splitter for coalesced and fragmented TCP reads.

use crate::{
  be::BeMessage,
  buf::{startup_len, tagged_len},
  error::{ProtoError, Result},
  fe::{AuthKind, FeMessage},
  limit::{MAX_FRAME_LEN, MAX_STARTUP_PACKET_LEN, MAX_UNAUTH_FRAME_LEN},
  startup::FeStartupPacket,
};

/// First byte of a TLS ClientHello record.
const TLS_HELLO_BYTE: u8 = 0x16;

/// Accumulates a byte stream and yields complete protocol frames.
///
/// The decoder owns the buffer, so a returned message borrows it until the
/// caller drops the message and calls the decoder again. That keeps payloads
/// zero-copy while still supporting arbitrary fragmentation and coalescing.
#[derive(Debug)]
pub struct FrameDecoder {
  buf: Vec<u8>,
  head: usize,
  max_frame_len: usize,
  /// Set while inbound frames are still limited to [`MAX_UNAUTH_FRAME_LEN`].
  unauth: bool,
}

impl FrameDecoder {
  /// Creates an authenticated decoder with an explicit per-frame limit.
  ///
  /// The limit applies to tagged messages. Startup packets always use
  /// [`MAX_STARTUP_PACKET_LEN`]. A peer still in its password exchange must be
  /// restricted with [`Self::limit_unauth`] first.
  #[inline]
  pub fn new(max_frame_len: usize) -> Self {
    Self {
      buf: Vec::new(),
      head: 0,
      max_frame_len,
      unauth: false,
    }
  }

  /// Creates an authenticated decoder with [`MAX_FRAME_LEN`].
  #[inline]
  pub fn with_default_limit() -> Self {
    Self::new(MAX_FRAME_LEN)
  }

  /// Per-frame byte limit.
  #[inline]
  pub fn max_frame_len(&self) -> usize {
    self.max_frame_len
  }

  /// Restricts inbound frames to [`MAX_UNAUTH_FRAME_LEN`] until
  /// [`Self::mark_authenticated`] lifts the cap.
  ///
  /// A listener calls this before the password and SASL exchange so a hostile
  /// peer cannot make the decoder buffer an oversized frame.
  #[inline]
  pub fn limit_unauth(&mut self) {
    self.unauth = true;
  }

  /// Lifts the pre-authentication frame cap.
  #[inline]
  pub fn mark_authenticated(&mut self) {
    self.unauth = false;
  }

  /// Per-frame byte limit of the current authentication stage.
  #[inline]
  fn frame_limit(&self) -> usize {
    if self.unauth {
      self.max_frame_len.min(MAX_UNAUTH_FRAME_LEN)
    } else {
      self.max_frame_len
    }
  }

  /// Appends bytes read from the socket.
  ///
  /// The backlog is capped at two frames so a peer cannot grow the buffer
  /// without sending complete messages, while still allowing a tight read to
  /// carry several coalesced frames.
  pub fn feed(&mut self, chunk: &[u8]) -> Result<()> {
    if self.head > 0 {
      self.buf.drain(..self.head);
      self.head = 0;
    }
    let total = self.buf.len().saturating_add(chunk.len());
    let cap = self.frame_limit().saturating_mul(2);
    if total > cap {
      return Err(ProtoError::LengthLimit {
        what: "buffered bytes",
        len: total,
      });
    }
    self.buf.extend_from_slice(chunk);
    Ok(())
  }

  /// Bytes received but not yet consumed.
  #[inline]
  pub fn buffered_len(&self) -> usize {
    self.buf.len() - self.head
  }

  /// Whether no bytes are buffered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buffered_len() == 0
  }

  /// Drops every buffered byte.
  #[inline]
  pub fn clear(&mut self) {
    self.buf.clear();
    self.head = 0;
  }

  /// Takes one complete tagged frame including its tag and length field.
  ///
  /// Returns `Ok(None)` when no complete frame is buffered yet.
  pub fn take_frame(&mut self) -> Result<Option<&[u8]>> {
    let raw = &self.buf[self.head..];
    let Some(total) = tagged_len(raw, self.frame_limit())? else {
      return Ok(None);
    };
    let frame = &raw[..total];
    self.head += total;
    Ok(Some(frame))
  }

  /// Takes one complete frontend message.
  ///
  /// While the decoder is in pre-authentication mode every frontend message is
  /// capped at [`MAX_UNAUTH_FRAME_LEN`], so a hostile peer cannot force a large
  /// allocation before the password exchange.
  pub fn take_fe(&mut self, auth: AuthKind) -> Result<Option<FeMessage<'_>>> {
    let raw = &self.buf[self.head..];
    let Some(total) = tagged_len(raw, self.frame_limit())? else {
      return Ok(None);
    };
    let message = FeMessage::parse_body(raw[0], &raw[5..total], auth)?;
    self.head += total;
    Ok(Some(message))
  }

  /// Takes one complete backend message.
  pub fn take_be(&mut self) -> Result<Option<BeMessage<'_>>> {
    let raw = &self.buf[self.head..];
    let Some(total) = tagged_len(raw, self.frame_limit())? else {
      return Ok(None);
    };
    let message = BeMessage::parse_body(raw[0], &raw[5..total])?;
    self.head += total;
    Ok(Some(message))
  }

  /// Takes one complete startup packet.
  ///
  /// A direct TLS ClientHello yields [`FeStartupPacket::SslRequest`] with
  /// `direct = true` and leaves the bytes buffered for the TLS layer.
  pub fn take_startup(&mut self) -> Result<Option<FeStartupPacket<'_>>> {
    let raw = &self.buf[self.head..];
    if raw.first() == Some(&TLS_HELLO_BYTE) {
      return Ok(Some(FeStartupPacket::SslRequest { direct: true }));
    }
    let Some(total) = startup_len(raw, MAX_STARTUP_PACKET_LEN)? else {
      return Ok(None);
    };
    let packet = FeStartupPacket::parse_one(&raw[..total])?;
    self.head += total;
    Ok(Some(packet))
  }
}

impl Default for FrameDecoder {
  #[inline]
  fn default() -> Self {
    Self::with_default_limit()
  }
}
