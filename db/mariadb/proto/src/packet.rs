//! Physical packet framing and multi-packet message splitting.

use core::mem::size_of;

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, transmute};

use crate::error::{Error, Result};

/// Size of one MariaDB packet header.
pub const HEADER_LEN: usize = 4;

/// Fixed little-endian wire layout of [`PacketHeader`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PacketHeaderWire {
  payload_len: [u8; 3],
  sequence_id: u8,
}

const _: () = assert!(size_of::<PacketHeaderWire>() == HEADER_LEN);

/// Largest payload a single physical packet carries.
pub const MAX_PAYLOAD_LEN: usize = 0x00ff_ffff;

/// Default ceiling for one reassembled logical message.
pub const MAX_MESSAGE_LEN: usize = 0x4000_0000;

/// Decoded MariaDB packet header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketHeader {
  /// Payload length in bytes.
  pub payload_len: u32,
  /// Sequence id within the current command.
  pub sequence_id: u8,
}

impl PacketHeader {
  /// Decodes the header at the start of `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ShortHeader`] when fewer than [`HEADER_LEN`] bytes exist.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let (wire, _) = PacketHeaderWire::ref_from_prefix(buf).map_err(|_| Error::ShortHeader)?;
    let [lo, mid, hi] = wire.payload_len;
    Ok(Self {
      payload_len: u32::from_le_bytes([lo, mid, hi, 0]),
      sequence_id: wire.sequence_id,
    })
  }

  /// Encodes the header into its four wire bytes.
  #[must_use]
  pub const fn encode(self) -> [u8; HEADER_LEN] {
    transmute!(PacketHeaderWire {
      payload_len: [
        (self.payload_len & 0xff) as u8,
        ((self.payload_len >> 8) & 0xff) as u8,
        ((self.payload_len >> 16) & 0xff) as u8,
      ],
      sequence_id: self.sequence_id,
    })
  }

  /// Wire length of the frame this header announces.
  #[must_use]
  pub const fn frame_len(self) -> usize {
    HEADER_LEN + self.payload_len as usize
  }
}

/// One physical frame borrowed from the logical payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketFrame<'a> {
  /// Frame header.
  pub header: PacketHeader,
  /// Frame payload.
  pub payload: &'a [u8],
}

impl PacketFrame<'_> {
  /// Appends the header and the payload to `out`.
  pub fn encode_into(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.header.encode());
    out.extend_from_slice(self.payload);
  }
}

/// Splits one logical message into physical packets.
///
/// A payload whose length is an exact multiple of [`MAX_PAYLOAD_LEN`], and the
/// empty payload, emit a trailing zero-length frame so the peer can detect the
/// end of the message.
#[derive(Debug, Clone)]
pub struct PacketSplitter<'a> {
  payload: &'a [u8],
  offset: usize,
  sequence_id: u8,
  terminator: bool,
}

impl<'a> PacketSplitter<'a> {
  /// Creates a splitter starting at `sequence_id`.
  #[must_use]
  pub fn new(payload: &'a [u8], sequence_id: u8) -> Self {
    Self {
      payload,
      offset: 0,
      sequence_id,
      terminator: payload.is_empty() || payload.len().is_multiple_of(MAX_PAYLOAD_LEN),
    }
  }
}

impl<'a> Iterator for PacketSplitter<'a> {
  type Item = PacketFrame<'a>;

  fn next(&mut self) -> Option<Self::Item> {
    let remaining = self.payload.len() - self.offset;
    if remaining > 0 {
      let take = remaining.min(MAX_PAYLOAD_LEN);
      let payload = &self.payload[self.offset..self.offset + take];
      self.offset += take;
      let header = PacketHeader {
        payload_len: take as u32,
        sequence_id: self.sequence_id,
      };
      self.sequence_id = self.sequence_id.wrapping_add(1);
      return Some(PacketFrame { header, payload });
    }
    if self.terminator {
      self.terminator = false;
      let header = PacketHeader {
        payload_len: 0,
        sequence_id: self.sequence_id,
      };
      self.sequence_id = self.sequence_id.wrapping_add(1);
      return Some(PacketFrame {
        header,
        payload: &[],
      });
    }
    None
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    let left =
      (self.payload.len() - self.offset).div_ceil(MAX_PAYLOAD_LEN) + usize::from(self.terminator);
    (left, Some(left))
  }
}

/// Reassembles physical packets into complete logical messages.
#[derive(Debug)]
pub struct PacketAssembler {
  buf: Vec<u8>,
  head: usize,
  piece: Vec<u8>,
  assembling: bool,
  expected_seq: Option<u8>,
  max_message_len: usize,
}

impl PacketAssembler {
  /// Creates an assembler with [`MAX_MESSAGE_LEN`].
  #[must_use]
  pub fn new() -> Self {
    Self::with_max_message_len(MAX_MESSAGE_LEN)
  }

  /// Creates an assembler with an explicit logical message ceiling.
  #[must_use]
  pub fn with_max_message_len(max_message_len: usize) -> Self {
    Self {
      buf: Vec::new(),
      head: 0,
      piece: Vec::new(),
      assembling: false,
      expected_seq: None,
      max_message_len,
    }
  }

  /// Appends bytes read from the socket.
  ///
  /// # Errors
  ///
  /// Returns [`Error::MessageTooLarge`] when the backlog exceeds the ceiling.
  pub fn feed(&mut self, chunk: &[u8]) -> Result<()> {
    if self.head > 0 {
      self.buf.drain(..self.head);
      self.head = 0;
    }
    let total = self.buf.len().saturating_add(chunk.len());
    let cap = self
      .max_message_len
      .saturating_add(MAX_PAYLOAD_LEN.saturating_mul(2) + HEADER_LEN);
    if total > cap {
      return Err(Error::MessageTooLarge(total));
    }
    self.buf.extend_from_slice(chunk);
    Ok(())
  }

  /// Bytes received but not yet consumed.
  #[must_use]
  pub fn buffered_len(&self) -> usize {
    self.buf.len() - self.head
  }

  /// Takes one complete logical message.
  ///
  /// The returned slice borrows the assembler until the next call to
  /// [`Self::feed`] or [`Self::take_message`].
  ///
  /// # Errors
  ///
  /// Returns an error for a broken sequence chain or an oversized message.
  pub fn take_message(&mut self) -> Result<Option<&[u8]>> {
    loop {
      let raw = &self.buf[self.head..];
      if raw.len() < HEADER_LEN {
        return Ok(None);
      }
      let header = PacketHeader::decode(raw)?;
      if raw.len() < header.frame_len() {
        return Ok(None);
      }
      let payload_start = self.head + HEADER_LEN;
      let payload_len = header.payload_len as usize;
      if !self.assembling {
        if payload_len < MAX_PAYLOAD_LEN {
          if payload_len > self.max_message_len {
            return Err(Error::MessageTooLarge(payload_len));
          }
          self.head += header.frame_len();
          return Ok(Some(&self.buf[payload_start..payload_start + payload_len]));
        }
        self.assembling = true;
        self.piece.clear();
        self.expected_seq = Some(header.sequence_id);
      }
      if let Some(expected) = self.expected_seq
        && header.sequence_id != expected
      {
        return Err(Error::SequenceMismatch {
          expected,
          got: header.sequence_id,
        });
      }
      self.expected_seq = Some(header.sequence_id.wrapping_add(1));
      let total = self.piece.len().saturating_add(payload_len);
      if total > self.max_message_len {
        return Err(Error::MessageTooLarge(total));
      }
      self
        .piece
        .extend_from_slice(&self.buf[payload_start..payload_start + payload_len]);
      self.head += header.frame_len();
      if payload_len < MAX_PAYLOAD_LEN {
        self.assembling = false;
        self.expected_seq = None;
        return Ok(Some(&self.piece));
      }
    }
  }
}

impl Default for PacketAssembler {
  fn default() -> Self {
    Self::new()
  }
}

/// Rejects payloads that exceed one physical packet.
///
/// # Errors
///
/// Returns [`Error::PayloadTooLarge`] above [`MAX_PAYLOAD_LEN`].
pub fn validate_payload_len(payload_len: usize) -> Result<()> {
  if payload_len > MAX_PAYLOAD_LEN {
    return Err(Error::PayloadTooLarge(payload_len));
  }
  Ok(())
}
