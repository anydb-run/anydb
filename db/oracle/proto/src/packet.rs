//! Oracle Net packet header codec.

use crate::{Error, Result};

/// Length of every TNS packet header.
pub const TNS_HEADER_LEN: usize = 8;

/// Connect packet carrying the client handshake.
pub const TNS_CONNECT: u8 = 1;
/// Accept packet returned during the handshake.
pub const TNS_ACCEPT: u8 = 2;
/// Acknowledge packet.
pub const TNS_ACK: u8 = 3;
/// Refuse packet closing the handshake without a session.
pub const TNS_REFUSE: u8 = 4;
/// Data packet carrying a TTC message.
pub const TNS_DATA: u8 = 6;
/// Null keep-alive packet.
pub const TNS_NULL: u8 = 9;
/// Marker packet used for break and reset.
pub const TNS_MARKER: u8 = 12;

/// Big-endian TNS packet header.
///
/// The wire layout is the 16-bit total packet length, the 16-bit packet
/// checksum, the packet type, one reserved byte and the 16-bit header checksum.
/// The length counts the header itself, so it is never below
/// [`TNS_HEADER_LEN`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TnsHeader {
  /// Total byte length of the packet, including this header.
  pub total_len: u16,
  /// Packet checksum, zero when checksums are disabled.
  pub checksum: u16,
  /// Packet type discriminant such as [`TNS_DATA`].
  pub kind: u8,
  /// Reserved byte, zero on every packet this crate emits.
  pub reserved: u8,
  /// Header checksum, zero when checksums are disabled.
  pub header_checksum: u16,
}

impl TnsHeader {
  /// Builds an unchecked, checksum-free header of `kind` whose packet,
  /// header included, spans `total_len` bytes.
  #[inline]
  #[must_use]
  pub const fn new(kind: u8, total_len: u16) -> Self {
    Self {
      total_len,
      checksum: 0,
      kind,
      reserved: 0,
      header_checksum: 0,
    }
  }

  /// Byte length of the payload following this header.
  #[inline]
  #[must_use]
  pub fn payload_len(&self) -> usize {
    usize::from(self.total_len).saturating_sub(TNS_HEADER_LEN)
  }

  /// Whether this packet carries TTC data.
  #[inline]
  #[must_use]
  pub const fn is_data(self) -> bool {
    self.kind == TNS_DATA
  }

  /// Decodes a header from the first [`TNS_HEADER_LEN`] bytes of `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ShortHeader`] when fewer than [`TNS_HEADER_LEN`] bytes
  /// are available, or [`Error::BadLength`] when the declared packet length is
  /// shorter than the header itself.
  pub fn parse(buf: &[u8]) -> Result<Self> {
    let raw: [u8; TNS_HEADER_LEN] = buf
      .get(..TNS_HEADER_LEN)
      .ok_or(Error::ShortHeader(buf.len()))?
      .try_into()
      .map_err(|_| Error::ShortHeader(buf.len()))?;
    let [len_hi, len_lo, ck_hi, ck_lo, kind, reserved, hc_hi, hc_lo] = raw;
    let total_len = u16::from_be_bytes([len_hi, len_lo]);
    if usize::from(total_len) < TNS_HEADER_LEN {
      return Err(Error::BadLength(total_len));
    }
    Ok(Self {
      total_len,
      checksum: u16::from_be_bytes([ck_hi, ck_lo]),
      kind,
      reserved,
      header_checksum: u16::from_be_bytes([hc_hi, hc_lo]),
    })
  }

  /// Encodes this header into the first [`TNS_HEADER_LEN`] bytes of `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ShortHeader`] when `out` cannot hold a full header, or
  /// [`Error::BadLength`] when [`Self::total_len`] cannot cover the header.
  pub fn encode(self, out: &mut [u8]) -> Result<()> {
    if usize::from(self.total_len) < TNS_HEADER_LEN {
      return Err(Error::BadLength(self.total_len));
    }
    let available = out.len();
    let dst = out
      .get_mut(..TNS_HEADER_LEN)
      .ok_or(Error::ShortHeader(available))?;
    let [len_hi, len_lo] = self.total_len.to_be_bytes();
    let [ck_hi, ck_lo] = self.checksum.to_be_bytes();
    let [hc_hi, hc_lo] = self.header_checksum.to_be_bytes();
    dst.copy_from_slice(&[
      len_hi,
      len_lo,
      ck_hi,
      ck_lo,
      self.kind,
      self.reserved,
      hc_hi,
      hc_lo,
    ]);
    Ok(())
  }
}

/// Splits one complete TNS packet into its header and payload slice.
///
/// # Errors
///
/// Returns [`Error::ShortHeader`] when `buf` is shorter than a header,
/// [`Error::BadLength`] when the declared length cannot cover the header, or
/// [`Error::TruncatedPacket`] when the declared packet is incomplete.
pub fn split_packet(buf: &[u8]) -> Result<(TnsHeader, &[u8])> {
  let header = TnsHeader::parse(buf)?;
  let end = usize::from(header.total_len);
  let body = buf.get(TNS_HEADER_LEN..end).ok_or(Error::TruncatedPacket {
    need: end,
    got: buf.len(),
  })?;
  Ok((header, body))
}
