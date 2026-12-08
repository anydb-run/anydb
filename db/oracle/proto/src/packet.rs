//! Oracle Net packet header, packet kinds and SDU fragmentation codec.

use core::mem::size_of;

use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U16,
};

use crate::{Error, Result};

/// Length of every TNS packet header.
pub const TNS_HEADER_LEN: usize = 8;

/// Fixed big-endian wire layout of [`TnsHeader`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct TnsHeaderWire {
  total_len: U16,
  checksum: U16,
  kind: u8,
  reserved: u8,
  header_checksum: U16,
}

const _: () = assert!(size_of::<TnsHeaderWire>() == TNS_HEADER_LEN);

/// Connect packet carrying the client handshake.
pub const TNS_CONNECT: u8 = 1;
/// Accept packet returned during the handshake.
pub const TNS_ACCEPT: u8 = 2;
/// Acknowledge packet.
pub const TNS_ACK: u8 = 3;
/// Refuse packet closing the handshake without a session.
pub const TNS_REFUSE: u8 = 4;
/// Redirect packet pointing the client at another listener.
pub const TNS_REDIRECT: u8 = 5;
/// Data packet carrying a TTC message.
pub const TNS_DATA: u8 = 6;
/// Null keep-alive packet.
pub const TNS_NULL: u8 = 9;
/// Abort packet terminating the connection immediately.
pub const TNS_ABORT: u8 = 10;
/// Resend packet asking the peer to retransmit.
pub const TNS_RESEND: u8 = 11;
/// Marker packet used for break and reset.
pub const TNS_MARKER: u8 = 12;

/// Default session data unit negotiated by Oracle clients.
pub const TNS_DEFAULT_SDU: u16 = 8192;
/// Default transmission data unit negotiated by Oracle clients.
pub const TNS_DEFAULT_TDU: u16 = 32_767;
/// Protocol version that first negotiates the 32-bit TTC length extension.
pub const TNS_VERSION_315: u16 = 315;
/// Protocol version AnyDB advertises in the connect and accept handshake.
pub const TNS_VERSION_DESIRED: u16 = 316;
/// Oldest compatible protocol version AnyDB accepts.
pub const TNS_VERSION_COMPAT: u16 = 300;
/// Oracle character set identifier for `AL32UTF8`.
pub const TNS_CHARSET_AL32UTF8: u16 = 873;
/// Absolute ceiling of one reassembled TNS/TTC payload.
pub const MAX_TNS_PACKET: usize = 2 * 1024 * 1024;
/// Absolute ceiling of one connect descriptor.
pub const MAX_TNS_CONNECT_DATA: usize = 64 * 1024;

/// Discriminant of every packet kind this codec understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TnsKind {
  /// Client handshake.
  Connect,
  /// Server handshake response.
  Accept,
  /// Acknowledge.
  Ack,
  /// Handshake refusal.
  Refuse,
  /// Redirect to another listener.
  Redirect,
  /// TTC payload.
  Data,
  /// Keep-alive.
  Null,
  /// Immediate abort.
  Abort,
  /// Retransmission request.
  Resend,
  /// Break or reset marker.
  Marker,
}

impl TnsKind {
  /// Wire discriminant of this packet kind.
  #[inline]
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    match self {
      Self::Connect => TNS_CONNECT,
      Self::Accept => TNS_ACCEPT,
      Self::Ack => TNS_ACK,
      Self::Refuse => TNS_REFUSE,
      Self::Redirect => TNS_REDIRECT,
      Self::Data => TNS_DATA,
      Self::Null => TNS_NULL,
      Self::Abort => TNS_ABORT,
      Self::Resend => TNS_RESEND,
      Self::Marker => TNS_MARKER,
    }
  }

  /// Decodes a wire discriminant, rejecting kinds TNS does not define.
  #[inline]
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      TNS_CONNECT => Some(Self::Connect),
      TNS_ACCEPT => Some(Self::Accept),
      TNS_ACK => Some(Self::Ack),
      TNS_REFUSE => Some(Self::Refuse),
      TNS_REDIRECT => Some(Self::Redirect),
      TNS_DATA => Some(Self::Data),
      TNS_NULL => Some(Self::Null),
      TNS_ABORT => Some(Self::Abort),
      TNS_RESEND => Some(Self::Resend),
      TNS_MARKER => Some(Self::Marker),
      _ => None,
    }
  }

  /// Whether this packet carries TTC data.
  #[inline]
  #[must_use]
  pub const fn is_data(self) -> bool {
    matches!(self, Self::Data)
  }
}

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

  /// Builds a header whose payload is exactly `payload_len` bytes long.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PacketTooLarge`] when the packet cannot fit the 16-bit
  /// length field or the crate ceiling.
  pub fn for_payload(kind: TnsKind, payload_len: usize) -> Result<Self> {
    let total_len = TNS_HEADER_LEN
      .checked_add(payload_len)
      .ok_or(Error::PacketTooLarge {
        len: usize::MAX,
        max: usize::from(u16::MAX),
      })?;
    let max = MAX_TNS_PACKET.min(usize::from(u16::MAX));
    if total_len > max {
      return Err(Error::PacketTooLarge {
        len: total_len,
        max,
      });
    }
    let total_len = u16::try_from(total_len).map_err(|_| Error::PacketTooLarge {
      len: total_len,
      max,
    })?;
    Ok(Self::new(kind.as_u8(), total_len))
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

  /// Packet kind, or `None` when the discriminant is unknown.
  #[inline]
  #[must_use]
  pub const fn packet_kind(self) -> Option<TnsKind> {
    TnsKind::from_u8(self.kind)
  }

  /// Decodes a header from the first [`TNS_HEADER_LEN`] bytes of `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ShortHeader`] when fewer than [`TNS_HEADER_LEN`] bytes
  /// are available, or [`Error::BadLength`] when the declared packet length is
  /// shorter than the header itself.
  pub fn parse(buf: &[u8]) -> Result<Self> {
    let (wire, _) =
      TnsHeaderWire::ref_from_prefix(buf).map_err(|_| Error::ShortHeader(buf.len()))?;
    let total_len = wire.total_len.get();
    if usize::from(total_len) < TNS_HEADER_LEN {
      return Err(Error::BadLength(total_len));
    }
    Ok(Self {
      total_len,
      checksum: wire.checksum.get(),
      kind: wire.kind,
      reserved: wire.reserved,
      header_checksum: wire.header_checksum.get(),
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
    let wire = TnsHeaderWire {
      total_len: U16::new(self.total_len),
      checksum: U16::new(self.checksum),
      kind: self.kind,
      reserved: self.reserved,
      header_checksum: U16::new(self.header_checksum),
    };
    wire
      .write_to_prefix(out)
      .map_err(|_| Error::ShortHeader(available))
  }
}

/// One decoded TNS packet borrowing its payload from the input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TnsPacket<'a> {
  /// Decoded header.
  pub header: TnsHeader,
  /// Payload following the header.
  pub body: &'a [u8],
}

impl<'a> TnsPacket<'a> {
  /// Decodes one complete packet and validates its kind and ceiling.
  ///
  /// # Errors
  ///
  /// Returns the header, truncation, unknown-kind or size failure.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let (header, body) = split_packet_checked(buf)?;
    Ok(Self { header, body })
  }

  /// Appends the wire encoding of this packet to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadLength`] when the header contradicts the payload or
  /// [`Error::PacketTooLarge`] when the packet exceeds the ceiling.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    if usize::from(self.header.total_len) != TNS_HEADER_LEN + self.body.len() {
      return Err(Error::BadLength(self.header.total_len));
    }
    let kind = self
      .header
      .packet_kind()
      .ok_or(Error::BadPacketType(self.header.kind))?;
    write_packet(kind, self.body, out)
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

/// Splits one packet and rejects kinds the TNS envelope does not define.
///
/// # Errors
///
/// Adds [`Error::BadPacketType`] and [`Error::PacketTooLarge`] to the failures
/// of [`split_packet`].
pub fn split_packet_checked(buf: &[u8]) -> Result<(TnsHeader, &[u8])> {
  let (header, body) = split_packet_bounded(buf, MAX_TNS_PACKET)?;
  if TnsKind::from_u8(header.kind).is_none() {
    return Err(Error::BadPacketType(header.kind));
  }
  Ok((header, body))
}

/// Splits one packet and enforces an explicit total-length ceiling.
///
/// # Errors
///
/// Adds [`Error::PacketTooLarge`] to the failures of [`split_packet`].
pub fn split_packet_bounded(buf: &[u8], max_len: usize) -> Result<(TnsHeader, &[u8])> {
  let header = TnsHeader::parse(buf)?;
  let total_len = usize::from(header.total_len);
  if total_len > max_len {
    return Err(Error::PacketTooLarge {
      len: total_len,
      max: max_len,
    });
  }
  let body = buf
    .get(TNS_HEADER_LEN..total_len)
    .ok_or(Error::TruncatedPacket {
      need: total_len,
      got: buf.len(),
    })?;
  Ok((header, body))
}

/// Splits one packet of an expected kind.
///
/// # Errors
///
/// Adds [`Error::BadPacketType`] to the failures of [`split_packet_checked`].
pub fn split_packet_kind(buf: &[u8], kind: TnsKind) -> Result<(TnsHeader, &[u8])> {
  let (header, body) = split_packet_checked(buf)?;
  if header.kind != kind.as_u8() {
    return Err(Error::BadPacketType(header.kind));
  }
  Ok((header, body))
}

/// Appends one TNS packet with `payload` to `out`.
///
/// # Errors
///
/// Returns [`Error::PacketTooLarge`] when `payload` cannot fit one packet.
pub fn write_packet(kind: TnsKind, payload: &[u8], out: &mut Vec<u8>) -> Result<()> {
  let header = TnsHeader::for_payload(kind, payload.len())?;
  let start = out.len();
  out.resize(start + usize::from(header.total_len), 0);
  let Some(slot) = out.get_mut(start..) else {
    return Err(Error::PacketTooLarge {
      len: payload.len(),
      max: MAX_TNS_PACKET,
    });
  };
  header.encode(slot)?;
  let body = slot
    .get_mut(TNS_HEADER_LEN..)
    .ok_or(Error::BadLength(header.total_len))?;
  body.copy_from_slice(payload);
  Ok(())
}

/// Allocates the wire encoding of one TNS packet.
///
/// # Errors
///
/// Returns the same failures as [`write_packet`].
pub fn encode_packet(kind: TnsKind, payload: &[u8]) -> Result<Vec<u8>> {
  let header = TnsHeader::for_payload(kind, payload.len())?;
  let mut out = Vec::with_capacity(usize::from(header.total_len));
  write_packet(kind, payload, &mut out)?;
  Ok(out)
}

/// Splits one payload into packets no larger than `sdu` and appends them.
///
/// Returns the number of packets written. An empty payload writes nothing.
///
/// # Errors
///
/// Returns [`Error::BadSdu`] for an unusable SDU, or the failures of
/// [`write_packet`].
pub fn fragment_into(
  kind: TnsKind,
  payload: &[u8],
  sdu: usize,
  out: &mut Vec<u8>,
) -> Result<usize> {
  if sdu <= TNS_HEADER_LEN || sdu > MAX_TNS_PACKET.min(usize::from(u16::MAX)) {
    return Err(Error::BadSdu(sdu));
  }
  let chunk_len = sdu - TNS_HEADER_LEN;
  let mut cnt = 0;
  for chunk in payload.chunks(chunk_len) {
    write_packet(kind, chunk, out)?;
    cnt += 1;
  }
  Ok(cnt)
}
