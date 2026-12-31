//! Sequential ASN.1 DER tag-length-value reader.

/// ASN.1 tag of a `BOOLEAN`.
pub const TAG_BOOLEAN: u8 = 0x01;
/// ASN.1 tag of an `INTEGER`.
pub const TAG_INTEGER: u8 = 0x02;
/// ASN.1 tag of a `BIT STRING`.
pub const TAG_BIT_STRING: u8 = 0x03;
/// ASN.1 tag of an `OCTET STRING`.
pub const TAG_OCTET_STRING: u8 = 0x04;
/// ASN.1 tag of an `OBJECT IDENTIFIER`.
pub const TAG_OID: u8 = 0x06;
/// ASN.1 tag of a `UTCTime`.
pub const TAG_UTC_TIME: u8 = 0x17;
/// ASN.1 tag of a `GeneralizedTime`.
pub const TAG_GENERALIZED_TIME: u8 = 0x18;
/// ASN.1 tag of a `SEQUENCE`.
pub const TAG_SEQUENCE: u8 = 0x30;
/// ASN.1 tag of the explicit `[0]` `TBSCertificate.version` wrapper.
pub const TAG_VERSION: u8 = 0xa0;
/// ASN.1 tag of the explicit `[3]` `TBSCertificate.extensions` wrapper.
pub const TAG_EXTENSIONS: u8 = 0xa3;

/// Sequential ASN.1 DER reader over an immutable byte slice.
#[derive(Debug, Clone, Copy)]
pub struct DerCursor<'a> {
  buf: &'a [u8],
}

impl<'a> DerCursor<'a> {
  /// Starts reading DER TLV elements from `buf`.
  #[inline]
  #[must_use]
  pub const fn new(buf: &'a [u8]) -> Self {
    Self { buf }
  }

  /// Remaining unparsed bytes.
  #[inline]
  #[must_use]
  pub const fn remaining(&self) -> &'a [u8] {
    self.buf
  }

  /// Whether no unparsed bytes remain.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Reads one canonical `(tag, value)` DER TLV element.
  #[inline]
  pub fn tlv(&mut self) -> Option<(u8, &'a [u8])> {
    let (&tag, rest) = self.buf.split_first()?;
    let (len, rest) = der_len(rest)?;
    let (value, rest) = rest.split_at_checked(len)?;
    self.buf = rest;
    Some((tag, value))
  }

  /// Reads one canonical `(tag, full TLV)` DER element, including its header.
  #[inline]
  pub fn tlv_with_header(&mut self) -> Option<(u8, &'a [u8])> {
    let start = self.buf;
    let (&tag, rest) = self.buf.split_first()?;
    let (len, rest) = der_len(rest)?;
    let (_value, tail) = rest.split_at_checked(len)?;
    let total = start.len() - tail.len();
    self.buf = tail;
    Some((tag, &start[..total]))
  }
}

/// Decodes a canonical DER length and returns `(length, remaining)`.
///
/// Rejects indefinite lengths (`0x80`), lengths wider than four bytes, and
/// non-minimal long-form encodings.
#[inline]
pub fn der_len(buf: &[u8]) -> Option<(usize, &[u8])> {
  let (&first, rest) = buf.split_first()?;
  if first & 0x80 == 0 {
    return Some((usize::from(first), rest));
  }
  let cnt = usize::from(first & 0x7f);
  if cnt == 0 || cnt > 4 {
    return None;
  }
  let (head, rest) = rest.split_at_checked(cnt)?;
  if *head.first()? == 0 {
    return None;
  }
  let len = head
    .iter()
    .fold(0_usize, |acc, &byte| (acc << 8) | usize::from(byte));
  if len < 128 {
    return None;
  }
  Some((len, rest))
}
