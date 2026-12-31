//! Zero-dependency validated views over `tsvector` and `tsquery` wire bytes.
//!
//! The layouts match `fts_kernel`'s compact encodings byte for byte:
//! sorted shared-prefix lexemes with delta-encoded positions for `tsvector`,
//! and pre-order operator tags for `tsquery`. Validation is iterative and
//! bounded so untrusted bytes cannot exhaust the stack or allocate on the
//! node count advertised by the input.

use core::str::from_utf8;

use crate::error::{TypeErr, TypeResult};

/// Maximum encoded byte length of a canonical unsigned 64-bit LEB128 varint.
const MAX_VARINT_LEN: usize = 10;

/// Nibble value marking a length whose remainder follows as a varint.
const NIBBLE_ESCAPE: u8 = 15;

/// Mask extracting the lower 4-bit nibble of a header byte.
const NIBBLE_MASK: u8 = 0x0f;

/// Largest position accepted by `tsvector` positions.
const POSITION_MAX: u16 = 16_383;

/// Maximum operator nesting accepted for a `tsquery`.
const MAX_QUERY_DEPTH: usize = 256;

/// Maximum `tsquery` node count accepted from untrusted bytes.
const MAX_QUERY_NODE: usize = 2_048;

/// Pre-order `tsquery` operator tags.
const QUERY_OP_LEXEME: u8 = 0x01;
const QUERY_OP_PREFIX: u8 = 0x02;
const QUERY_OP_WEIGHTED: u8 = 0x03;
const QUERY_OP_AND: u8 = 0x04;
const QUERY_OP_OR: u8 = 0x05;
const QUERY_OP_NOT: u8 = 0x06;
const QUERY_OP_PHRASE: u8 = 0x07;
const QUERY_OP_PHRASE_RANGE: u8 = 0x08;

/// Bounds-checked cursor over an immutable byte slice.
#[derive(Debug, Clone, Copy)]
struct VarReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> VarReader<'a> {
  /// Creates a reader positioned at the start of `data`.
  #[inline]
  const fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  /// Bytes remaining after the current cursor position.
  #[inline]
  const fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  /// Reads the next `len` bytes, rejecting overflow or truncation.
  #[inline]
  fn take(&mut self, len: usize) -> TypeResult<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(TypeErr::Overflow)?;
    let raw = self.data.get(self.pos..end).ok_or(TypeErr::Truncated)?;
    self.pos = end;
    Ok(raw)
  }

  /// Reads one byte.
  #[inline]
  fn u8(&mut self) -> TypeResult<u8> {
    let byte = *self.data.get(self.pos).ok_or(TypeErr::Truncated)?;
    self.pos += 1;
    Ok(byte)
  }

  /// Reads one canonical unsigned LEB128 varint.
  fn var_u64(&mut self) -> TypeResult<u64> {
    let mut value = 0_u64;
    let mut shift = 0_u32;
    for _ in 0..MAX_VARINT_LEN {
      let byte = self.u8()?;
      if shift != 0 && byte == 0 {
        return Err(TypeErr::InvalidValue("non-canonical varint"));
      }
      if shift == 63 && byte > 1 {
        return Err(TypeErr::Overflow);
      }
      value |= u64::from(byte & 0x7f) << shift;
      if byte & 0x80 == 0 {
        return Ok(value);
      }
      shift += 7;
    }
    Err(TypeErr::Overflow)
  }

  /// Reads one canonical unsigned LEB128 varint that fits `usize`.
  #[inline]
  fn var_usize(&mut self) -> TypeResult<usize> {
    usize::try_from(self.var_u64()?).map_err(|_| TypeErr::Overflow)
  }
}

/// Reads a nibble-coded length, consuming a trailing varint when escaped.
fn read_nibble_len(reader: &mut VarReader<'_>, nibble: u8) -> TypeResult<usize> {
  if nibble != NIBBLE_ESCAPE {
    return Ok(usize::from(nibble));
  }
  let tail = reader.var_usize()?;
  tail
    .checked_add(usize::from(NIBBLE_ESCAPE))
    .ok_or(TypeErr::Overflow)
}

/// Validates a `tsvector` wire buffer against `fts_kernel::TsVector::encode`.
fn validate_tsvector(raw: &[u8]) -> TypeResult<()> {
  if raw.is_empty() {
    return Err(TypeErr::Truncated);
  }
  let mut reader = VarReader::new(raw);
  let lexeme_cnt = reader.var_usize()?;
  let mut text_buf: Vec<u8> = Vec::new();
  for idx in 0..lexeme_cnt {
    let header = reader.u8()?;
    let shared_prefix_len = read_nibble_len(&mut reader, header >> 4)?;
    let suffix_len = read_nibble_len(&mut reader, header & NIBBLE_MASK)?;
    if shared_prefix_len > text_buf.len() {
      return Err(TypeErr::InvalidValue("tsvector shared prefix"));
    }
    if shared_prefix_len == 0 && suffix_len == 0 {
      return Err(TypeErr::InvalidValue("empty tsvector lexeme"));
    }
    let suffix_raw = reader.take(suffix_len)?;
    let prefix_tail = text_buf
      .get(shared_prefix_len..)
      .ok_or(TypeErr::InvalidValue("tsvector shared prefix"))?;
    if idx != 0 && prefix_tail >= suffix_raw {
      return Err(TypeErr::InvalidValue("unsorted tsvector lexeme"));
    }
    text_buf.truncate(shared_prefix_len);
    text_buf.extend_from_slice(suffix_raw);
    from_utf8(&text_buf).map_err(|_| TypeErr::InvalidUtf8)?;
    let pos_cnt = reader.var_usize()?;
    if pos_cnt > usize::from(POSITION_MAX) || pos_cnt > reader.remaining() {
      return Err(TypeErr::InvalidValue("tsvector positions"));
    }
    if pos_cnt == 0 {
      let weight = reader.u8()?;
      if !matches!(weight, b'A'..=b'D') {
        return Err(TypeErr::InvalidValue("invalid tsvector weight"));
      }
      continue;
    }
    let mut prev_pos = 0_u16;
    for _ in 0..pos_cnt {
      let encoded = reader.var_u64()?;
      let delta = encoded >> 2;
      if delta == 0 {
        return Err(TypeErr::InvalidValue("tsvector position out of range"));
      }
      let next = u64::from(prev_pos)
        .checked_add(delta)
        .ok_or(TypeErr::InvalidValue("tsvector position out of range"))?;
      if next > u64::from(POSITION_MAX) {
        return Err(TypeErr::InvalidValue("tsvector position out of range"));
      }
      let position =
        u16::try_from(next).map_err(|_| TypeErr::InvalidValue("tsvector position out of range"))?;
      prev_pos = position;
    }
  }
  if reader.remaining() != 0 {
    return Err(TypeErr::InvalidValue("trailing tsvector bytes"));
  }
  Ok(())
}

/// Borrowed zero-copy view over a validated `tsvector` wire buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TsVectorRef<'a>(&'a [u8]);

impl<'a> TsVectorRef<'a> {
  /// Validates `raw` and wraps it as a `tsvector` view.
  pub fn from_wire(raw: &'a [u8]) -> TypeResult<Self> {
    validate_tsvector(raw)?;
    Ok(Self(raw))
  }

  /// Number of lexemes declared by the wire header.
  pub fn lexeme_cnt(&self) -> TypeResult<usize> {
    if self.0.is_empty() {
      return Err(TypeErr::Truncated);
    }
    VarReader::new(self.0).var_usize()
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub const fn as_bytes(self) -> &'a [u8] {
    self.0
  }

  /// Raw wire byte length.
  #[inline]
  pub const fn len(self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0.is_empty()
  }

  /// Copies the wire bytes into an owned `tsvector`.
  #[inline]
  pub fn to_owned_buf(self) -> OwnedTsVector {
    OwnedTsVector(self.0.into())
  }
}

impl<'a> TryFrom<&'a [u8]> for TsVectorRef<'a> {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: &'a [u8]) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

/// Owned validated `tsvector` wire buffer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnedTsVector(Box<[u8]>);

impl OwnedTsVector {
  /// Validates an owned `tsvector` wire buffer.
  pub fn from_wire(raw: Box<[u8]>) -> TypeResult<Self> {
    validate_tsvector(&raw)?;
    Ok(Self(raw))
  }

  /// Borrows as the corresponding zero-copy view.
  #[inline]
  pub fn as_view(&self) -> TsVectorRef<'_> {
    TsVectorRef(&self.0)
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Raw wire byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Number of lexemes declared by the wire header.
  pub fn lexeme_cnt(&self) -> TypeResult<usize> {
    self.as_view().lexeme_cnt()
  }

  /// Copies the wire bytes into an owned `tsvector`.
  #[inline]
  pub fn to_owned_buf(&self) -> Self {
    self.clone()
  }
}

impl TryFrom<Box<[u8]>> for OwnedTsVector {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Box<[u8]>) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

impl TryFrom<Vec<u8>> for OwnedTsVector {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Vec<u8>) -> TypeResult<Self> {
    Self::from_wire(raw.into_boxed_slice())
  }
}

/// Parent continuation awaiting decoded child nodes during `tsquery` validation.
enum QueryValFrame {
  /// Weighted unary wrapper.
  Weighted,
  /// `AND` operand list with children still expected.
  And { remaining: usize },
  /// `OR` operand list with children still expected.
  Or { remaining: usize },
  /// `NOT` unary wrapper.
  Not,
  /// Phrase operand list with children still expected.
  Phrase { remaining: usize },
  /// Phrase-range binary node awaiting the right operand.
  PhraseRange { left_done: bool },
}

/// Charges `child_cnt` nodes against [`MAX_QUERY_NODE`] before allocating.
#[inline]
fn charge_query_nodes(promised_nodes: &mut usize, child_cnt: usize) -> TypeResult<()> {
  let next = promised_nodes
    .checked_add(child_cnt)
    .ok_or(TypeErr::Overflow)?;
  if next > MAX_QUERY_NODE {
    return Err(TypeErr::InvalidValue("tsquery exceeds maximum node count"));
  }
  *promised_nodes = next;
  Ok(())
}

/// Folds one completed child into open frames.
///
/// Returns `Ok(true)` when the root folded and validation finished, or
/// `Ok(false)` when the caller must read the next child from `reader`.
fn fold_query_nodes(
  frames: &mut Vec<QueryValFrame>,
  reader: &mut VarReader<'_>,
) -> TypeResult<bool> {
  loop {
    let Some(frame) = frames.last_mut() else {
      return Ok(true);
    };
    let complete = match frame {
      QueryValFrame::Weighted | QueryValFrame::Not => true,
      QueryValFrame::And { remaining } | QueryValFrame::Or { remaining } => {
        *remaining = remaining.saturating_sub(1);
        *remaining == 0
      }
      QueryValFrame::Phrase { remaining } => {
        *remaining = remaining.saturating_sub(1);
        if *remaining == 0 {
          true
        } else {
          let gap = reader.var_u64()?;
          u16::try_from(gap)
            .map_err(|_| TypeErr::InvalidValue("tsquery phrase gap out of range"))?;
          false
        }
      }
      QueryValFrame::PhraseRange { left_done } => {
        if *left_done {
          true
        } else {
          *left_done = true;
          false
        }
      }
    };
    if complete {
      frames.pop();
    } else {
      return Ok(false);
    }
  }
}

/// Validates a `tsquery` wire buffer against `fts_kernel::TsQuery::encode`.
fn validate_tsquery(raw: &[u8]) -> TypeResult<()> {
  if raw.is_empty() {
    return Err(TypeErr::Truncated);
  }
  let mut reader = VarReader::new(raw);
  let mut frames: Vec<QueryValFrame> = Vec::new();
  let mut promised_nodes = 1_usize;
  loop {
    let depth = frames.len() + 1;
    if depth > MAX_QUERY_DEPTH {
      return Err(TypeErr::InvalidValue("tsquery nesting too deep"));
    }
    let op = reader.u8()?;
    match op {
      QUERY_OP_LEXEME | QUERY_OP_PREFIX => {
        let len = reader.var_usize()?;
        let text_raw = reader.take(len)?;
        from_utf8(text_raw).map_err(|_| TypeErr::InvalidUtf8)?;
      }
      QUERY_OP_WEIGHTED => {
        let mask = reader.u8()?;
        if mask & !0x0f != 0 {
          return Err(TypeErr::InvalidValue("tsquery weight mask"));
        }
        charge_query_nodes(&mut promised_nodes, 1)?;
        frames.push(QueryValFrame::Weighted);
        continue;
      }
      QUERY_OP_AND | QUERY_OP_OR => {
        let cnt = reader.var_usize()?;
        if cnt > reader.remaining() {
          return Err(TypeErr::InvalidValue("tsquery child count"));
        }
        charge_query_nodes(&mut promised_nodes, cnt)?;
        if cnt != 0 {
          if op == QUERY_OP_AND {
            frames.push(QueryValFrame::And { remaining: cnt });
          } else {
            frames.push(QueryValFrame::Or { remaining: cnt });
          }
          continue;
        }
      }
      QUERY_OP_NOT => {
        charge_query_nodes(&mut promised_nodes, 1)?;
        frames.push(QueryValFrame::Not);
        continue;
      }
      QUERY_OP_PHRASE => {
        let cnt = reader.var_usize()?;
        if cnt > reader.remaining() / 2 {
          return Err(TypeErr::InvalidValue("tsquery phrase count"));
        }
        charge_query_nodes(&mut promised_nodes, cnt)?;
        if cnt != 0 {
          let gap = reader.var_u64()?;
          if gap != 0 {
            return Err(TypeErr::InvalidValue("tsquery phrase initial gap"));
          }
          frames.push(QueryValFrame::Phrase { remaining: cnt });
          continue;
        }
      }
      QUERY_OP_PHRASE_RANGE => {
        let flags = reader.u8()?;
        if flags > 1 {
          return Err(TypeErr::InvalidValue("tsquery phrase range flags"));
        }
        let max_dist = reader.var_u64()?;
        u16::try_from(max_dist)
          .map_err(|_| TypeErr::InvalidValue("tsquery phrase range distance"))?;
        charge_query_nodes(&mut promised_nodes, 2)?;
        frames.push(QueryValFrame::PhraseRange { left_done: false });
        continue;
      }
      _ => return Err(TypeErr::InvalidTag(op)),
    }
    if fold_query_nodes(&mut frames, &mut reader)? {
      if reader.remaining() != 0 {
        return Err(TypeErr::InvalidValue("trailing tsquery bytes"));
      }
      return Ok(());
    }
  }
}

/// Borrowed zero-copy view over a validated `tsquery` wire buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TsQueryRef<'a>(&'a [u8]);

impl<'a> TsQueryRef<'a> {
  /// Validates `raw` and wraps it as a `tsquery` view.
  pub fn from_wire(raw: &'a [u8]) -> TypeResult<Self> {
    validate_tsquery(raw)?;
    Ok(Self(raw))
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub const fn as_bytes(self) -> &'a [u8] {
    self.0
  }

  /// Raw wire byte length.
  #[inline]
  pub const fn len(self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0.is_empty()
  }

  /// Copies the wire bytes into an owned `tsquery`.
  #[inline]
  pub fn to_owned_buf(self) -> OwnedTsQuery {
    OwnedTsQuery(self.0.into())
  }
}

impl<'a> TryFrom<&'a [u8]> for TsQueryRef<'a> {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: &'a [u8]) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

/// Owned validated `tsquery` wire buffer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnedTsQuery(Box<[u8]>);

impl OwnedTsQuery {
  /// Validates an owned `tsquery` wire buffer.
  pub fn from_wire(raw: Box<[u8]>) -> TypeResult<Self> {
    validate_tsquery(&raw)?;
    Ok(Self(raw))
  }

  /// Borrows as the corresponding zero-copy view.
  #[inline]
  pub fn as_view(&self) -> TsQueryRef<'_> {
    TsQueryRef(&self.0)
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Raw wire byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Copies the wire bytes into an owned `tsquery`.
  #[inline]
  pub fn to_owned_buf(&self) -> Self {
    self.clone()
  }
}

impl TryFrom<Box<[u8]>> for OwnedTsQuery {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Box<[u8]>) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

impl TryFrom<Vec<u8>> for OwnedTsQuery {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Vec<u8>) -> TypeResult<Self> {
    Self::from_wire(raw.into_boxed_slice())
  }
}
