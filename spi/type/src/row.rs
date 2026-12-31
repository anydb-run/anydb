//! Column schema, zero-copy borrowed row view, lifetime-free scratch buffer, and key buffer.

use core::{mem::size_of, ops::Deref, str::from_utf8};

use anydb_hash::Hash16;

use crate::{
  bit::BitRef,
  character::CharacterWidth,
  error::{TypeErr, TypeResult},
  fts_wire::{TsQueryRef, TsVectorRef},
  id::ColId,
  sql_type::SqlType,
  value::{
    ArrayRef, CompactI128, CompactU128, Datum, DecimalRef, InetAddr, JsonbRef, SqlInterval,
    UuidBytes,
  },
};

/// Minimal column metadata required by row codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColSchema {
  /// Stable column identifier.
  pub col_id: ColId,
  /// Column name.
  pub name: &'static str,
  /// Declared SQL scalar type.
  pub ty: SqlType,
  /// SQL type modifier, or -1 for an unmodified type.
  pub typmod: i32,
  /// Whether `NULL` is rejected.
  pub not_null: bool,
}

impl ColSchema {
  /// Declares a column without a type modifier.
  pub const fn new(col_id: ColId, name: &'static str, ty: SqlType, not_null: bool) -> Self {
    Self {
      col_id,
      name,
      ty,
      typmod: -1,
      not_null,
    }
  }

  /// Declares a bounded varchar column.
  pub const fn varchar(
    col_id: ColId,
    name: &'static str,
    width: CharacterWidth,
    not_null: bool,
  ) -> Self {
    Self {
      col_id,
      name,
      ty: SqlType::Varchar,
      typmod: width.typmod(),
      not_null,
    }
  }

  /// Storage must never truncate a value after its key has been constructed.
  #[inline]
  pub fn validate_value(&self, value: Datum<'_>) -> TypeResult<()> {
    if self.ty != SqlType::Varchar {
      return Ok(());
    }
    let text = match value {
      Datum::Text(text) => text,
      Datum::Null if !self.not_null => return Ok(()),
      Datum::Null => return Err(TypeErr::InvalidValue("null in non-nullable varchar")),
      _ => return Err(TypeErr::InvalidValue("expected a varchar string")),
    };
    if self.typmod == -1 {
      return Ok(());
    }
    let width = CharacterWidth::from_typmod(self.typmod)
      .ok_or(TypeErr::InvalidValue("invalid varchar type modifier"))?;
    if width.overflow_start(text).is_some() {
      return Err(TypeErr::StringTooLong(width.get()));
    }
    Ok(())
  }
}

/// Borrowed slice-backed row view implementing `Copy` with zero per-row allocation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RowRef<'a> {
  /// Column identifiers parallel to `datum_li`.
  pub col_id_li: &'a [ColId],
  /// Borrowed scalar values parallel to `col_id_li`.
  pub datum_li: &'a [Datum<'a>],
}

impl<'a> RowRef<'a> {
  /// Creates a row view from parallel column id and datum slices.
  #[inline]
  pub const fn new(col_id_li: &'a [ColId], datum_li: &'a [Datum<'a>]) -> Self {
    Self {
      col_id_li,
      datum_li,
    }
  }

  /// Number of columns exposed by this row view.
  #[inline]
  pub const fn len(&self) -> usize {
    let col_len = self.col_id_li.len();
    let val_len = self.datum_li.len();
    if col_len < val_len { col_len } else { val_len }
  }

  /// Whether this row exposes no columns.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the column value matching `col_id`, if present.
  #[inline]
  pub fn get(&self, col_id: ColId) -> Option<Datum<'a>> {
    let idx = self.col_id_li.iter().position(|id| *id == col_id)?;
    self.datum_li.get(idx).copied()
  }

  /// Iterates `(ColId, Datum<'a>)` pairs in slot order.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = (ColId, Datum<'a>)> + 'a {
    self
      .col_id_li
      .iter()
      .copied()
      .zip(self.datum_li.iter().copied())
  }
}

/// Compact lifetime-free cell slot stored inside [`RowScratch`].
///
/// Inline scalar values live directly in the slot; variable-length payloads
/// store `(off, len)` spans into either the caller's source bytes or
/// `f32` scratch buffer inside [`RowScratch`] (keeping unaligned vectors safe without `unsafe`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CellSlot {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Signed 8-bit integer.
  Int1(i8),
  /// Unsigned 8-bit integer.
  Uint1(u8),
  /// `int2`.
  Int2(i16),
  /// Unsigned 16-bit integer.
  Uint2(u16),
  /// `int4`.
  Int4(i32),
  /// Unsigned 32-bit integer.
  Uint4(u32),
  /// `int8`.
  Int8(i64),
  /// Unsigned 64-bit integer.
  Uint8(u64),
  /// Signed 128-bit integer.
  Int128(CompactI128),
  /// Unsigned 128-bit integer.
  Uint128(CompactU128),
  /// `float4`.
  Float4(f32),
  /// `float8`.
  Float8(f64),
  /// UTF-8 byte span `(off, len)` inside the source buffer.
  Text {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// Raw byte span `(off, len)` inside the source buffer.
  Bytea {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// `uuid` in network byte order.
  Uuid(UuidBytes),
  /// 16-byte fixed-width binary hash.
  Hash16(Hash16),
  /// 32-byte fixed-width binary hash span inside the source buffer.
  Hash32 {
    /// Byte offset in the source buffer.
    off: u32,
  },
  /// `timestamp` in microseconds since the Unix epoch.
  Timestamp(i64),
  /// `date` as days since the Unix epoch.
  Date(i32),
  /// `time` as microseconds since midnight.
  Time(i64),
  /// `timetz` as microseconds since midnight and east UTC offset in seconds.
  TimeTz(i64, i32),
  /// Calendar `interval`.
  Interval(SqlInterval),
  /// Vector element span `(off, len)` inside the `f32` scratch buffer of [`RowScratch`].
  Vector {
    /// Element offset in the scratch `f32` buffer.
    off: u32,
    /// Element count.
    len: u32,
  },
  /// Engine-neutral 32-bit catalog object identifier.
  Oid(u32),
  /// `jsonb` byte span `(off, len)` inside the source buffer.
  Jsonb {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// `inet` or `cidr` address.
  Inet(InetAddr),
  /// `numeric` byte span `(off, len)` inside the source buffer.
  Numeric {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// Flat array byte span `(off, len)` inside the source buffer.
  Array {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// 6-byte IEEE 802 MAC address.
  MacAddr([u8; 6]),
  /// 8-byte extended MAC address.
  MacAddr8([u8; 8]),
  /// `bit` / `varbit` span `(off, len)` inside the source buffer.
  Bit {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// `tsvector` span `(off, len)` inside the source buffer.
  TsVector {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
  /// `tsquery` span `(off, len)` inside the source buffer.
  TsQuery {
    /// Byte offset in the source buffer.
    off: u32,
    /// Byte length.
    len: u32,
  },
}

const _: () = assert!(size_of::<CellSlot>() <= 24);

/// Reusable lifetime-free scratch buffer populated during row decoding.
///
/// Because `RowScratch` carries no lifetime parameter, callers allocate it once
/// per cursor or task and reuse it across arbitrary distinct source buffers.
#[derive(Debug, Default)]
pub struct RowScratch {
  col_id_li: Vec<ColId>,
  slot_li: Vec<CellSlot>,
  f32_li: Vec<f32>,
}

impl RowScratch {
  /// Creates an empty scratch buffer with no allocation.
  #[inline]
  pub const fn new() -> Self {
    Self {
      col_id_li: Vec::new(),
      slot_li: Vec::new(),
      f32_li: Vec::new(),
    }
  }

  /// Pre-allocates column and vector capacities.
  #[inline]
  pub fn with_capacity(col_cap: usize, f32_cap: usize) -> Self {
    Self {
      col_id_li: Vec::with_capacity(col_cap),
      slot_li: Vec::with_capacity(col_cap),
      f32_li: Vec::with_capacity(f32_cap),
    }
  }

  /// Clears all decoded slots while retaining heap capacities.
  #[inline]
  pub fn clear(&mut self) {
    self.col_id_li.clear();
    self.slot_li.clear();
    self.f32_li.clear();
  }

  /// Number of decoded columns currently stored.
  #[inline]
  pub fn len(&self) -> usize {
    self.col_id_li.len().min(self.slot_li.len())
  }

  /// Whether no decoded column is stored.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Current retained capacities `(col_id_cap, slot_cap, f32_cap)`.
  #[inline]
  pub fn capacity(&self) -> (usize, usize, usize) {
    (
      self.col_id_li.capacity(),
      self.slot_li.capacity(),
      self.f32_li.capacity(),
    )
  }

  /// Appends a pre-built [`CellSlot`] directly.
  #[inline]
  pub fn push_slot(&mut self, col_id: ColId, slot: CellSlot) {
    self.col_id_li.push(col_id);
    self.slot_li.push(slot);
  }

  /// Appends an inline scalar [`Datum`], rejecting slice-backed variants.
  pub fn push_scalar(&mut self, col_id: ColId, datum: Datum<'_>) -> TypeResult<()> {
    let slot = match datum {
      Datum::Null => CellSlot::Null,
      Datum::Bool(v) => CellSlot::Bool(v),
      Datum::Int1(v) => CellSlot::Int1(v),
      Datum::Uint1(v) => CellSlot::Uint1(v),
      Datum::Int2(v) => CellSlot::Int2(v),
      Datum::Uint2(v) => CellSlot::Uint2(v),
      Datum::Int4(v) => CellSlot::Int4(v),
      Datum::Uint4(v) => CellSlot::Uint4(v),
      Datum::Int8(v) => CellSlot::Int8(v),
      Datum::Uint8(v) => CellSlot::Uint8(v),
      Datum::Int128(v) => CellSlot::Int128(v),
      Datum::Uint128(v) => CellSlot::Uint128(v),
      Datum::Float4(v) => CellSlot::Float4(v),
      Datum::Float8(v) => CellSlot::Float8(v),
      Datum::Uuid(v) => CellSlot::Uuid(v),
      Datum::Hash16(v) => CellSlot::Hash16(v),
      Datum::Timestamp(v) => CellSlot::Timestamp(v),
      Datum::Date(v) => CellSlot::Date(v),
      Datum::Time(v) => CellSlot::Time(v),
      Datum::TimeTz(v, off) => CellSlot::TimeTz(v, off),
      Datum::Interval(v) => CellSlot::Interval(v),
      Datum::Oid(v) => CellSlot::Oid(v),
      Datum::Inet(v) => CellSlot::Inet(v),
      Datum::MacAddr(v) => CellSlot::MacAddr(v),
      Datum::MacAddr8(v) => CellSlot::MacAddr8(v),
      Datum::Text(_)
      | Datum::Bytea(_)
      | Datum::Hash32(_)
      | Datum::Vector(_)
      | Datum::Jsonb(_)
      | Datum::Numeric(_)
      | Datum::Array(_)
      | Datum::Bit(_)
      | Datum::TsVector(_)
      | Datum::TsQuery(_) => {
        return Err(TypeErr::InvalidValue(
          "slice datum requires span push helper",
        ));
      }
    };
    self.push_slot(col_id, slot);
    Ok(())
  }

  /// Validates a UTF-8 byte span against `src` and appends it as `CellSlot::Text`.
  #[inline]
  pub fn push_text_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    let slice = slice_span(src, off, len)?;
    from_utf8(slice).map_err(|_| TypeErr::InvalidUtf8)?;
    self.push_slot(col_id, CellSlot::Text { off, len });
    Ok(())
  }

  /// Validates a 32-byte hash span against `src` and appends it as `CellSlot::Hash32`.
  #[inline]
  pub fn push_hash32_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    if len != 32 {
      return Err(TypeErr::InvalidValue("hash32 payload must be 32 bytes"));
    }
    slice_span(src, off, len)?;
    self.push_slot(col_id, CellSlot::Hash32 { off });
    Ok(())
  }

  /// Validates a byte span against `src` and appends it as `CellSlot::Bytea`.
  #[inline]
  pub fn push_bytea_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    slice_span(src, off, len)?;
    self.push_slot(col_id, CellSlot::Bytea { off, len });
    Ok(())
  }

  /// Validates a byte span against `src` and appends it as `CellSlot::Jsonb`.
  #[inline]
  pub fn push_jsonb_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    slice_span(src, off, len)?;
    self.push_slot(col_id, CellSlot::Jsonb { off, len });
    Ok(())
  }

  /// Validates a byte span against `src` and appends it as `CellSlot::Numeric`.
  #[inline]
  pub fn push_numeric_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    slice_span(src, off, len)?;
    self.push_slot(col_id, CellSlot::Numeric { off, len });
    Ok(())
  }

  /// Validates a byte span against `src` and appends it as `CellSlot::Array`.
  #[inline]
  pub fn push_array_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    slice_span(src, off, len)?;
    self.push_slot(col_id, CellSlot::Array { off, len });
    Ok(())
  }

  /// Validates a `bit` wire span against `src` and appends it as `CellSlot::Bit`.
  #[inline]
  pub fn push_bit_span(&mut self, col_id: ColId, off: u32, len: u32, src: &[u8]) -> TypeResult<()> {
    BitRef::from_wire(slice_span(src, off, len)?)?;
    self.push_slot(col_id, CellSlot::Bit { off, len });
    Ok(())
  }

  /// Validates a `tsvector` wire span and appends it as `CellSlot::TsVector`.
  #[inline]
  pub fn push_tsvector_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    TsVectorRef::from_wire(slice_span(src, off, len)?)?;
    self.push_slot(col_id, CellSlot::TsVector { off, len });
    Ok(())
  }

  /// Validates a `tsquery` wire span and appends it as `CellSlot::TsQuery`.
  #[inline]
  pub fn push_tsquery_span(
    &mut self,
    col_id: ColId,
    off: u32,
    len: u32,
    src: &[u8],
  ) -> TypeResult<()> {
    TsQueryRef::from_wire(slice_span(src, off, len)?)?;
    self.push_slot(col_id, CellSlot::TsQuery { off, len });
    Ok(())
  }

  /// Decodes little-endian `f32` bytes into aligned scratch storage.
  pub fn push_vector_le_bytes(&mut self, col_id: ColId, raw: &[u8]) -> TypeResult<()> {
    let (chunk_li, rem) = raw.as_chunks::<4>();
    if !rem.is_empty() {
      return Err(TypeErr::InvalidLen(raw.len()));
    }
    let off = u32::try_from(self.f32_li.len()).map_err(|_| TypeErr::Overflow)?;
    let len = u32::try_from(chunk_li.len()).map_err(|_| TypeErr::Overflow)?;
    self.f32_li.reserve(chunk_li.len());
    for chunk in chunk_li {
      self.f32_li.push(f32::from_le_bytes(*chunk));
    }
    self.push_slot(col_id, CellSlot::Vector { off, len });
    Ok(())
  }

  /// Borrows the decoded slots together with `src` as a [`DecodedRow`].
  #[inline]
  pub fn view<'a>(&'a self, src: &'a [u8]) -> DecodedRow<'a> {
    DecodedRow {
      col_id_li: &self.col_id_li,
      slot_li: &self.slot_li,
      src,
      f32_li: &self.f32_li,
    }
  }
}

/// Zero-copy view over a decoded row backed by [`RowScratch`] and source bytes.
#[derive(Debug, Clone, Copy)]
pub struct DecodedRow<'a> {
  col_id_li: &'a [ColId],
  slot_li: &'a [CellSlot],
  src: &'a [u8],
  f32_li: &'a [f32],
}

impl<'a> DecodedRow<'a> {
  /// Number of decoded columns in this row.
  #[inline]
  pub const fn len(&self) -> usize {
    let col_len = self.col_id_li.len();
    let slot_len = self.slot_li.len();
    if col_len < slot_len {
      col_len
    } else {
      slot_len
    }
  }

  /// Whether this row has no decoded columns.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the [`ColId`] at `idx`.
  #[inline]
  pub fn col_id_at(&self, idx: usize) -> Option<ColId> {
    self.col_id_li.get(idx).copied()
  }

  /// Materializes the [`Datum`] at position `idx` without heap allocation.
  #[inline]
  pub fn at(&self, idx: usize) -> Option<Datum<'a>> {
    let slot = self.slot_li.get(idx)?;
    slot_to_datum(*slot, self.src, self.f32_li)
  }

  /// Materializes the [`Datum`] for `col_id`, if present.
  #[inline]
  pub fn get(&self, col_id: ColId) -> Option<Datum<'a>> {
    let idx = self.col_id_li.iter().position(|id| *id == col_id)?;
    self.at(idx)
  }

  /// Iterates `(ColId, Datum<'a>)` pairs in decoded slot order.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = (ColId, Datum<'a>)> + 'a {
    let src = self.src;
    let f32_li = self.f32_li;
    self
      .col_id_li
      .iter()
      .copied()
      .zip(self.slot_li.iter().copied())
      .filter_map(move |(col_id, slot)| Some((col_id, slot_to_datum(slot, src, f32_li)?)))
  }
}

/// Reusable encoded key byte buffer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyBuf(Vec<u8>);

impl KeyBuf {
  /// Creates an empty key buffer.
  #[inline]
  pub const fn new() -> Self {
    Self(Vec::new())
  }

  /// Creates an empty key buffer with pre-allocated capacity.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self(Vec::with_capacity(cap))
  }

  /// Clears bytes while retaining allocated capacity.
  #[inline]
  pub fn clear(&mut self) {
    self.0.clear();
  }

  /// Byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the buffer is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Borrows encoded key bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.0
  }

  /// Mutable access to the backing `Vec<u8>`.
  #[inline]
  pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
    &mut self.0
  }

  /// Unwraps the backing `Vec<u8>`.
  #[inline]
  pub fn into_vec(self) -> Vec<u8> {
    self.0
  }
}

impl Deref for KeyBuf {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AsRef<[u8]> for KeyBuf {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl From<Vec<u8>> for KeyBuf {
  #[inline]
  fn from(raw: Vec<u8>) -> Self {
    Self(raw)
  }
}

impl From<KeyBuf> for Vec<u8> {
  #[inline]
  fn from(buf: KeyBuf) -> Self {
    buf.0
  }
}

#[inline]
fn slice_span(src: &[u8], off: u32, len: u32) -> TypeResult<&[u8]> {
  let start = off as usize;
  let end = start.checked_add(len as usize).ok_or(TypeErr::Overflow)?;
  src.get(start..end).ok_or(TypeErr::Truncated)
}

#[inline]
fn slot_to_datum<'a>(slot: CellSlot, src: &'a [u8], f32_li: &'a [f32]) -> Option<Datum<'a>> {
  Some(match slot {
    CellSlot::Null => Datum::Null,
    CellSlot::Bool(v) => Datum::Bool(v),
    CellSlot::Int1(v) => Datum::Int1(v),
    CellSlot::Uint1(v) => Datum::Uint1(v),
    CellSlot::Int2(v) => Datum::Int2(v),
    CellSlot::Uint2(v) => Datum::Uint2(v),
    CellSlot::Int4(v) => Datum::Int4(v),
    CellSlot::Uint4(v) => Datum::Uint4(v),
    CellSlot::Int8(v) => Datum::Int8(v),
    CellSlot::Uint8(v) => Datum::Uint8(v),
    CellSlot::Int128(v) => Datum::Int128(v),
    CellSlot::Uint128(v) => Datum::Uint128(v),
    CellSlot::Float4(v) => Datum::Float4(v),
    CellSlot::Float8(v) => Datum::Float8(v),
    CellSlot::Text { off, len } => Datum::Text(from_utf8(slice_span(src, off, len).ok()?).ok()?),
    CellSlot::Bytea { off, len } => Datum::Bytea(slice_span(src, off, len).ok()?),
    CellSlot::Uuid(v) => Datum::Uuid(v),
    CellSlot::Hash16(v) => Datum::Hash16(v),
    CellSlot::Hash32 { off } => {
      let arr: &[u8; 32] = slice_span(src, off, 32).ok()?.try_into().ok()?;
      Datum::Hash32(arr)
    }
    CellSlot::Timestamp(v) => Datum::Timestamp(v),
    CellSlot::Date(v) => Datum::Date(v),
    CellSlot::Time(v) => Datum::Time(v),
    CellSlot::TimeTz(v, off) => Datum::TimeTz(v, off),
    CellSlot::Interval(v) => Datum::Interval(v),
    CellSlot::Vector { off, len } => {
      let start = off as usize;
      let end = start.checked_add(len as usize)?;
      Datum::Vector(f32_li.get(start..end)?)
    }
    CellSlot::Oid(v) => Datum::Oid(v),
    CellSlot::Jsonb { off, len } => Datum::Jsonb(JsonbRef::new(slice_span(src, off, len).ok()?)),
    CellSlot::Inet(v) => Datum::Inet(v),
    CellSlot::Numeric { off, len } => {
      Datum::Numeric(DecimalRef::new(slice_span(src, off, len).ok()?))
    }
    CellSlot::Array { off, len } => Datum::Array(ArrayRef::new(slice_span(src, off, len).ok()?)),
    CellSlot::MacAddr(v) => Datum::MacAddr(v),
    CellSlot::MacAddr8(v) => Datum::MacAddr8(v),
    CellSlot::Bit { off, len } => {
      Datum::Bit(BitRef::from_wire(slice_span(src, off, len).ok()?).ok()?)
    }
    CellSlot::TsVector { off, len } => {
      Datum::TsVector(TsVectorRef::from_wire(slice_span(src, off, len).ok()?).ok()?)
    }
    CellSlot::TsQuery { off, len } => {
      Datum::TsQuery(TsQueryRef::from_wire(slice_span(src, off, len).ok()?).ok()?)
    }
  })
}
