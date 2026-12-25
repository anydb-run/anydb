//! Flat packed PostgreSQL array codec over `anydb_spi_type::OwnedArray`.
//!
//! Binary layout matches the core `SqlArray` packed format:
//! - Header (12 bytes):
//!   - `flag: u8` (`FLAG_HAS_NULL = 1`, `FLAG_FIXED = 2`, `FLAG_HAS_DIM = 4`)
//!   - `ndim: u8` (`0..=6`)
//!   - `elem_width: u16_le` (fixed width when `FLAG_FIXED`, `0` for varlen)
//!   - `elem_type_id: u32_le` (`SqlType::type_id`)
//!   - `len: u32_le` (element count)
//! - Optional dimensions (`FLAG_HAS_DIM`): `ndim * (dim_len: i32_le, lbound: i32_le)`
//! - Optional null bitmap (`FLAG_HAS_NULL`): `len.div_ceil(8)` bytes, LSB-first (`1` = present, `0` = NULL)
//! - Payload:
//!   - `FLAG_FIXED`: `len * elem_width` bytes little-endian
//!   - `!FLAG_FIXED`: `(len + 1)` cumulative `u32_le` byte offsets + contiguous varlen blob.

mod parse;

use core::str::from_utf8;

use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{ArrayRef, OwnedArray, OwnedDatum, SqlType};
use parse::parse_pg_array_text;

use crate::{
  datum::plugin_err,
  sqlstate::{
    SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  },
};

const HEADER_LEN: usize = 12;
const FLAG_HAS_NULL: u8 = 1;
const FLAG_FIXED: u8 = 2;
const FLAG_HAS_DIM: u8 = 4;
const MAX_ARRAY_DIM: usize = 6;

/// Returns fixed byte width for fixed-width SQL array elements, or `None` for varlen.
#[inline]
#[must_use]
pub const fn fixed_elem_width(ty: SqlType) -> Option<usize> {
  match ty {
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => Some(1),
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => Some(2),
    SqlType::Int4
    | SqlType::Uint4
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Float4
    | SqlType::BinaryFloat
    | SqlType::Date
    | SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regnamespace
    | SqlType::Regrole => Some(4),
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::PgLsn
    | SqlType::Float8
    | SqlType::Set64
    | SqlType::BinaryDouble
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time => Some(8),
    SqlType::TimeTz => Some(12),
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Interval => Some(16),
    _ => None,
  }
}

/// Whether `ty` has a text-compatible varlen representation inside a flat array.
#[inline]
#[must_use]
pub const fn is_text_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::VarBit
      | SqlType::Bit
      | SqlType::Clob
      | SqlType::Json
  )
}

#[inline]
const fn is_valid_varlen_elem(ty: SqlType) -> bool {
  is_text_elem(ty)
    || matches!(
      ty,
      SqlType::Bytea
        | SqlType::Raw
        | SqlType::Blob
        | SqlType::Numeric
        | SqlType::Inet
        | SqlType::Cidr
        | SqlType::Jsonb
        | SqlType::Vector
    )
}

#[inline]
const fn is_array_elem(ty: SqlType) -> bool {
  fixed_elem_width(ty).is_some() || is_valid_varlen_elem(ty)
}

/// Namespace of constructors producing `anydb_spi_type::OwnedArray` values.
pub struct SqlArray;

impl SqlArray {
  /// Empty zero-dimensional array for `elem_ty`.
  #[must_use]
  pub fn empty(elem_ty: SqlType) -> OwnedArray {
    let elem_ty = if is_array_elem(elem_ty) {
      elem_ty
    } else {
      SqlType::Text
    };
    let fixed = fixed_elem_width(elem_ty);
    let mut flag = 0_u8;
    let elem_width = if let Some(w) = fixed {
      flag |= FLAG_FIXED;
      w as u16
    } else {
      0
    };
    let mut out = Vec::with_capacity(HEADER_LEN + if fixed.is_none() { 4 } else { 0 });
    write_header(&mut out, flag, 0, elem_width, elem_ty, 0);
    if fixed.is_none() {
      out.extend_from_slice(&0_u32.to_le_bytes());
    }
    OwnedArray::from(out)
  }

  /// Packs a slice of `&str` values into a flat text array.
  pub fn from_text_slice(val_li: &[&str]) -> PluginResult<OwnedArray> {
    let blob_hint = val_li.iter().map(|val| val.len()).sum();
    let mut builder =
      SqlArrayBuilder::with_capacity(SqlType::Text, val_li.len(), false, blob_hint)?;
    for val in val_li {
      builder.push_varlen_bytes(val.as_bytes())?;
    }
    builder.finish()
  }

  /// Packs a slice of `i32` values into a flat `int4` array.
  pub fn from_i32_slice(val_li: &[i32]) -> PluginResult<OwnedArray> {
    let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, val_li.len(), false, 0)?;
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes())?;
    }
    builder.finish()
  }

  /// Packs a slice of [`OwnedDatum`] values matching `elem_ty` into a flat array.
  pub fn from_owned_slice(elem_ty: SqlType, val_li: &[OwnedDatum]) -> PluginResult<OwnedArray> {
    let has_null = val_li.iter().any(OwnedDatum::is_null);
    let mut builder = SqlArrayBuilder::with_capacity(elem_ty, val_li.len(), has_null, 0)?;
    for val in val_li {
      builder.push_datum(val)?;
    }
    builder.finish()
  }

  /// Parses PostgreSQL array literal text (supporting `{...}` nested arrays) for `elem_ty`.
  pub fn parse_pg_text(elem_ty: SqlType, raw: &[u8]) -> PluginResult<OwnedArray> {
    let text = from_utf8(raw).map_err(|_| {
      plugin_err(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        "array literal is not valid UTF-8",
      )
    })?;
    parse_pg_array_text(elem_ty, text)
  }
}

/// Incremental flat array builder producing [`OwnedArray`].
pub struct SqlArrayBuilder {
  elem_ty: SqlType,
  fixed_width: Option<usize>,
  has_null: bool,
  has_dim: bool,
  ndim: u8,
  cap: usize,
  len: usize,
  buf: Vec<u8>,
  null_offset: usize,
  payload_offset: usize,
  offset_li: Vec<u32>,
  blob: Vec<u8>,
}

impl SqlArrayBuilder {
  /// Allocates a 1-D (or empty) array builder for `cap` elements.
  pub fn with_capacity(
    elem_ty: SqlType,
    cap: usize,
    has_null: bool,
    blob_hint: usize,
  ) -> PluginResult<Self> {
    if !is_array_elem(elem_ty) {
      return Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("unsupported array element type {}", elem_ty.name()),
      ));
    }
    if cap == 0 {
      return Self::new_inner(elem_ty, &[], &[], false, 0);
    }
    let dim_val = i32::try_from(cap)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "array dimension exceeds i32::MAX"))?;
    Self::new_inner(elem_ty, &[dim_val], &[1], has_null, blob_hint)
  }

  /// Allocates an explicit-dimension array builder.
  pub fn with_dim_li(
    elem_ty: SqlType,
    dim_li: &[i32],
    lbound_li: &[i32],
    has_null: bool,
    blob_hint: usize,
  ) -> PluginResult<Self> {
    if !is_array_elem(elem_ty) {
      return Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("unsupported array element type {}", elem_ty.name()),
      ));
    }
    Self::new_inner(elem_ty, dim_li, lbound_li, has_null, blob_hint)
  }

  fn new_inner(
    elem_ty: SqlType,
    dim_li: &[i32],
    lbound_li: &[i32],
    has_null: bool,
    blob_hint: usize,
  ) -> PluginResult<Self> {
    if dim_li.len() != lbound_li.len() || dim_li.len() > MAX_ARRAY_DIM {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "invalid array dimension count",
      ));
    }
    let mut cap = if dim_li.is_empty() { 0_usize } else { 1_usize };
    for &dim in dim_li {
      if dim < 0 {
        return Err(plugin_err(
          SQLSTATE_DATA_EXCEPTION,
          "negative array dimension",
        ));
      }
      cap = cap
        .checked_mul(usize::try_from(dim).unwrap_or(0))
        .ok_or_else(|| plugin_err(SQLSTATE_DATA_EXCEPTION, "array size overflow"))?;
    }
    let fixed_width = fixed_elem_width(elem_ty);
    let has_dim = !dim_li.is_empty();
    let mut flag = 0_u8;
    if has_null && cap > 0 {
      flag |= FLAG_HAS_NULL;
    }
    if fixed_width.is_some() {
      flag |= FLAG_FIXED;
    }
    if has_dim {
      flag |= FLAG_HAS_DIM;
    }
    let ndim = dim_li.len() as u8;
    let dim_bytes = dim_li.len() * 8;
    let null_bytes = if (flag & FLAG_HAS_NULL) != 0 {
      cap.div_ceil(8)
    } else {
      0
    };
    let fixed_payload = fixed_width.map_or(0, |w| cap.saturating_mul(w));
    let mut buf = Vec::with_capacity(HEADER_LEN + dim_bytes + null_bytes + fixed_payload);
    write_header(
      &mut buf,
      flag,
      ndim,
      fixed_width.unwrap_or(0) as u16,
      elem_ty,
      cap as u32,
    );
    for (&dim, &lbound) in dim_li.iter().zip(lbound_li.iter()) {
      buf.extend_from_slice(&dim.to_le_bytes());
      buf.extend_from_slice(&lbound.to_le_bytes());
    }
    let null_offset = buf.len();
    buf.resize(null_offset + null_bytes, 0);
    let payload_offset = buf.len();
    if fixed_payload > 0 {
      buf.resize(payload_offset + fixed_payload, 0);
    }
    let offset_li = if fixed_width.is_none() {
      let mut li = Vec::with_capacity(cap + 1);
      li.push(0);
      li
    } else {
      Vec::new()
    };
    Ok(Self {
      elem_ty,
      fixed_width,
      has_null: (flag & FLAG_HAS_NULL) != 0,
      has_dim,
      ndim,
      cap,
      len: 0,
      buf,
      null_offset,
      payload_offset,
      offset_li,
      blob: if fixed_width.is_none() {
        Vec::with_capacity(blob_hint)
      } else {
        Vec::new()
      },
    })
  }

  /// Appends a SQL `NULL` element.
  pub fn push_null(&mut self) -> PluginResult<()> {
    if !self.has_null {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "array builder configured without null bitmap",
      ));
    }
    if self.len >= self.cap {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "array element count exceeds capacity",
      ));
    }
    if self.fixed_width.is_none() {
      self.offset_li.push(self.blob.len() as u32);
    }
    self.len += 1;
    Ok(())
  }

  /// Appends raw fixed-width little-endian element bytes.
  pub fn push_fixed_bytes(&mut self, raw: &[u8]) -> PluginResult<()> {
    let Some(width) = self.fixed_width else {
      return Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        "push_fixed_bytes called on varlen array",
      ));
    };
    if raw.len() != width || self.len >= self.cap {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "invalid fixed element width or capacity",
      ));
    }
    if self.has_null {
      let byte_idx = self.null_offset + (self.len >> 3);
      self.buf[byte_idx] |= 1 << (self.len & 7);
    }
    let start = self.payload_offset + self.len * width;
    self.buf[start..start + width].copy_from_slice(raw);
    self.len += 1;
    Ok(())
  }

  /// Appends one variable-length element byte slice.
  pub fn push_varlen_bytes(&mut self, raw: &[u8]) -> PluginResult<()> {
    if self.fixed_width.is_some() {
      return Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        "push_varlen_bytes called on fixed-width array",
      ));
    }
    if self.len >= self.cap {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "array element count exceeds capacity",
      ));
    }
    let next_end = self
      .blob
      .len()
      .checked_add(raw.len())
      .and_then(|end| u32::try_from(end).ok())
      .ok_or_else(|| plugin_err(SQLSTATE_DATA_EXCEPTION, "array payload exceeds 4 GiB"))?;
    if self.has_null {
      let byte_idx = self.null_offset + (self.len >> 3);
      self.buf[byte_idx] |= 1 << (self.len & 7);
    }
    self.blob.extend_from_slice(raw);
    self.offset_li.push(next_end);
    self.len += 1;
    Ok(())
  }

  /// Appends one [`OwnedDatum`] converted according to `self.elem_ty`.
  pub fn push_datum(&mut self, datum: &OwnedDatum) -> PluginResult<()> {
    if datum.is_null() {
      return self.push_null();
    }
    match (self.elem_ty, datum) {
      (SqlType::Bool, OwnedDatum::Bool(v)) => self.push_fixed_bytes(&[u8::from(*v)]),
      (SqlType::Int2, OwnedDatum::Int2(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Int4, OwnedDatum::Int4(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Oid, OwnedDatum::Oid(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Int8, OwnedDatum::Int8(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Float4, OwnedDatum::Float4(v)) => self.push_fixed_bytes(&v.to_bits().to_le_bytes()),
      (SqlType::Float8, OwnedDatum::Float8(v)) => self.push_fixed_bytes(&v.to_bits().to_le_bytes()),
      (SqlType::Date, OwnedDatum::Date(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Time, OwnedDatum::Time(v)) => self.push_fixed_bytes(&v.to_le_bytes()),
      (SqlType::Timestamp | SqlType::TimestampTz, OwnedDatum::Timestamp(v)) => {
        self.push_fixed_bytes(&v.to_le_bytes())
      }
      (SqlType::Uuid, OwnedDatum::Uuid(v)) => self.push_fixed_bytes(v.as_bytes()),
      (ty, OwnedDatum::Text(s)) if is_text_elem(ty) => self.push_varlen_bytes(s.as_bytes()),
      (SqlType::Bytea, OwnedDatum::Bytea(b)) => self.push_varlen_bytes(b),
      _ => Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("cannot store {datum:?} in {}[]", self.elem_ty.name()),
      )),
    }
  }

  /// Finalizes the array buffer into [`OwnedArray`].
  pub fn finish(mut self) -> PluginResult<OwnedArray> {
    if self.len != self.cap {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("incomplete array: expected {}, got {}", self.cap, self.len),
      ));
    }
    let _ = (self.has_dim, self.ndim);
    if self.fixed_width.is_none() {
      self.buf.reserve(self.offset_li.len() * 4 + self.blob.len());
      for off in &self.offset_li {
        self.buf.extend_from_slice(&off.to_le_bytes());
      }
      self.buf.extend_from_slice(&self.blob);
    }
    Ok(OwnedArray::from(self.buf))
  }
}

/// Zero-copy reader over a flat packed PostgreSQL array buffer.
#[derive(Clone, Copy)]
pub struct SqlArrayRef<'a> {
  raw: &'a [u8],
  flag: u8,
  ndim: usize,
  elem_width: usize,
  elem_ty: SqlType,
  len: usize,
  dim_offset: usize,
  null_offset: usize,
  payload_offset: usize,
}

impl<'a> SqlArrayRef<'a> {
  /// Parses an [`ArrayRef`] header and validates payload offsets.
  pub fn from_ref(view: ArrayRef<'a>) -> Option<Self> {
    Self::from_bytes(view.as_bytes())
  }

  /// Parses raw packed array bytes.
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.len() < HEADER_LEN {
      return None;
    }
    let flag = raw[0];
    let ndim = usize::from(raw[1]);
    let elem_width = usize::from(u16::from_le_bytes([raw[2], raw[3]]));
    let elem_type_id = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let elem_ty = SqlType::from_type_id(elem_type_id)?;
    let len = usize::try_from(u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]])).ok()?;
    let dim_offset = HEADER_LEN;
    let dim_bytes = if (flag & FLAG_HAS_DIM) != 0 {
      ndim.checked_mul(8)?
    } else {
      0
    };
    let null_offset = dim_offset.checked_add(dim_bytes)?;
    let null_bytes = if (flag & FLAG_HAS_NULL) != 0 {
      len.div_ceil(8)
    } else {
      0
    };
    let payload_offset = null_offset.checked_add(null_bytes)?;
    if raw.len() < payload_offset {
      return None;
    }
    if (flag & FLAG_FIXED) != 0 {
      let need = len.checked_mul(elem_width)?;
      if raw.len() < payload_offset.checked_add(need)? {
        return None;
      }
    } else {
      let off_bytes = (len + 1).checked_mul(4)?;
      if raw.len() < payload_offset.checked_add(off_bytes)? {
        return None;
      }
    }
    Some(Self {
      raw,
      flag,
      ndim,
      elem_width,
      elem_ty,
      len,
      dim_offset,
      null_offset,
      payload_offset,
    })
  }

  /// Element SQL type.
  #[inline]
  #[must_use]
  pub const fn elem_type(&self) -> SqlType {
    self.elem_ty
  }

  /// Total element count.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.len
  }

  /// Whether the array has zero elements.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Number of dimensions (`0` for empty arrays).
  #[inline]
  #[must_use]
  pub const fn ndim(&self) -> usize {
    self.ndim
  }

  /// Returns dimension length for axis `idx`.
  #[must_use]
  pub fn dim_len(&self, idx: usize) -> Option<i32> {
    if idx >= self.ndim {
      return None;
    }
    if (self.flag & FLAG_HAS_DIM) != 0 {
      let off = self.dim_offset + idx * 8;
      let bytes = self.raw.get(off..off + 4)?;
      Some(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    } else if idx == 0 {
      i32::try_from(self.len).ok()
    } else {
      None
    }
  }

  /// Returns lower bound for axis `idx`.
  #[must_use]
  pub fn lbound(&self, idx: usize) -> Option<i32> {
    if idx >= self.ndim {
      return None;
    }
    if (self.flag & FLAG_HAS_DIM) != 0 {
      let off = self.dim_offset + idx * 8 + 4;
      let bytes = self.raw.get(off..off + 4)?;
      Some(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    } else if idx == 0 {
      Some(1)
    } else {
      None
    }
  }

  /// Returns dimension lengths for each axis.
  #[must_use]
  pub fn dim_li(&self) -> Vec<i32> {
    let mut out = Vec::with_capacity(self.ndim);
    for idx in 0..self.ndim {
      if let Some(dim_len) = self.dim_len(idx) {
        out.push(dim_len);
      }
    }
    out
  }

  /// Returns lower bounds for each axis.
  #[must_use]
  pub fn lbound_li(&self) -> Vec<i32> {
    let mut out = Vec::with_capacity(self.ndim);
    for idx in 0..self.ndim {
      if let Some(lbound) = self.lbound(idx) {
        out.push(lbound);
      }
    }
    out
  }

  /// Whether element `idx` is SQL `NULL`.
  #[inline]
  #[must_use]
  pub fn is_null(&self, idx: usize) -> bool {
    if idx >= self.len || (self.flag & FLAG_HAS_NULL) == 0 {
      return false;
    }
    let byte = self
      .raw
      .get(self.null_offset + (idx >> 3))
      .copied()
      .unwrap_or(0);
    (byte & (1 << (idx & 7))) == 0
  }

  /// Raw payload slice of non-null element `idx`.
  #[must_use]
  pub fn raw_elem_slice(&self, idx: usize) -> Option<&'a [u8]> {
    if idx >= self.len || self.is_null(idx) {
      return None;
    }
    if (self.flag & FLAG_FIXED) != 0 {
      let start = self
        .payload_offset
        .checked_add(idx.checked_mul(self.elem_width)?)?;
      let end = start.checked_add(self.elem_width)?;
      self.raw.get(start..end)
    } else {
      let off_table = self.payload_offset;
      let start_off = read_u32_at(self.raw, off_table + idx * 4)? as usize;
      let end_off = read_u32_at(self.raw, off_table + (idx + 1) * 4)? as usize;
      let blob_base = off_table + (self.len + 1) * 4;
      let start = blob_base.checked_add(start_off)?;
      let end = blob_base.checked_add(end_off)?;
      if end < start {
        return None;
      }
      self.raw.get(start..end)
    }
  }

  /// UTF-8 string slice of text element `idx`.
  #[must_use]
  pub fn get_str(&self, idx: usize) -> Option<&'a str> {
    let raw = self.raw_elem_slice(idx)?;
    from_utf8(raw).ok()
  }
}

fn read_u32_at(raw: &[u8], off: usize) -> Option<u32> {
  let bytes = raw.get(off..off + 4)?;
  Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn write_header(
  out: &mut Vec<u8>,
  flag: u8,
  ndim: u8,
  elem_width: u16,
  elem_ty: SqlType,
  len: u32,
) {
  out.push(flag);
  out.push(ndim);
  out.extend_from_slice(&elem_width.to_le_bytes());
  out.extend_from_slice(&elem_ty.type_id().to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
}
