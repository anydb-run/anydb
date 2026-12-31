//! Single-allocation builder for a flat packed PostgreSQL array.

use core::iter::repeat_n;

use anydb_hash::{Hash16, Hash32};
use anydb_spi_type::{SqlType, encode_bit_wire};
use hipstr::LocalHipByt;
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

use super::{
  FLAG_FIXED, FLAG_HAS_DIM, FLAG_HAS_NULL, HEADER_LEN, MAX_ARRAY_DIM, SqlArray,
  elem::{encode_fixed_datum, fixed_elem_width, is_bytea_like_elem},
  temporal::{
    parse_date_day, parse_interval, parse_time_micro, parse_time_tz, parse_timestamp_micro,
  },
  text::parse_hex_bytea,
};
use crate::{
  datum::{Datum, encode_inet_bytes},
  error::Error,
  json::JsonbDoc,
  numeric::SqlDecimal,
  vector::{VectorBracket, parse_vector_text},
};

/// Builder constructing a single-allocation flat [`SqlArray`].
pub struct SqlArrayBuilder {
  elem_ty: SqlType,
  elem_width: usize,
  is_fixed: bool,
  has_null: bool,
  dim_end: usize,
  len: usize,
  count: usize,
  buf: Vec<u8>,
  offset_pos: usize,
  blob: Vec<u8>,
}

impl SqlArrayBuilder {
  /// Builds an empty zero-dimensional array buffer for `elem_ty`.
  pub(super) fn empty(elem_ty: SqlType) -> Self {
    let elem_width = fixed_elem_width(elem_ty).unwrap_or(0);
    let is_fixed = elem_width > 0;
    let mut buf = Vec::with_capacity(HEADER_LEN + 4);
    buf.push(u8::from(is_fixed) * FLAG_FIXED);
    buf.push(0);
    buf.extend_from_slice(&u16::try_from(elem_width).unwrap_or(0).to_le_bytes());
    buf.extend_from_slice(&elem_ty.type_id().to_le_bytes());
    buf.extend_from_slice(&0_u32.to_le_bytes());
    if !is_fixed {
      buf.resize(HEADER_LEN + 4, 0);
    }
    Self {
      elem_ty,
      elem_width,
      is_fixed,
      has_null: false,
      dim_end: HEADER_LEN,
      len: 0,
      count: 0,
      buf,
      offset_pos: 0,
      blob: Vec::new(),
    }
  }

  /// Starts a 1D array builder with known element capacity `len`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::LimitExceeded`] when the requested capacity or element
  /// count does not fit the flat layout.
  pub fn with_capacity(
    elem_ty: SqlType,
    len: usize,
    has_null: bool,
    blob_hint: usize,
  ) -> Result<Self, Error> {
    super::ensure_elem_ty(elem_ty)?;
    let elem_width = fixed_elem_width(elem_ty).unwrap_or(0);
    let is_fixed = elem_width > 0;
    let ndim = u8::from(len > 0);
    let bitmap_byte_len = if has_null { len.div_ceil(8) } else { 0 };
    let payload_prefix = if is_fixed {
      len
        .checked_mul(elem_width)
        .ok_or(Error::LimitExceeded("array payload overflow"))?
    } else {
      len
        .checked_add(1)
        .and_then(|count| count.checked_mul(4))
        .ok_or(Error::LimitExceeded("array offset table overflow"))?
    };
    let capacity = HEADER_LEN
      .checked_add(bitmap_byte_len)
      .and_then(|total| total.checked_add(payload_prefix))
      .ok_or(Error::LimitExceeded("array capacity overflow"))?;
    let mut buf = Vec::with_capacity(capacity);
    let flag = (u8::from(has_null) * FLAG_HAS_NULL) | (u8::from(is_fixed) * FLAG_FIXED);
    buf.push(flag);
    buf.push(ndim);
    let width_u16 = u16::try_from(elem_width)
      .map_err(|_| Error::LimitExceeded("array element width overflow"))?;
    let len_u32 =
      u32::try_from(len).map_err(|_| Error::LimitExceeded("array element count overflow"))?;
    buf.extend_from_slice(&width_u16.to_le_bytes());
    buf.extend_from_slice(&elem_ty.type_id().to_le_bytes());
    buf.extend_from_slice(&len_u32.to_le_bytes());
    buf.resize(capacity, 0);
    Ok(Self {
      elem_ty,
      elem_width,
      is_fixed,
      has_null,
      dim_end: HEADER_LEN,
      len,
      count: 0,
      buf,
      offset_pos: 0,
      blob: if is_fixed {
        Vec::new()
      } else {
        Vec::with_capacity(blob_hint)
      },
    })
  }

  /// Starts a multi-dimensional array builder with explicit dimensions and lower bounds.
  pub fn with_dim_li(
    elem_ty: SqlType,
    dim_li: &[i32],
    lbound_li: &[i32],
    has_null: bool,
    blob_hint: usize,
  ) -> Result<Self, Error> {
    super::ensure_elem_ty(elem_ty)?;
    if dim_li.len() > MAX_ARRAY_DIM {
      return Err(Error::LimitExceeded("array exceeds 6 dimensions"));
    }
    if dim_li.len() != lbound_li.len() {
      return Err(Error::InvalidParameter(
        "array dimension and lower bound count mismatch",
      ));
    }
    if dim_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let mut total_len: usize = 1;
    for &d in dim_li {
      if d < 0 {
        return Err(Error::InvalidParameter("negative array dimension"));
      }
      total_len = total_len
        .checked_mul(d as usize)
        .ok_or(Error::LimitExceeded("array element count overflow"))?;
    }
    let total_len_u32 =
      u32::try_from(total_len).map_err(|_| Error::LimitExceeded("array element count overflow"))?;
    if dim_li.len() == 1 && lbound_li[0] == 1 {
      return Self::with_capacity(elem_ty, total_len, has_null, blob_hint);
    }
    let elem_width = fixed_elem_width(elem_ty).unwrap_or(0);
    let is_fixed = elem_width > 0;
    let ndim =
      u8::try_from(dim_li.len()).map_err(|_| Error::LimitExceeded("array rank overflow"))?;
    let dim_byte_len = dim_li
      .len()
      .checked_mul(8)
      .ok_or(Error::LimitExceeded("array dimension table overflow"))?;
    let dim_end = HEADER_LEN
      .checked_add(dim_byte_len)
      .ok_or(Error::LimitExceeded("array dimension table overflow"))?;
    let bitmap_byte_len = if has_null { total_len.div_ceil(8) } else { 0 };
    let payload_prefix = if is_fixed {
      total_len
        .checked_mul(elem_width)
        .ok_or(Error::LimitExceeded("array payload overflow"))?
    } else {
      total_len
        .checked_add(1)
        .and_then(|count| count.checked_mul(4))
        .ok_or(Error::LimitExceeded("array offset table overflow"))?
    };
    let capacity = dim_end
      .checked_add(bitmap_byte_len)
      .and_then(|total| total.checked_add(payload_prefix))
      .ok_or(Error::LimitExceeded("array capacity overflow"))?;
    let mut buf = Vec::with_capacity(capacity);
    let flag =
      (u8::from(has_null) * FLAG_HAS_NULL) | (u8::from(is_fixed) * FLAG_FIXED) | FLAG_HAS_DIM;
    buf.push(flag);
    buf.push(ndim);
    let width_u16 = u16::try_from(elem_width)
      .map_err(|_| Error::LimitExceeded("array element width overflow"))?;
    buf.extend_from_slice(&width_u16.to_le_bytes());
    buf.extend_from_slice(&elem_ty.type_id().to_le_bytes());
    buf.extend_from_slice(&total_len_u32.to_le_bytes());
    for (&dim_len, &lbound) in dim_li.iter().zip(lbound_li.iter()) {
      buf.extend_from_slice(&dim_len.to_le_bytes());
      buf.extend_from_slice(&lbound.to_le_bytes());
    }
    buf.resize(capacity, 0);
    Ok(Self {
      elem_ty,
      elem_width,
      is_fixed,
      has_null,
      dim_end,
      len: total_len,
      count: 0,
      buf,
      offset_pos: 0,
      blob: if is_fixed {
        Vec::new()
      } else {
        Vec::with_capacity(blob_hint)
      },
    })
  }

  /// Appends SQL `NULL` for the next element.
  ///
  /// When the builder started without a null bitmap it gains one on demand by
  /// inserting the bitmap region ahead of the payload. That preserves the
  /// existing fixed slots and varlen offset table instead of silently writing a
  /// non-NULL zero value.
  pub fn push_null(&mut self) -> Result<(), Error> {
    if self.count >= self.len {
      return Err(Error::InvalidParameter(
        "array builder element count overflow",
      ));
    }
    self.enable_null_map();
    if !self.is_fixed {
      self.write_next_varlen_offset()?;
    }
    // Present bits are set only for non-NULL elements, so `NULL` stays zero.
    self.count += 1;
    Ok(())
  }

  /// Inserts a zeroed null bitmap when the builder had none.
  fn enable_null_map(&mut self) {
    if self.has_null {
      return;
    }
    let bitmap_byte_len = self.len.div_ceil(8);
    let insert_at = self.dim_end;
    self
      .buf
      .splice(insert_at..insert_at, repeat_n(0_u8, bitmap_byte_len));
    self.has_null = true;
    self.buf[0] |= FLAG_HAS_NULL;
    // Every element already written was non-NULL.
    for idx in 0..self.count {
      let byte_pos = self.dim_end + (idx >> 3);
      self.buf[byte_pos] |= 1_u8 << (idx & 7);
    }
  }

  /// Appends exact pre-encoded fixed-width little-endian element bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidParameter`] when the builder already holds
  /// `len` elements, uses varlen storage, or `raw` is not exactly one element
  /// wide. Truncating or zero-padding here would silently corrupt the array.
  pub fn push_fixed_bytes(&mut self, raw: &[u8]) -> Result<(), Error> {
    if self.count >= self.len {
      return Err(Error::InvalidParameter(
        "array builder element count overflow",
      ));
    }
    if !self.is_fixed {
      return Err(Error::InvalidParameter(
        "fixed element pushed to varlen array",
      ));
    }
    if raw.len() != self.elem_width {
      return Err(Error::InvalidParameter(
        "fixed array element width mismatch",
      ));
    }
    self.mark_present(self.count);
    let base = self.payload_start() + self.count * self.elem_width;
    self.buf[base..base + self.elem_width].copy_from_slice(raw);
    self.count += 1;
    Ok(())
  }

  /// Appends raw varlen element bytes.
  pub fn push_varlen_bytes(&mut self, raw: &[u8]) -> Result<(), Error> {
    self.push_varlen_with(|blob| blob.extend_from_slice(raw))
  }

  /// Appends one varlen element written directly into the payload blob.
  fn push_varlen_with(&mut self, write: impl FnOnce(&mut Vec<u8>)) -> Result<(), Error> {
    if self.count >= self.len {
      return Err(Error::InvalidParameter(
        "array builder element count overflow",
      ));
    }
    if self.is_fixed {
      return Err(Error::InvalidParameter(
        "varlen element pushed to fixed array",
      ));
    }
    self.mark_present(self.count);
    write(&mut self.blob);
    self.write_next_varlen_offset()?;
    self.count += 1;
    Ok(())
  }

  /// Encodes and appends one [`Datum`].
  pub fn push_datum(&mut self, datum: Datum<'_>) -> Result<(), Error> {
    if datum.is_null() {
      return self.push_null();
    }
    if self.is_fixed {
      if self.count >= self.len {
        return Err(Error::InvalidParameter(
          "array builder element count overflow",
        ));
      }
      let base = self.payload_start() + self.count * self.elem_width;
      let end = base + self.elem_width;
      encode_fixed_datum(self.elem_ty, datum, &mut self.buf[base..end])?;
      self.mark_present(self.count);
      self.count += 1;
      return Ok(());
    }
    match datum {
      Datum::Text(text) if is_text_like(self.elem_ty) => {
        self.push_varlen_bytes(text.as_bytes())?;
      }
      Datum::Bytea(raw) if is_bytea_like_elem(self.elem_ty) => {
        self.push_varlen_bytes(raw)?;
      }
      Datum::Jsonb(view) if self.elem_ty == SqlType::Jsonb => {
        self.push_varlen_bytes(view.as_bytes())?;
      }
      Datum::Bit(value) if matches!(self.elem_ty, SqlType::Bit | SqlType::VarBit) => {
        self.push_varlen_bytes(value.as_bytes())?;
      }
      Datum::TsVector(value) if self.elem_ty == SqlType::TsVector => {
        self.push_varlen_bytes(value.as_bytes())?;
      }
      Datum::TsQuery(value) if self.elem_ty == SqlType::TsQuery => {
        self.push_varlen_bytes(value.as_bytes())?;
      }
      Datum::Numeric(num) if self.elem_ty == SqlType::Numeric => {
        self.push_varlen_with(|blob| num.write_text_bytes(blob))?;
      }
      Datum::Inet(net) if matches!(self.elem_ty, SqlType::Inet | SqlType::Cidr) => {
        self.push_varlen_with(|blob| encode_inet_bytes(net, blob))?;
      }
      Datum::Vector(vec) if self.elem_ty == SqlType::Vector => {
        if !vec.iter().all(|value| value.is_finite()) {
          return Err(Error::NumericNotFinite);
        }
        self.push_varlen_with(|blob| {
          for &val in vec {
            let val = if val == 0.0 { 0.0 } else { val };
            blob.extend_from_slice(&val.to_le_bytes());
          }
        })?;
      }
      _ => return Err(Error::DatumType),
    }
    Ok(())
  }

  /// Parses and appends one element from its text form.
  pub(super) fn push_elem_text(&mut self, raw: &str) -> Result<(), Error> {
    match self.elem_ty {
      SqlType::Bool => {
        let trimmed = raw.trim();
        let truthy = ["t", "true", "1", "y", "yes", "on"]
          .iter()
          .any(|word| trimmed.eq_ignore_ascii_case(word));
        let falsy = ["f", "false", "0", "n", "no", "off"]
          .iter()
          .any(|word| trimmed.eq_ignore_ascii_case(word));
        let val = if truthy {
          true
        } else if falsy {
          false
        } else {
          return Err(Error::InvalidText("invalid bool array element"));
        };
        self.push_fixed_bytes(&[u8::from(val)])?;
      }
      SqlType::Int1 => {
        let val: i8 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int1"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uint1 => {
        let val: u8 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint1"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Int2 | SqlType::Year => {
        let val: i16 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int2"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uint2 => {
        let val: u16 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint2"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Int4 => {
        let val: i32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int4"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uint4 | SqlType::Xid | SqlType::Cid | SqlType::Oid => {
        let val: u32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint4"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Int8 => {
        let val: i64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int8"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64 => {
        let val: u64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint8"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Int128 => {
        let val: i128 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int128"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uint128 => {
        let val: u128 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint128"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Float4 | SqlType::BinaryFloat => {
        let val: f32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid float4"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Float8 | SqlType::BinaryDouble => {
        let val: f64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid float8"))?;
        self.push_fixed_bytes(&val.to_le_bytes())?;
      }
      SqlType::Uuid => {
        let val = Uuid::parse_str(raw.trim()).map_err(|_| Error::InvalidText("invalid uuid"))?;
        self.push_fixed_bytes(val.as_bytes())?;
      }
      SqlType::Hash16 => {
        let val = Hash16::parse_text(raw).map_err(|_| Error::InvalidText("invalid hash16"))?;
        self.push_fixed_bytes(val.as_bytes())?;
      }
      SqlType::Hash32 => {
        let val = Hash32::parse_text(raw).map_err(|_| Error::InvalidText("invalid hash32"))?;
        self.push_fixed_bytes(val.as_bytes())?;
      }
      SqlType::Date => {
        let day =
          parse_date_day(raw.trim()).ok_or(Error::InvalidText("invalid date array element"))?;
        self.push_fixed_bytes(&day.to_le_bytes())?;
      }
      SqlType::Time => {
        let micro =
          parse_time_micro(raw.trim()).ok_or(Error::InvalidText("invalid time array element"))?;
        self.push_fixed_bytes(&micro.to_le_bytes())?;
      }
      SqlType::TimeTz => {
        let (micro, offset) =
          parse_time_tz(raw.trim()).ok_or(Error::InvalidText("invalid timetz array element"))?;
        let mut tmp = [0_u8; 12];
        tmp[..8].copy_from_slice(&micro.to_le_bytes());
        tmp[8..].copy_from_slice(&offset.to_le_bytes());
        self.push_fixed_bytes(&tmp)?;
      }
      SqlType::Timestamp | SqlType::TimestampTz => {
        let micro = parse_timestamp_micro(raw.trim(), self.elem_ty)
          .and_then(|value| Timestamp::from_microsecond(value).ok())
          .ok_or(Error::InvalidText("invalid timestamp array element"))?;
        self.push_fixed_bytes(&micro.as_microsecond().to_le_bytes())?;
      }
      SqlType::Interval => {
        let interval =
          parse_interval(raw.trim()).ok_or(Error::InvalidText("invalid interval array element"))?;
        let mut tmp = [0_u8; 16];
        tmp[..4].copy_from_slice(&interval.month.to_le_bytes());
        tmp[4..8].copy_from_slice(&interval.day.to_le_bytes());
        tmp[8..].copy_from_slice(&interval.micro.to_le_bytes());
        self.push_fixed_bytes(&tmp)?;
      }
      SqlType::MacAddr => {
        let val = parse_mac::<6>(raw).ok_or(Error::InvalidText("invalid macaddr"))?;
        self.push_fixed_bytes(&val)?;
      }
      SqlType::MacAddr8 => {
        let val = parse_mac::<8>(raw).ok_or(Error::InvalidText("invalid macaddr8"))?;
        self.push_fixed_bytes(&val)?;
      }
      SqlType::Bit | SqlType::VarBit => {
        let wire = parse_bit_wire(raw)?;
        self.push_varlen_bytes(&wire)?;
      }
      SqlType::Vector => {
        let val_li = parse_vector_text(raw.trim(), VectorBracket::Square)?;
        self.push_varlen_with(|blob| {
          for value in val_li {
            blob.extend_from_slice(&value.to_le_bytes());
          }
        })?;
      }
      SqlType::Numeric => {
        let num = raw.trim().parse::<SqlDecimal>()?;
        self.push_varlen_with(|blob| num.write_text_bytes(blob))?;
      }
      SqlType::Inet | SqlType::Cidr => {
        let net: IpNet = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid inet"))?;
        self.push_varlen_with(|blob| encode_inet_bytes(net, blob))?;
      }
      SqlType::Jsonb => {
        let doc = JsonbDoc::from_json_str(raw)?;
        self.push_varlen_bytes(doc.as_bytes())?;
      }
      SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
        let trimmed = raw.trim();
        let raw_byte = parse_hex_bytea(trimmed)?;
        self.push_varlen_bytes(&raw_byte)?;
      }
      _ if is_text_like(self.elem_ty) => self.push_varlen_bytes(raw.as_bytes())?,
      _ => return Err(Error::DatumType),
    }
    Ok(())
  }

  /// Finalizes into an owned [`SqlArray`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidParameter`] unless every declared element slot was
  /// written exactly once.
  pub fn finish(mut self) -> Result<SqlArray, Error> {
    if self.count != self.len {
      return Err(Error::InvalidParameter("array element count mismatch"));
    }
    if self.len == 0 {
      return Ok(self.finish_empty());
    }
    if !self.is_fixed {
      self.buf.extend_from_slice(&self.blob);
    }
    // The builder writes the header, offset table and payload in lockstep, so
    // the produced layout is valid without a second validation scan.
    Ok(SqlArray::from_validated(LocalHipByt::from(self.buf)))
  }

  pub(super) fn finish_empty(mut self) -> SqlArray {
    self.buf.truncate(HEADER_LEN);
    self.buf[0] &= !FLAG_HAS_NULL & !FLAG_HAS_DIM;
    self.buf[1] = 0;
    self.buf[8..12].copy_from_slice(&0_u32.to_le_bytes());
    if !self.is_fixed {
      self.buf.extend_from_slice(&0_u32.to_le_bytes());
    }
    SqlArray::from_validated(LocalHipByt::from(self.buf))
  }

  #[inline]
  fn payload_start(&self) -> usize {
    let bitmap = if self.has_null {
      self.len.div_ceil(8)
    } else {
      0
    };
    self.dim_end + bitmap
  }

  #[inline]
  fn mark_present(&mut self, idx: usize) {
    if self.has_null {
      let byte_pos = self.dim_end + (idx >> 3);
      self.buf[byte_pos] |= 1_u8 << (idx & 7);
    }
  }

  #[inline]
  fn write_next_varlen_offset(&mut self) -> Result<(), Error> {
    self.offset_pos += 1;
    let off = u32::try_from(self.blob.len())
      .map_err(|_| Error::LimitExceeded("array payload exceeds 4 GiB"))?;
    let pos = self.payload_start() + self.offset_pos * 4;
    self.buf[pos..pos + 4].copy_from_slice(&off.to_le_bytes());
    Ok(())
  }
}

#[inline]
const fn is_text_like(ty: SqlType) -> bool {
  super::elem::is_text_like_elem(ty)
}

/// Parses a `macaddr` or `macaddr8` literal into its raw address bytes.
fn parse_mac<const N: usize>(raw: &str) -> Option<[u8; N]> {
  let mut out = [0_u8; N];
  let mut digits = raw
    .trim()
    .bytes()
    .filter(|&byte| !matches!(byte, b':' | b'-' | b'.'));
  for slot in &mut out {
    let hi = pg_bytea::hex_digit(digits.next()?)?;
    let lo = pg_bytea::hex_digit(digits.next()?)?;
    *slot = (hi << 4) | lo;
  }
  if digits.next().is_some() {
    return None;
  }
  Some(out)
}

/// Encodes a `'0'`/`'1'` bit string literal into its wire payload.
fn parse_bit_wire(raw: &str) -> Result<Vec<u8>, Error> {
  let trimmed = raw.trim();
  let bit_cnt =
    u64::try_from(trimmed.len()).map_err(|_| Error::LimitExceeded("bit string length overflow"))?;
  let mut packed = vec![0_u8; trimmed.len().div_ceil(8)];
  for (idx, byte) in trimmed.bytes().enumerate() {
    match byte {
      b'0' => {}
      b'1' => packed[idx / 8] |= 1_u8 << (7 - (idx % 8)),
      _ => return Err(Error::InvalidText("invalid bit array element")),
    }
  }
  encode_bit_wire(bit_cnt, &packed).map_err(|_| Error::InvalidText("invalid bit array element"))
}
