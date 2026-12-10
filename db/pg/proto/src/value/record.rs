//! Fixed binary headers of `record` composites and PostgreSQL arrays.
//!
//! Every fixed prefix is decoded from a `#[repr(C)]` `Unaligned` `zerocopy`
//! view, so a malformed peer cannot make the codec read past the frame or
//! depend on host alignment. The variable element payloads stay borrowed.

use core::mem::size_of;

use anydb_base::Oid;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I32, U32},
};

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
};

/// OID of the anonymous composite type `record`.
pub const RECORD_OID: u32 = 2249;
/// OID of the one-dimensional `record[]` array type.
pub const RECORD_ARRAY_OID: u32 = 2287;
/// OID of the polymorphic `unknown` pseudo-type used by untyped parameters.
pub const UNKNOWN_OID: u32 = 705;

/// Fixed prefix of a binary array: rank, NULL flag and element OID.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct ArrayHead {
  /// Number of dimensions.
  ndims: I32,
  /// Whether any element is SQL NULL.
  has_null: I32,
  /// OID of one element.
  elem_oid: U32,
}

impl ArrayHead {
  /// Builds one array prefix.
  #[inline]
  pub fn new(ndims: i32, has_null: bool, elem_oid: u32) -> Self {
    Self {
      ndims: I32::new(ndims),
      has_null: I32::new(i32::from(has_null)),
      elem_oid: U32::new(elem_oid),
    }
  }

  /// Number of dimensions.
  #[inline]
  pub fn ndims(self) -> i32 {
    self.ndims.get()
  }

  /// Raw NULL flag, validated by the decoders.
  #[inline]
  pub fn null_flag(self) -> i32 {
    self.has_null.get()
  }

  /// Whether the array advertises a NULL element.
  #[inline]
  pub fn has_null(self) -> bool {
    self.has_null.get() != 0
  }

  /// OID of one element.
  #[inline]
  pub fn elem_oid(self) -> u32 {
    self.elem_oid.get()
  }

  /// Borrows one array prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of one array dimension: size and lower bound.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct ArrayDimHead {
  /// Number of elements along this dimension.
  dim: I32,
  /// First valid subscript along this dimension.
  lbound: I32,
}

impl ArrayDimHead {
  /// Builds one dimension prefix.
  #[inline]
  pub fn new(dim: i32, lbound: i32) -> Self {
    Self {
      dim: I32::new(dim),
      lbound: I32::new(lbound),
    }
  }

  /// Number of elements along this dimension.
  #[inline]
  pub fn dim(self) -> i32 {
    self.dim.get()
  }

  /// First valid subscript along this dimension.
  #[inline]
  pub fn lbound(self) -> i32 {
    self.lbound.get()
  }

  /// Borrows one dimension prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of a binary composite: its column count.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct RecordHead {
  /// Number of fields that follow.
  field_cnt: I32,
}

impl RecordHead {
  /// Builds one record prefix.
  #[inline]
  pub fn new(field_cnt: i32) -> Self {
    Self {
      field_cnt: I32::new(field_cnt),
    }
  }

  /// Number of fields that follow.
  #[inline]
  pub fn field_cnt(self) -> i32 {
    self.field_cnt.get()
  }

  /// Borrows one record prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of one composite field: type OID and payload length.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct RecordFieldHead {
  /// OID of the field type.
  col_oid: U32,
  /// Payload length, or `-1` for SQL NULL.
  col_len: I32,
}

impl RecordFieldHead {
  /// Builds one field prefix.
  #[inline]
  pub fn new(col_oid: u32, col_len: i32) -> Self {
    Self {
      col_oid: U32::new(col_oid),
      col_len: I32::new(col_len),
    }
  }

  /// OID of the field type.
  #[inline]
  pub fn col_oid(self) -> u32 {
    self.col_oid.get()
  }

  /// Number of payload bytes, or `None` for SQL NULL.
  #[inline]
  pub fn col_len(self) -> Result<Option<usize>> {
    nullable_len(self.col_len.get(), "record field length")
  }

  /// Borrows one field prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// One borrowed binary composite field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordField<'a> {
  /// OID of the field type.
  pub oid: Oid,
  /// Binary payload, or `None` for SQL NULL.
  pub payload: Option<&'a [u8]>,
}

impl<'a> RecordField<'a> {
  /// Builds one field.
  #[inline]
  pub const fn new(oid: Oid, payload: Option<&'a [u8]>) -> Self {
    Self { oid, payload }
  }
}

/// One owned binary composite field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordFieldValue {
  /// OID of the field type.
  pub oid: Oid,
  /// Binary payload, or `None` for SQL NULL.
  pub payload: Option<Vec<u8>>,
}

impl RecordFieldValue {
  /// Builds one owned field.
  #[inline]
  pub const fn new(oid: Oid, payload: Option<Vec<u8>>) -> Self {
    Self { oid, payload }
  }
}

/// Appends one binary composite in PostgreSQL `record` wire format.
pub fn encode_record_binary(field_li: &[RecordField<'_>], out: &mut Vec<u8>) -> Result<()> {
  let field_cnt = i32::try_from(field_li.len()).map_err(|_| ProtoError::TooLarge)?;
  out.extend_from_slice(RecordHead::new(field_cnt).as_bytes());
  for field in field_li {
    let (col_len, payload): (i32, &[u8]) = match field.payload {
      None => (-1, &[]),
      Some(payload) => (
        i32::try_from(payload.len()).map_err(|_| ProtoError::TooLarge)?,
        payload,
      ),
    };
    out.extend_from_slice(RecordFieldHead::new(field.oid.get(), col_len).as_bytes());
    out.extend_from_slice(payload);
  }
  Ok(())
}

/// Decodes one binary composite in PostgreSQL `record` wire format.
pub fn decode_record_binary(raw: &[u8]) -> Result<Vec<RecordFieldValue>> {
  let (head, mut rest) = RecordHead::read(raw)?;
  let field_cnt = usize::try_from(head.field_cnt())
    .map_err(|_| ProtoError::BadNumber("record field count", i64::from(head.field_cnt())))?;
  if field_cnt > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "record field count",
      len: field_cnt,
    });
  }
  let mut field_li = Vec::with_capacity(field_cnt);
  for _ in 0..field_cnt {
    let (head, tail) = RecordFieldHead::read(rest)?;
    let len = head.col_len()?;
    let (payload, next) = match len {
      None => (None, tail),
      Some(len) => {
        let Some(payload) = tail.get(..len) else {
          return Err(ProtoError::Eof {
            need: len,
            got: tail.len(),
          });
        };
        (Some(payload.to_vec()), &tail[len..])
      }
    };
    field_li.push(RecordFieldValue::new(Oid::new(head.col_oid()), payload));
    rest = next;
  }
  if !rest.is_empty() {
    return Err(ProtoError::Trailing(rest.len()));
  }
  Ok(field_li)
}

/// Appends a one-dimensional `record[]` array with the `_record` element OID.
pub fn encode_record_array_binary(
  record_li: &[&[RecordField<'_>]],
  out: &mut Vec<u8>,
) -> Result<()> {
  if record_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: record_li.len(),
    });
  }
  let len = i32::try_from(record_li.len()).map_err(|_| ProtoError::TooLarge)?;
  // PostgreSQL writes zero dimensions and no dimension header for an empty
  // array, even though the value still carries its element OID.
  if record_li.is_empty() {
    out.extend_from_slice(ArrayHead::new(0, false, RECORD_ARRAY_OID).as_bytes());
    return Ok(());
  }
  out.extend_from_slice(ArrayHead::new(1, false, RECORD_ARRAY_OID).as_bytes());
  out.extend_from_slice(ArrayDimHead::new(len, 1).as_bytes());
  for field_li in record_li {
    let mut payload = Vec::new();
    encode_record_binary(field_li, &mut payload)?;
    let payload_len = i32::try_from(payload.len()).map_err(|_| ProtoError::TooLarge)?;
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(&payload);
  }
  Ok(())
}

/// Decodes a one-dimensional `record[]` array whose element OID is `2287`.
pub fn decode_record_array_binary(raw: &[u8]) -> Result<Vec<Vec<RecordFieldValue>>> {
  let (head, rest) = ArrayHead::read(raw)?;
  if !(0..=1).contains(&head.ndims()) {
    return Err(ProtoError::Unsupported("record[]", "multidimensional"));
  }
  if !matches!(head.null_flag(), 0 | 1) {
    return Err(ProtoError::BadValue("array null flag"));
  }
  if head.elem_oid() != RECORD_ARRAY_OID {
    return Err(ProtoError::BadValue("record[] element OID"));
  }
  if head.ndims() == 0 {
    if !rest.is_empty() {
      return Err(ProtoError::Trailing(rest.len()));
    }
    return Ok(Vec::new());
  }
  let (dim, rest) = ArrayDimHead::read(rest)?;
  let len = dim.dim();
  if len < 0 {
    return Err(ProtoError::BadNumber("array length", i64::from(len)));
  }
  let len = usize::try_from(len).map_err(|_| ProtoError::TooLarge)?;
  if len > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len,
    });
  }
  let mut r = Reader::new(rest);
  let mut record_li = Vec::with_capacity(len);
  for _ in 0..len {
    let payload_len = match nullable_len(r.i32()?, "record element length")? {
      None => return Err(ProtoError::BadValue("record[] element")),
      Some(len) => len,
    };
    record_li.push(decode_record_binary(r.take(payload_len)?)?);
  }
  r.finish()?;
  Ok(record_li)
}
