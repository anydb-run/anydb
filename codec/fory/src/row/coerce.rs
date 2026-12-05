//! Numeric coercion shared by row encoding and decoding.

use anydb_base::Datum;

use crate::{
  error::{Error, Result},
  type_id as tid,
  wire::Reader,
};

pub(crate) enum Num {
  Signed(i128),
  Unsigned(u128),
  Float(f64),
  Bool(bool),
}

impl Num {
  pub(crate) fn into_i128(self) -> Result<i128> {
    match self {
      Self::Signed(value) => Ok(value),
      Self::Unsigned(value) => {
        i128::try_from(value).map_err(|_| Error::Corrupt("integer overflows i128"))
      }
      Self::Bool(value) => Ok(i128::from(value)),
      Self::Float(_) => Err(Error::Corrupt("float is not an integer")),
    }
  }

  pub(crate) fn into_u128(self) -> Result<u128> {
    match self {
      Self::Unsigned(value) => Ok(value),
      Self::Signed(value) => {
        u128::try_from(value).map_err(|_| Error::Corrupt("negative integer is not unsigned"))
      }
      Self::Bool(value) => Ok(u128::from(value)),
      Self::Float(_) => Err(Error::Corrupt("float is not an integer")),
    }
  }

  pub(crate) fn into_f64(self) -> Result<f64> {
    match self {
      Self::Float(value) => Ok(value),
      Self::Signed(value) => Ok(value as f64),
      Self::Unsigned(value) => Ok(value as f64),
      Self::Bool(value) => Ok(if value { 1.0 } else { 0.0 }),
    }
  }

  pub(crate) fn into_bool(self) -> Result<bool> {
    match self {
      Self::Bool(value) => Ok(value),
      Self::Signed(value) => Ok(value != 0),
      Self::Unsigned(value) => Ok(value != 0),
      Self::Float(_) => Err(Error::Corrupt("float is not a boolean")),
    }
  }
}

pub(crate) fn read_num(reader: &mut Reader<'_>, id: u32) -> Result<Num> {
  match id {
    tid::BOOL => Ok(Num::Bool(reader.read_u8()? != 0)),
    tid::INT8 => Ok(Num::Signed(i128::from(reader.read_i8()?))),
    tid::UINT8 => Ok(Num::Unsigned(u128::from(reader.read_u8()?))),
    tid::INT16 => Ok(Num::Signed(i128::from(reader.read_i16()?))),
    tid::UINT16 => Ok(Num::Unsigned(u128::from(reader.read_u16()?))),
    tid::INT32 => Ok(Num::Signed(i128::from(reader.read_i32()?))),
    tid::VARINT32 => Ok(Num::Signed(i128::from(reader.read_var_i32()?))),
    tid::UINT32 => Ok(Num::Unsigned(u128::from(reader.read_u32()?))),
    tid::VAR_UINT32 => Ok(Num::Unsigned(u128::from(reader.read_var_u32()?))),
    tid::INT64 => Ok(Num::Signed(i128::from(reader.read_i64()?))),
    tid::VARINT64 => Ok(Num::Signed(i128::from(reader.read_var_i64()?))),
    tid::TAGGED_INT64 => Ok(Num::Signed(i128::from(reader.read_tagged_i64()?))),
    tid::UINT64 => Ok(Num::Unsigned(u128::from(reader.read_u64()?))),
    tid::VAR_UINT64 => Ok(Num::Unsigned(u128::from(reader.read_var_u64()?))),
    tid::TAGGED_UINT64 => Ok(Num::Unsigned(u128::from(reader.read_tagged_u64()?))),
    tid::INT128 => Ok(Num::Signed(reader.read_i128()?)),
    tid::U128 => Ok(Num::Unsigned(reader.read_u128()?)),
    tid::FLOAT32 => Ok(Num::Float(f64::from(reader.read_f32()?))),
    tid::FLOAT64 => Ok(Num::Float(reader.read_f64()?)),
    other => Err(Error::UnsupportedType(other)),
  }
}

pub(crate) fn datum_to_bool(datum: Datum<'_>) -> Result<bool> {
  match datum {
    Datum::Bool(value) => Ok(value),
    Datum::Int1(value) => Ok(value != 0),
    Datum::Uint1(value) => Ok(value != 0),
    Datum::Int2(value) => Ok(value != 0),
    Datum::Uint2(value) => Ok(value != 0),
    Datum::Int4(value) => Ok(value != 0),
    Datum::Uint4(value) => Ok(value != 0),
    Datum::Int8(value) => Ok(value != 0),
    Datum::Uint8(value) => Ok(value != 0),
    Datum::Int128(value) => Ok(value != 0),
    Datum::Uint128(value) => Ok(value != 0),
    _ => Err(Error::Value("value is not a boolean")),
  }
}

pub(crate) fn datum_to_i128(datum: Datum<'_>) -> Result<i128> {
  match datum {
    Datum::Bool(value) => Ok(i128::from(value)),
    Datum::Int1(value) => Ok(i128::from(value)),
    Datum::Uint1(value) => Ok(i128::from(value)),
    Datum::Int2(value) => Ok(i128::from(value)),
    Datum::Uint2(value) => Ok(i128::from(value)),
    Datum::Int4(value) => Ok(i128::from(value)),
    Datum::Uint4(value) => Ok(i128::from(value)),
    Datum::Int8(value) => Ok(i128::from(value)),
    Datum::Uint8(value) => Ok(i128::from(value)),
    Datum::Int128(value) => Ok(value),
    Datum::Uint128(value) => {
      i128::try_from(value).map_err(|_| Error::Value("unsigned overflows i128"))
    }
    _ => Err(Error::Value("value is not an integer")),
  }
}

pub(crate) fn datum_to_u128(datum: Datum<'_>) -> Result<u128> {
  match datum {
    Datum::Bool(value) => Ok(u128::from(value)),
    Datum::Int1(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint1(value) => Ok(u128::from(value)),
    Datum::Int2(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint2(value) => Ok(u128::from(value)),
    Datum::Int4(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint4(value) => Ok(u128::from(value)),
    Datum::Int8(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint8(value) => Ok(u128::from(value)),
    Datum::Int128(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint128(value) => Ok(value),
    _ => Err(Error::Value("value is not an integer")),
  }
}

pub(crate) fn datum_to_f64(datum: Datum<'_>) -> Result<f64> {
  match datum {
    Datum::Float4(value) => Ok(f64::from(value)),
    Datum::Float8(value) => Ok(value),
    Datum::Int128(value) => Ok(value as f64),
    Datum::Uint128(value) => Ok(value as f64),
    other => Ok(datum_to_i128(other)? as f64),
  }
}
