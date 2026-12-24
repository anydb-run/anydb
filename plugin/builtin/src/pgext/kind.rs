//! Fixed-width integer kinds and exact datum conversions for `anydb_pgext`.

use core::cmp::Ordering;

use anydb_plugin_core::{
  plugin_err,
  sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NUMERIC_OUT_OF_RANGE,
  },
};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{CompactI128, CompactU128, Datum, OwnedDatum, SqlType};
use anydb_int::{
  ExtInt, ExtIntError, Int8 as CoreI8, Int128 as CoreI128, Uint8 as CoreU8, Uint16 as CoreU16,
  Uint32 as CoreU32, Uint64 as CoreU64, Uint128 as CoreU128,
};

/// One fixed-width integer type handled by the extension matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum IntKind {
  /// Extension `i8`.
  I8 = 0,
  /// Extension `u8`.
  U8 = 1,
  /// Extension `u16`.
  U16 = 2,
  /// Extension `u32`.
  U32 = 3,
  /// Extension `u64`.
  U64 = 4,
  /// Extension `i128`.
  I128 = 5,
  /// Extension `u128`.
  U128 = 6,
  /// Built-in `int2`.
  Int2 = 7,
  /// Built-in `int4`.
  Int4 = 8,
  /// Built-in `int8`.
  Int8 = 9,
}

/// The seven fixed-width types declared by `anydb_pgext`.
pub(crate) const EXT_KIND_LI: [IntKind; 7] = [
  IntKind::I8,
  IntKind::U8,
  IntKind::U16,
  IntKind::U32,
  IntKind::U64,
  IntKind::I128,
  IntKind::U128,
];

/// Every integer type participating in the shared `integer_ops` family.
pub(crate) const INT_KIND_LI: [IntKind; 10] = [
  IntKind::I8,
  IntKind::U8,
  IntKind::U16,
  IntKind::U32,
  IntKind::U64,
  IntKind::I128,
  IntKind::U128,
  IntKind::Int2,
  IntKind::Int4,
  IntKind::Int8,
];

impl IntKind {
  /// Decodes a compact tag byte back into [`IntKind`].
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::I8,
      1 => Self::U8,
      2 => Self::U16,
      3 => Self::U32,
      4 => Self::U64,
      5 => Self::I128,
      6 => Self::U128,
      7 => Self::Int2,
      8 => Self::Int4,
      9 => Self::Int8,
      _ => return None,
    })
  }

  /// Canonical lower-case SQL name.
  pub(crate) const fn name(self) -> &'static str {
    match self {
      Self::I8 => "i8",
      Self::U8 => "u8",
      Self::U16 => "u16",
      Self::U32 => "u32",
      Self::U64 => "u64",
      Self::I128 => "i128",
      Self::U128 => "u128",
      Self::Int2 => "int2",
      Self::Int4 => "int4",
      Self::Int8 => "int8",
    }
  }

  /// Engine storage type used by this kind.
  pub(crate) const fn sql_type(self) -> SqlType {
    match self {
      Self::I8 => SqlType::Int1,
      Self::U8 => SqlType::Uint1,
      Self::U16 => SqlType::Uint2,
      Self::U32 => SqlType::Uint4,
      Self::U64 => SqlType::Uint8,
      Self::I128 => SqlType::Int128,
      Self::U128 => SqlType::Uint128,
      Self::Int2 => SqlType::Int2,
      Self::Int4 => SqlType::Int4,
      Self::Int8 => SqlType::Int8,
    }
  }

  /// Whether the type is one of the seven extension types.
  pub(crate) const fn is_ext(self) -> bool {
    matches!(
      self,
      Self::I8 | Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::I128 | Self::U128
    )
  }

  /// Whether the type is signed.
  pub(crate) const fn signed(self) -> bool {
    matches!(
      self,
      Self::I8 | Self::I128 | Self::Int2 | Self::Int4 | Self::Int8
    )
  }

  /// Width in bits.
  pub(crate) const fn bits(self) -> u32 {
    match self {
      Self::I8 | Self::U8 => 8,
      Self::U16 | Self::Int2 => 16,
      Self::U32 | Self::Int4 => 32,
      Self::U64 | Self::Int8 => 64,
      Self::I128 | Self::U128 => 128,
    }
  }

  /// Parses the canonical decimal text of one extension type.
  pub(crate) fn parse_ext(self, text: &str) -> PluginResult<OwnedDatum> {
    match self {
      Self::I8 => parse_core::<CoreI8>(self, text).map(|v| OwnedDatum::Int1(v.get())),
      Self::U8 => parse_core::<CoreU8>(self, text).map(|v| OwnedDatum::Uint1(v.get())),
      Self::U16 => parse_core::<CoreU16>(self, text).map(|v| OwnedDatum::Uint2(v.get())),
      Self::U32 => parse_core::<CoreU32>(self, text).map(|v| OwnedDatum::Uint4(v.get())),
      Self::U64 => parse_core::<CoreU64>(self, text).map(|v| OwnedDatum::Uint8(v.get())),
      Self::I128 => parse_core::<CoreI128>(self, text).map(|v| OwnedDatum::Int128(v.get().into())),
      Self::U128 => parse_core::<CoreU128>(self, text).map(|v| OwnedDatum::Uint128(v.get().into())),
      Self::Int2 | Self::Int4 | Self::Int8 => Err(type_err(self, &Datum::Text(text))),
    }
  }

  /// Converts one exactly representable signed value into this kind.
  pub(crate) fn to_datum_i128(self, value: i128) -> PluginResult<OwnedDatum> {
    if !self.signed() {
      if value < 0 {
        return Err(out_of_range());
      }
      return self.to_datum_u128(value as u128);
    }
    Ok(match self {
      Self::I8 => OwnedDatum::Int1(i8::try_from(value).map_err(|_| out_of_range())?),
      Self::I128 => OwnedDatum::Int128(CompactI128::from_i128(value)),
      Self::Int2 => OwnedDatum::Int2(i16::try_from(value).map_err(|_| out_of_range())?),
      Self::Int4 => OwnedDatum::Int4(i32::try_from(value).map_err(|_| out_of_range())?),
      Self::Int8 => OwnedDatum::Int8(i64::try_from(value).map_err(|_| out_of_range())?),
      Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::U128 => {
        return Err(out_of_range());
      }
    })
  }

  /// Converts one exactly representable unsigned value into this kind.
  pub(crate) fn to_datum_u128(self, value: u128) -> PluginResult<OwnedDatum> {
    if self.signed() {
      let signed = i128::try_from(value).map_err(|_| out_of_range())?;
      return self.to_datum_i128(signed);
    }
    Ok(match self {
      Self::U8 => OwnedDatum::Uint1(u8::try_from(value).map_err(|_| out_of_range())?),
      Self::U16 => OwnedDatum::Uint2(u16::try_from(value).map_err(|_| out_of_range())?),
      Self::U32 => OwnedDatum::Uint4(u32::try_from(value).map_err(|_| out_of_range())?),
      Self::U64 => OwnedDatum::Uint8(u64::try_from(value).map_err(|_| out_of_range())?),
      Self::U128 => OwnedDatum::Uint128(CompactU128::from_u128(value)),
      Self::I8 | Self::I128 | Self::Int2 | Self::Int4 | Self::Int8 => {
        return Err(out_of_range());
      }
    })
  }

  /// Narrows a value to `i128` when its kind fits.
  pub(crate) fn to_i128_opt(self, value: &Datum<'_>) -> Option<i128> {
    match value {
      Datum::Int1(v) => Some(i128::from(*v)),
      Datum::Int2(v) => Some(i128::from(*v)),
      Datum::Int4(v) => Some(i128::from(*v)),
      Datum::Int8(v) => Some(i128::from(*v)),
      Datum::Int128(v) => Some(v.get()),
      Datum::Uint1(v) => Some(i128::from(*v)),
      Datum::Uint2(v) => Some(i128::from(*v)),
      Datum::Uint4(v) => Some(i128::from(*v)),
      Datum::Uint8(v) => Some(i128::from(*v)),
      Datum::Uint128(v) => i128::try_from(v.get()).ok(),
      _ => None,
    }
  }

  /// Exact signed view, raising `22003` beyond `i128::MAX` or for non-integers.
  pub(crate) fn to_i128(self, value: &Datum<'_>) -> PluginResult<i128> {
    self.to_i128_opt(value).ok_or_else(|| {
      if is_integer_datum(value) {
        out_of_range()
      } else {
        type_err(self, value)
      }
    })
  }

  /// Exact unsigned view, raising `22003` for negatives.
  pub(crate) fn to_u128(self, value: &Datum<'_>) -> PluginResult<u128> {
    match value {
      Datum::Int1(v) => u128::try_from(*v),
      Datum::Int2(v) => u128::try_from(*v),
      Datum::Int4(v) => u128::try_from(*v),
      Datum::Int8(v) => u128::try_from(*v),
      Datum::Int128(v) => u128::try_from(v.get()),
      Datum::Uint1(v) => Ok(u128::from(*v)),
      Datum::Uint2(v) => Ok(u128::from(*v)),
      Datum::Uint4(v) => Ok(u128::from(*v)),
      Datum::Uint8(v) => Ok(u128::from(*v)),
      Datum::Uint128(v) => Ok(v.get()),
      _ => return Err(type_err(self, value)),
    }
    .map_err(|_| out_of_range())
  }

  /// Reinterprets the value as 128 two's-complement bits without range checks.
  pub(crate) fn bit_u128(self, value: &Datum<'_>) -> PluginResult<u128> {
    Ok(match value {
      Datum::Int1(v) => *v as u128,
      Datum::Int2(v) => *v as u128,
      Datum::Int4(v) => *v as u128,
      Datum::Int8(v) => *v as u128,
      Datum::Int128(v) => v.get() as u128,
      Datum::Uint1(v) => u128::from(*v),
      Datum::Uint2(v) => u128::from(*v),
      Datum::Uint4(v) => u128::from(*v),
      Datum::Uint8(v) => u128::from(*v),
      Datum::Uint128(v) => v.get(),
      _ => return Err(type_err(self, value)),
    })
  }

  /// Converts any integer datum into this kind with exact range checking.
  pub(crate) fn cast_to(self, value: &Datum<'_>) -> PluginResult<OwnedDatum> {
    match self.to_i128_opt(value) {
      Some(exact) => self.to_datum_i128(exact),
      None if is_integer_datum(value) => self.to_datum_u128(self.to_u128(value)?),
      None => Err(type_err(self, value)),
    }
  }

  /// Canonical decimal text of one value of this kind.
  pub(crate) fn format(self, value: &Datum<'_>) -> PluginResult<String> {
    Ok(match value {
      Datum::Int1(v) => v.to_string(),
      Datum::Int2(v) => v.to_string(),
      Datum::Int4(v) => v.to_string(),
      Datum::Int8(v) => v.to_string(),
      Datum::Int128(v) => v.get().to_string(),
      Datum::Uint1(v) => v.to_string(),
      Datum::Uint2(v) => v.to_string(),
      Datum::Uint4(v) => v.to_string(),
      Datum::Uint8(v) => v.to_string(),
      Datum::Uint128(v) => v.get().to_string(),
      _ => return Err(type_err(self, value)),
    })
  }

  /// Compares two integer datums without losing the unsigned 128-bit range.
  pub(crate) fn compare(self, left: &Datum<'_>, right: &Datum<'_>) -> PluginResult<Ordering> {
    match (self.to_i128_opt(left), self.to_i128_opt(right)) {
      (Some(left), Some(right)) => Ok(left.cmp(&right)),
      (None, Some(_)) => Ok(Ordering::Greater),
      (Some(_), None) => Ok(Ordering::Less),
      (None, None) => Ok(self.to_u128(left)?.cmp(&self.to_u128(right)?)),
    }
  }
}

/// Result type of mixing two integer operands, matching native `commonInt`.
pub(crate) fn common_int(left: IntKind, right: IntKind) -> IntKind {
  if left.signed() == right.signed() {
    if left.bits() >= right.bits() {
      left
    } else {
      right
    }
  } else {
    let unsigned = if left.signed() { right } else { left };
    if unsigned.bits() == 128 {
      IntKind::U128
    } else {
      IntKind::I128
    }
  }
}

/// Whether a datum carries any integer value.
pub(crate) fn is_integer_datum(value: &Datum<'_>) -> bool {
  matches!(
    value,
    Datum::Int1(_)
      | Datum::Int2(_)
      | Datum::Int4(_)
      | Datum::Int8(_)
      | Datum::Int128(_)
      | Datum::Uint1(_)
      | Datum::Uint2(_)
      | Datum::Uint4(_)
      | Datum::Uint8(_)
      | Datum::Uint128(_)
  )
}

fn parse_core<T: ExtInt>(kind: IntKind, text: &str) -> PluginResult<T> {
  T::parse_text(text).map_err(|err| match err {
    ExtIntError::InvalidInput => plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      format!("invalid input syntax for type {}: \"{text}\"", kind.name()),
    ),
    ExtIntError::OutOfRange => plugin_err(
      SQLSTATE_NUMERIC_OUT_OF_RANGE,
      format!("value \"{text}\" is out of range for type {}", kind.name()),
    ),
    ExtIntError::DivisionByZero => division_by_zero(),
    ExtIntError::BufferTooSmall => plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      format!("invalid input syntax for type {}: \"{text}\"", kind.name()),
    ),
  })
}

/// `22003` for an arithmetic result outside the target range.
pub(crate) fn out_of_range() -> PluginErr {
  plugin_err(SQLSTATE_NUMERIC_OUT_OF_RANGE, "integer out of range")
}

/// `22012` for a zero divisor.
pub(crate) fn division_by_zero() -> PluginErr {
  plugin_err(SQLSTATE_DIVISION_BY_ZERO, "division by zero")
}

/// `22023` for a negative or oversized shift count.
pub(crate) fn invalid_shift() -> PluginErr {
  plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid shift count")
}

/// `42804` for an argument that is not an integer datum.
pub(crate) fn type_err(kind: IntKind, value: &Datum<'_>) -> PluginErr {
  plugin_err(
    SQLSTATE_DATATYPE_MISMATCH,
    format!(
      "expected integer argument for type {}, got {:?}",
      kind.name(),
      value.sql_type()
    ),
  )
}
