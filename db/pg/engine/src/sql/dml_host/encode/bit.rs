//! `bit` and `varbit` assignment coercion into the compact `OwnedBit` form.

use anydb_base::{OwnedBit, OwnedDatum};
use anydb_catalog::ColumnMeta;
use anydb_pg_err::{
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
  SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_type::SqlType;

/// Coerces one value to the compact bit payload of a `bit`/`varbit` column.
pub(super) fn coerce_bit_datum(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  let width = match col.typmod {
    width if width > 0 => Some(width as usize),
    _ if col.pg_type == SqlType::Bit => Some(1),
    _ => None,
  };
  match &value {
    OwnedDatum::Bit(bits) => {
      let len = usize::try_from(bits.bit_len()).map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "bit string length out of range",
        )
      })?;
      bit_fit_len(len, width, col.pg_type)?;
      return Ok(value);
    }
    OwnedDatum::Text(text) => {
      let raw = text.as_str();
      if raw.is_empty() || !raw.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "invalid bit string",
        ));
      }
      bit_fit_len(raw.len(), width, col.pg_type)?;
      let bits = bits_from_count(raw.len(), &pack_bits(raw))?;
      return Ok(OwnedDatum::Bit(bits));
    }
    _ => {}
  }
  let Some(number) = bit_integer(&value) else {
    return Ok(value);
  };
  let width = width.map_or_else(
    || {
      if number < 0 {
        64
      } else {
        (64 - (number as u64).leading_zeros()).max(1) as usize
      }
    },
    |width| width.min(128),
  );
  let bits = bits_from_count(width, &pack_integer_bits(number, width))?;
  Ok(OwnedDatum::Bit(bits))
}

/// Wraps one packed payload into a validated owned bit string.
fn bits_from_count(bit_cnt: usize, packed: &[u8]) -> PgResult<OwnedBit> {
  OwnedBit::from_bits(bit_cnt as u64, packed)
    .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))
}

/// Applies PostgreSQL's assignment rules for a `bit(n)` / `varbit(n)` column.
///
/// Storage assignment never truncates: an over-long value is an error, and a
/// `bit(n)` value must match the declared width exactly.
fn bit_fit_len(len: usize, width: Option<usize>, ty: SqlType) -> PgResult<()> {
  let Some(width) = width else {
    return Ok(());
  };
  if ty == SqlType::VarBit {
    if len > width {
      return Err(pg_error(
        SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
        format!("bit string too long for type bit varying({width})"),
      ));
    }
    return Ok(());
  }
  if len != width {
    return Err(pg_error(
      SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
      format!("bit string length {len} does not match type bit({width})"),
    ));
  }
  Ok(())
}

/// Extracts the integer value of one datum, if it is an integer.
fn bit_integer(value: &OwnedDatum) -> Option<i64> {
  let number = match value {
    OwnedDatum::Int1(v) => i128::from(*v),
    OwnedDatum::Int2(v) => i128::from(*v),
    OwnedDatum::Int4(v) => i128::from(*v),
    OwnedDatum::Int8(v) => i128::from(*v),
    OwnedDatum::Int128(v) => v.get(),
    OwnedDatum::Uint1(v) => i128::from(*v),
    OwnedDatum::Uint2(v) => i128::from(*v),
    OwnedDatum::Uint4(v) => i128::from(*v),
    OwnedDatum::Uint8(v) => i128::from(*v),
    OwnedDatum::Uint128(v) => i128::try_from(v.get()).ok()?,
    _ => return None,
  };
  i64::try_from(number).ok()
}

/// Packs `'0'`/`'1'` characters most significant first into payload bytes.
fn pack_bits(raw: &str) -> Vec<u8> {
  let mut packed = vec![0_u8; raw.len().div_ceil(8)];
  for (idx, byte) in raw.bytes().enumerate() {
    if byte == b'1'
      && let Some(slot) = packed.get_mut(idx / 8)
    {
      *slot |= 0x80 >> (idx % 8);
    }
  }
  packed
}

/// Packs the low `width` bits of one integer, most significant first.
fn pack_integer_bits(value: i64, width: usize) -> Vec<u8> {
  let raw = value as u128;
  let mut packed = vec![0_u8; width.div_ceil(8)];
  for idx in 0..width {
    let shift = width - 1 - idx;
    if shift < 128
      && (raw >> shift) & 1 == 1
      && let Some(slot) = packed.get_mut(idx / 8)
    {
      *slot |= 0x80 >> (idx % 8);
    }
  }
  packed
}
