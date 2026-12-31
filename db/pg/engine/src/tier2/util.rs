//! Shared Tier-2 helpers.

use anydb_base::SqlDecimal;
use anydb_partition::{DecimalKey, FloatKey};
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;

/// Error returned when converting a decimal literal or datum to a [`DecimalKey`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalKeyErr {
  /// Input is not a valid decimal representation (or is non-finite).
  InvalidSyntax,
  /// Normalized value exceeds the 128-bit [`DecimalKey`] mantissa or scale range.
  OutOfRange,
}

/// Parses a plain or scientific-notation decimal string into a [`DecimalKey`].
pub fn try_parse_decimal_key(raw: &str) -> Result<DecimalKey, DecimalKeyErr> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Err(DecimalKeyErr::InvalidSyntax);
  }
  let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
    (true, rest)
  } else if let Some(rest) = trimmed.strip_prefix('+') {
    (false, rest)
  } else {
    (false, trimmed)
  };
  let (mant_raw, exp) = match unsigned.split_once(['e', 'E']) {
    Some((mant, exp_str)) => {
      if exp_str.is_empty() {
        return Err(DecimalKeyErr::InvalidSyntax);
      }
      let exp_unsigned = exp_str.strip_prefix(['+', '-']).unwrap_or(exp_str);
      if exp_unsigned.is_empty() || !exp_unsigned.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DecimalKeyErr::InvalidSyntax);
      }
      let exp = exp_str
        .parse::<i64>()
        .map_err(|_| DecimalKeyErr::OutOfRange)?;
      (mant, exp)
    }
    None => (unsigned, 0_i64),
  };
  let (int_raw, frac_raw) = match mant_raw.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (mant_raw, ""),
  };
  if (int_raw.is_empty() && frac_raw.is_empty())
    || !int_raw.bytes().all(|b| b.is_ascii_digit())
    || !frac_raw.bytes().all(|b| b.is_ascii_digit())
  {
    return Err(DecimalKeyErr::InvalidSyntax);
  }
  let int_part = int_raw.trim_start_matches('0');
  let frac_part = frac_raw.trim_end_matches('0');
  if int_part.is_empty() && frac_part.is_empty() {
    return Ok(DecimalKey::new(0, 0));
  }
  let mut digits = String::with_capacity(int_part.len() + frac_part.len());
  digits.push_str(int_part);
  digits.push_str(frac_part);
  let mut scale = (frac_part.len() as i128) - i128::from(exp);
  while scale > 0 && digits.ends_with('0') {
    digits.pop();
    scale -= 1;
  }
  if digits.is_empty() {
    return Ok(DecimalKey::new(0, 0));
  }
  let mut mag = digits
    .parse::<u128>()
    .map_err(|_| DecimalKeyErr::OutOfRange)?;
  let final_scale = if scale < 0 {
    let shift = u32::try_from(-scale).map_err(|_| DecimalKeyErr::OutOfRange)?;
    for _ in 0..shift {
      mag = mag.checked_mul(10).ok_or(DecimalKeyErr::OutOfRange)?;
    }
    0_u32
  } else {
    u32::try_from(scale).map_err(|_| DecimalKeyErr::OutOfRange)?
  };
  let signed = if mag == 0 {
    0_i128
  } else if neg {
    if mag == (i128::MAX as u128) + 1 {
      i128::MIN
    } else {
      -i128::try_from(mag).map_err(|_| DecimalKeyErr::OutOfRange)?
    }
  } else {
    i128::try_from(mag).map_err(|_| DecimalKeyErr::OutOfRange)?
  };
  Ok(DecimalKey::new(signed, final_scale))
}

/// Parses a plain decimal string (such as `"-12.340"`) into a [`DecimalKey`].
pub fn parse_decimal_key(raw: &str) -> Option<DecimalKey> {
  try_parse_decimal_key(raw).ok()
}

/// Evaluates generated columns on `row` through `host`.
pub(crate) fn recompute_generated_with_host<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  meta: &TableMeta,
  row: &mut RowImage,
  host: &mut EmbedRoutineHost<B, P>,
) -> Result<(), Tier2Error> {
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped || col.attgenerated == GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr_sql)) = &col.default_val else {
      continue;
    };
    let val = host
      .eval_row_expr(meta, expr_sql.as_str(), None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    // The expression result must match the declared column type before the
    // row is encoded; otherwise a wider literal produces an undecodable cell.
    let val =
      coerce_for_column(col, val).map_err(|err| Tier2Error::message(err.message.to_string()))?;
    if let Some(slot) = row.val_li.get_mut(idx) {
      *slot = val;
    }
  }
  Ok(())
}

/// Converts a scalar datum into a partition routing key value, failing explicitly
/// on out-of-range big decimals, non-finite numerics, or unsupported types.
pub fn try_datum_to_part_value(datum: &OwnedDatum) -> Result<PartValue, Tier2Error> {
  match datum {
    OwnedDatum::Null => Ok(PartValue::Null),
    OwnedDatum::Bool(b) => Ok(PartValue::Bool(*b)),
    OwnedDatum::Int1(v) => Ok(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int2(v) => Ok(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int4(v) => Ok(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int8(v) => Ok(PartValue::Int(*v)),
    OwnedDatum::Uint1(v) => Ok(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint2(v) => Ok(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint4(v) => Ok(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint8(v) => Ok(PartValue::Uint(*v)),
    OwnedDatum::Float4(v) => Ok(PartValue::Float(FloatKey::new(f64::from(*v)))),
    OwnedDatum::Float8(v) => Ok(PartValue::Float(FloatKey::new(*v))),
    OwnedDatum::Numeric(dec) => match dec {
      SqlDecimal::Small(small) => {
        if let Ok(scale) = u32::try_from(small.scale()) {
          Ok(PartValue::Decimal(DecimalKey::new(small.coef(), scale)))
        } else {
          try_parse_decimal_key(&dec.to_string())
            .map(PartValue::Decimal)
            .map_err(|err| match err {
              DecimalKeyErr::OutOfRange => {
                Tier2Error::message("numeric partition key exceeds 128-bit DecimalKey range")
              }
              DecimalKeyErr::InvalidSyntax => Tier2Error::message("invalid numeric partition key"),
            })
        }
      }
      SqlDecimal::Big(_) => try_parse_decimal_key(&dec.to_string())
        .map(PartValue::Decimal)
        .map_err(|err| match err {
          DecimalKeyErr::OutOfRange => {
            Tier2Error::message("numeric partition key exceeds 128-bit DecimalKey range")
          }
          DecimalKeyErr::InvalidSyntax => Tier2Error::message("invalid numeric partition key"),
        }),
      SqlDecimal::NaN | SqlDecimal::Infinity | SqlDecimal::NegInfinity => Err(Tier2Error::message(
        "non-finite numeric value is not supported as a partition key",
      )),
    },
    OwnedDatum::Text(s) => Ok(PartValue::Text(s.clone())),
    OwnedDatum::Bytea(b) => Ok(PartValue::Bytes(b.clone())),
    _ => Err(Tier2Error::message("unsupported partition key datum type")),
  }
}
