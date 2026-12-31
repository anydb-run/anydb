//! Integer column coercion with range diagnostics.

use anydb_base::OwnedDatum;
use anydb_exec::Error as AnyDbExecError;
use anydb_expr::Error as AnyDbExprError;
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_proto::{DecodeBuf, PgResult, pg_error};
use anydb_spi_type::SqlType;

use crate::sql::exec_bridge::exec_diag;

pub(super) fn coerce_integer_datum(target: SqlType, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if let OwnedDatum::Text(text) = &value {
    let mut buf = DecodeBuf::new();
    let datum = buf
      .decode_text(target, text.as_bytes())
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
    return Ok(OwnedDatum::from(datum));
  }
  let range_err = || {
    exec_diag(AnyDbExecError::from(AnyDbExprError::NumericOutOfRange(
      "integer",
    )))
  };
  if matches!(
    target,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    let unsigned: u128 = match &value {
      OwnedDatum::Uint1(v) => u128::from(*v),
      OwnedDatum::Uint2(v) => u128::from(*v),
      OwnedDatum::Uint4(v) => u128::from(*v),
      OwnedDatum::Uint8(v) => u128::from(*v),
      OwnedDatum::Uint128(v) => v.get(),
      OwnedDatum::Int1(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int2(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int4(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int8(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int128(v) => u128::try_from(v.get()).map_err(|_| range_err())?,
      OwnedDatum::Float4(v) => {
        let r = f64::from(*v).round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Float8(v) => {
        let r = v.round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Numeric(num) => num.to_u128_trunc().ok_or_else(range_err)?,
      _ => return Ok(value),
    };
    return Ok(match target {
      SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint4 => OwnedDatum::Uint4(u32::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint8 => OwnedDatum::Uint8(u64::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint128 => OwnedDatum::Uint128(unsigned.into()),
      _ => value,
    });
  }
  let signed: i128 = match &value {
    OwnedDatum::Int1(v) => i128::from(*v),
    OwnedDatum::Int2(v) => i128::from(*v),
    OwnedDatum::Int4(v) => i128::from(*v),
    OwnedDatum::Int8(v) => i128::from(*v),
    OwnedDatum::Int128(v) => v.get(),
    OwnedDatum::Uint1(v) => i128::from(*v),
    OwnedDatum::Uint2(v) => i128::from(*v),
    OwnedDatum::Uint4(v) => i128::from(*v),
    OwnedDatum::Uint8(v) => i128::from(*v),
    OwnedDatum::Uint128(v) => i128::try_from(v.get()).map_err(|_| range_err())?,
    OwnedDatum::Float4(v) => {
      let r = f64::from(*v).round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Float8(v) => {
      let r = v.round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Numeric(num) => num.to_i128_trunc().ok_or_else(range_err)?,
    _ => return Ok(value),
  };
  Ok(match target {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int2 => OwnedDatum::Int2(i16::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int128 => OwnedDatum::Int128(signed.into()),
    _ => value,
  })
}
