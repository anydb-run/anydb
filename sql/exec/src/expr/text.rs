/// Compares a `numeric` value against an integer or floating datum.
///
/// `IN (subquery)`, joins and sorts may leave the two sides at different
/// numeric widths after a common type was chosen at bind time; comparing the
/// canonical byte encodings would order them by tag instead of value.
fn cmp_numeric_mixed(left: &OwnedDatum, right: &OwnedDatum) -> Option<Ordering> {
  match (left, right) {
    (OwnedDatum::Numeric(left), OwnedDatum::Numeric(right)) => Some(left.cmp(right)),
    (OwnedDatum::Numeric(numeric), datum) => {
      if let Some(other) = sql_decimal_of(datum) {
        return Some(numeric.cmp(&other));
      }
      let float = float_of(datum)?;
      cmp_numeric_float(numeric, float)
    }
    (datum, OwnedDatum::Numeric(numeric)) => {
      if let Some(other) = sql_decimal_of(datum) {
        return Some(other.cmp(numeric));
      }
      let float = float_of(datum)?;
      cmp_numeric_float(numeric, float).map(Ordering::reverse)
    }
    (OwnedDatum::Float4(left), right) => Some(cmp_f64(f64::from(*left), integer_as_f64(right)?)),
    (OwnedDatum::Float8(left), right) => Some(cmp_f64(*left, integer_as_f64(right)?)),
    (left, OwnedDatum::Float4(right)) => Some(cmp_f64(integer_as_f64(left)?, f64::from(*right))),
    (left, OwnedDatum::Float8(right)) => Some(cmp_f64(integer_as_f64(left)?, *right)),
    _ => None,
  }
}

/// Exact order of one decimal against one float.
///
/// The float widens into its exact decimal form instead of rounding the
/// decimal onto the `f64` mantissa grid, so `9007199254740993` stays greater
/// than the nearest representable `9007199254740992.0`.
fn cmp_numeric_float(numeric: &SqlDecimal, float: f64) -> Option<Ordering> {
  let other = match float.classify() {
    FpCategory::Nan => SqlDecimal::NaN,
    FpCategory::Infinite if float > 0.0 => SqlDecimal::Infinity,
    FpCategory::Infinite => SqlDecimal::NegInfinity,
    _ => SqlDecimal::finite(BigDecimal::try_from(float).ok()?),
  };
  Some(numeric.cmp(&other))
}

/// Exact decimal form of every integer datum, including `Oid`.
fn sql_decimal_of(value: &OwnedDatum) -> Option<SqlDecimal> {
  Some(match value {
    OwnedDatum::Int1(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Int2(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Int4(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Int8(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Int128(value) => SqlDecimal::small(value.get(), 0),
    OwnedDatum::Uint1(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Uint2(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Uint4(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Uint8(value) => SqlDecimal::small(i128::from(*value), 0),
    OwnedDatum::Uint128(value) => i128::try_from(value.get()).map_or_else(
      |_| SqlDecimal::finite(BigDecimal::from(value.get())),
      |value| SqlDecimal::small(value, 0),
    ),
    OwnedDatum::Oid(value) => SqlDecimal::small(i128::from(*value), 0),
    _ => return None,
  })
}

/// Floating value of a floating datum.
fn float_of(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float4(value) => Some(f64::from(*value)),
    OwnedDatum::Float8(value) => Some(*value),
    _ => None,
  }
}

/// Floating value of an integer datum that fits exactly enough for comparison.
fn integer_as_f64(value: &OwnedDatum) -> Option<f64> {
  Some(match value {
    OwnedDatum::Int1(value) => f64::from(*value),
    OwnedDatum::Int2(value) => f64::from(*value),
    OwnedDatum::Int4(value) => f64::from(*value),
    OwnedDatum::Int8(value) => *value as f64,
    OwnedDatum::Int128(value) => value.get() as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Uint128(value) => value.get() as f64,
    OwnedDatum::Oid(value) => f64::from(*value),
    _ => return None,
  })
}

/// Normalized integer domain shared by every signed and unsigned width.
#[derive(Clone, Copy)]
enum IntKey {
  Signed(i128),
  Unsigned(u128),
}

fn int_key(value: &OwnedDatum) -> Option<IntKey> {
  Some(match value {
    OwnedDatum::Int1(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int2(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int4(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int8(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int128(value) => IntKey::Signed(value.get()),
    OwnedDatum::Uint1(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint2(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint4(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint8(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint128(value) => IntKey::Unsigned(value.get()),
    OwnedDatum::Oid(value) => IntKey::Unsigned(u128::from(*value)),
    _ => return None,
  })
}

fn cmp_int_key(left: IntKey, right: IntKey) -> Ordering {
  match (left, right) {
    (IntKey::Signed(left), IntKey::Signed(right)) => left.cmp(&right),
    (IntKey::Unsigned(left), IntKey::Unsigned(right)) => left.cmp(&right),
    (IntKey::Signed(left), IntKey::Unsigned(right)) => {
      if left < 0 {
        Ordering::Less
      } else {
        (left as u128).cmp(&right)
      }
    }
    (IntKey::Unsigned(left), IntKey::Signed(right)) => {
      if right < 0 {
        Ordering::Greater
      } else {
        left.cmp(&(right as u128))
      }
    }
  }
}

/// Orders floats with `NaN` after every number, as PostgreSQL does.
fn cmp_f64(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// PostgreSQL text output of one non-`NULL` datum.
///
/// `COPY TO`, `array_agg` and diagnostics share this conversion so a value
/// never leaks its Rust debug representation.
pub fn datum_text(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => "NULL".to_owned(),
    OwnedDatum::Bool(value) => (if *value { "t" } else { "f" }).to_owned(),
    OwnedDatum::Timestamp(value) => timestamp_text(*value),
    OwnedDatum::Vector(value) => {
      let mut out = String::from("[");
      let mut buffer = ZmijBuffer::new();
      for (index, element) in value.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        out.push_str(buffer.format_finite(*element));
      }
      out.push(']');
      out
    }
    _ => anydb_expr::datum_to_text(value.as_datum()).unwrap_or_default(),
  }
}

/// `timestamp` output as `YYYY-MM-DD HH:MM:SS[.ffffff]`.
fn timestamp_text(value: Timestamp) -> String {
  let micro = value.as_microsecond();
  let day = i32::try_from(micro.div_euclid(86_400_000_000)).unwrap_or_default();
  let rem = micro.rem_euclid(86_400_000_000);
  let mut out = String::with_capacity(32);
  let _ = write_date(&mut out, day);
  out.push(' ');
  let _ = write_time(&mut out, rem);
  out
}
