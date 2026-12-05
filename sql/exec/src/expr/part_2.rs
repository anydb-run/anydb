/// Compares a `numeric` value against an integer or floating datum.
///
/// `IN (subquery)`, joins and sorts may leave the two sides at different
/// numeric widths after a common type was chosen at bind time; comparing the
/// canonical byte encodings would order them by tag instead of value.
fn cmp_numeric_mixed(left: &OwnedDatum, right: &OwnedDatum) -> Option<Ordering> {
  match (left, right) {
    (OwnedDatum::Numeric(left), OwnedDatum::Numeric(right)) => Some(left.cmp(right)),
    (OwnedDatum::Numeric(numeric), datum) => {
      if let Some(decimal) = decimal_of(datum) {
        return numeric.to_big_decimal().map(|left| left.cmp(&decimal));
      }
      let float = float_of(datum)?;
      Some(cmp_f64(numeric.to_f64_lossy()?, float))
    }
    (datum, OwnedDatum::Numeric(numeric)) => {
      if let Some(decimal) = decimal_of(datum) {
        return numeric.to_big_decimal().map(|right| decimal.cmp(&right));
      }
      let float = float_of(datum)?;
      Some(cmp_f64(float, numeric.to_f64_lossy()?))
    }
    (OwnedDatum::Float4(left), right) => Some(cmp_f64(f64::from(*left), integer_as_f64(right)?)),
    (OwnedDatum::Float8(left), right) => Some(cmp_f64(*left, integer_as_f64(right)?)),
    (left, OwnedDatum::Float4(right)) => Some(cmp_f64(integer_as_f64(left)?, f64::from(*right))),
    (left, OwnedDatum::Float8(right)) => Some(cmp_f64(integer_as_f64(left)?, *right)),
    _ => None,
  }
}

/// Exact decimal form of an integer datum.
fn decimal_of(value: &OwnedDatum) -> Option<BigDecimal> {
  let number = match value {
    OwnedDatum::Int1(value) => i128::from(*value),
    OwnedDatum::Int2(value) => i128::from(*value),
    OwnedDatum::Int4(value) => i128::from(*value),
    OwnedDatum::Int8(value) => i128::from(*value),
    OwnedDatum::Int128(value) => *value,
    OwnedDatum::Uint1(value) => i128::from(*value),
    OwnedDatum::Uint2(value) => i128::from(*value),
    OwnedDatum::Uint4(value) => i128::from(*value),
    OwnedDatum::Uint8(value) => i128::from(*value),
    OwnedDatum::Uint128(value) => i128::try_from(*value).ok()?,
    _ => return None,
  };
  Some(BigDecimal::from(number))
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
    OwnedDatum::Int128(value) => *value as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Uint128(value) => *value as f64,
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
    OwnedDatum::Int128(value) => IntKey::Signed(*value),
    OwnedDatum::Uint1(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint2(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint4(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint8(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint128(value) => IntKey::Unsigned(*value),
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
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    OwnedDatum::Bytea(value) => bytea_text(value),
    OwnedDatum::Uuid(value) => value.to_string(),
    OwnedDatum::Timestamp(value) => timestamp_text(*value),
    OwnedDatum::Date(value) => date_text(*value),
    OwnedDatum::Time(value) => time_text(*value),
    OwnedDatum::TimeTz(value, offset) => format!("{}{}", time_text(*value), zone_text(*offset)),
    OwnedDatum::Interval(value) => value.to_string(),
    OwnedDatum::Vector(value) => {
      let mut out = String::from("[");
      for (index, element) in value.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        out.push_str(&element.to_string());
      }
      out.push(']');
      out
    }
    OwnedDatum::Oid(value) => value.to_string(),
    OwnedDatum::Jsonb(value) => {
      if let Some(jb) = JsonbRef::from_bytes(value.as_slice()) {
        let mut raw = Vec::with_capacity(value.len());
        jb.write_json(&mut raw);
        String::from_utf8(raw).unwrap_or_default()
      } else {
        String::from_utf8_lossy(value).into_owned()
      }
    }
    OwnedDatum::Inet(value) => value.to_string(),
    OwnedDatum::Numeric(value) => value.to_string(),
    OwnedDatum::Array(value) => value.to_string(),
  }
}

/// `bytea` hexadecimal output, matching `SET bytea_output = 'hex'`.
fn bytea_text(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(2 + raw.len().saturating_mul(2));
  out.push_str("\\x");
  for byte in raw {
    out.push(char::from(HEX[usize::from(byte >> 4)]));
    out.push(char::from(HEX[usize::from(byte & 0x0f)]));
  }
  out
}

/// `timestamp` output as `YYYY-MM-DD HH:MM:SS[.ffffff]`.
fn timestamp_text(value: Timestamp) -> String {
  let micro = value.as_microsecond();
  let day = micro.div_euclid(86_400_000_000);
  let rem = micro.rem_euclid(86_400_000_000);
  let day = i32::try_from(day).unwrap_or_default();
  format!("{} {}", date_text(day), time_text(rem))
}

/// `date` output as `YYYY-MM-DD`.
fn date_text(epoch_day: i32) -> String {
  let (year, month, day) = civil_from_day(epoch_day);
  format!("{year:04}-{month:02}-{day:02}")
}

/// Civil date of one day offset from the Unix epoch.
fn civil_from_day(epoch_day: i32) -> (i32, u32, u32) {
  let z = epoch_day + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let day_of_era = z - era * 146_097;
  let year_of_era =
    (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let year = year_of_era + era * 400;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let month_prime = (5 * day_of_year + 2) / 153;
  let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
  let month = if month_prime < 10 {
    month_prime + 3
  } else {
    month_prime - 9
  };
  (
    year + i32::from(month <= 2),
    u32::try_from(month).unwrap_or(1),
    u32::try_from(day).unwrap_or(1),
  )
}

/// `time` output as `HH:MM:SS[.ffffff]`.
fn time_text(micro: i64) -> String {
  // PostgreSQL allows the exact end of day as `24:00:00`.
  if micro == 86_400_000_000 {
    return "24:00:00".to_owned();
  }
  let micro = micro.rem_euclid(86_400_000_000);
  let second = micro / 1_000_000;
  let fraction = micro % 1_000_000;
  let mut out = format!(
    "{:02}:{:02}:{:02}",
    second / 3_600,
    (second / 60) % 60,
    second % 60
  );
  if fraction != 0 {
    let mut tail = format!(".{fraction:06}");
    while tail.ends_with('0') {
      tail.pop();
    }
    out.push_str(&tail);
  }
  out
}

/// UTC offset of `timetz` as `+HH:MM`.
fn zone_text(offset: i32) -> String {
  let sign = if offset < 0 { '-' } else { '+' };
  let offset = offset.abs();
  format!("{sign}{:02}:{:02}", offset / 3_600, (offset / 60) % 60)
}
