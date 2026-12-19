fn parse_copy_interval(text: &str) -> Result<anydb_base::SqlInterval> {
  let mut token_iter = text.split_ascii_whitespace();
  let mut month = 0_i32;
  let mut day = 0_i32;
  let mut micro = 0_i64;
  let mut saw_token = false;
  while let Some(token) = token_iter.next() {
    saw_token = true;
    if token.contains(':') {
      micro = micro
        .checked_add(
          parse_copy_time_micro(token).ok_or(Error::Invalid("COPY interval value is invalid"))?,
        )
        .ok_or(Error::Invalid("COPY interval value is out of range"))?;
      continue;
    }
    let value: i32 = token
      .parse()
      .map_err(|_| Error::Invalid("COPY interval value is invalid"))?;
    let unit = token_iter
      .next()
      .ok_or(Error::Invalid("COPY interval unit is missing"))?
      .to_ascii_lowercase();
    if unit.starts_with("year") {
      month = month.saturating_add(value.saturating_mul(12));
    } else if unit.starts_with("mon") {
      month = month.saturating_add(value);
    } else if unit.starts_with("day") {
      day = day.saturating_add(value);
    } else if unit.starts_with("hour") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(3_600_000_000));
    } else if unit.starts_with("min") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(60_000_000));
    } else if unit.starts_with("sec") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(1_000_000));
    } else {
      return Err(Error::Invalid("COPY interval unit is invalid"));
    }
  }
  if !saw_token {
    return Err(Error::Invalid("COPY interval value is empty"));
  }
  Ok(anydb_base::SqlInterval { month, day, micro })
}

/// Parses a PostgreSQL `date` literal into days from the Unix epoch.
fn parse_copy_date_day(text: &str) -> Option<i32> {
  if text.eq_ignore_ascii_case("infinity") {
    return Some(i32::MAX);
  }
  if text.eq_ignore_ascii_case("-infinity") {
    return Some(i32::MIN);
  }
  let (body, bc) = match text.rsplit_once(' ') {
    Some((body, suffix)) if suffix.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  };
  let mut part_iter = body.split('-');
  let year: i64 = part_iter.next()?.parse().ok()?;
  let month: u32 = part_iter.next()?.parse().ok()?;
  let day: u32 = part_iter.next()?.parse().ok()?;
  if part_iter.next().is_some() {
    return None;
  }
  let year = if bc { 1 - year } else { year };
  i32::try_from(unix_day_from_civil(year, month, day)?).ok()
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
fn parse_copy_time_micro(text: &str) -> Option<i64> {
  let text = text.trim();
  let (body, negative) = match text.strip_prefix('-') {
    Some(rest) => (rest, true),
    None => (text.strip_prefix('+').unwrap_or(text), false),
  };
  let mut part_iter = body.split(':');
  let hour: i64 = part_iter.next()?.parse().ok()?;
  let minute: i64 = part_iter.next()?.parse().ok()?;
  let second_part = part_iter.next().unwrap_or("0");
  if part_iter.next().is_some() {
    return None;
  }
  let (second_text, fraction) = second_part
    .split_once('.')
    .map_or((second_part, ""), |(second, fraction)| (second, fraction));
  let second: i64 = second_text.parse().ok()?;
  if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for byte in fraction.bytes() {
    if scale > 0 {
      micro += i64::from(byte - b'0') * scale;
      scale /= 10;
    }
  }
  let total = hour
    .checked_mul(3_600_000_000)?
    .checked_add(minute.checked_mul(60_000_000)?)?
    .checked_add(second.checked_mul(1_000_000)?)?
    .checked_add(micro)?;
  Some(if negative { -total } else { total })
}

/// Splits a trailing numeric timezone offset in seconds east of UTC.
fn split_copy_offset(text: &str) -> Option<(&str, i32)> {
  let raw_slice = text.as_bytes();
  let offset_pos = raw_slice
    .iter()
    .skip(1)
    .position(|&byte| byte == b'+' || byte == b'-')?
    + 1;
  let (body, offset) = text.split_at(offset_pos);
  let negative = offset.starts_with('-');
  let mut part_iter = offset[1..].split(':');
  let hour: i32 = part_iter.next()?.parse().ok()?;
  let minute: i32 = part_iter.next().unwrap_or("0").parse().ok()?;
  let second: i32 = part_iter.next().unwrap_or("0").parse().ok()?;
  let magnitude = hour
    .checked_mul(3_600)?
    .checked_add(minute.checked_mul(60)?)?
    .checked_add(second)?;
  Some((body, if negative { -magnitude } else { magnitude }))
}

fn unix_day_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
  if !(1..=12).contains(&month) || day == 0 || day > month_day_len(year, month) {
    return None;
  }
  let year = if month <= 2 { year - 1 } else { year };
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let year_of_era = year - era * 400;
  let month_prime = if month > 2 {
    i64::from(month - 3)
  } else {
    i64::from(month) + 9
  };
  let day_of_year = (153 * month_prime + 2) / 5 + i64::from(day) - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  Some(era * 146_097 + day_of_era - 719_468)
}

const fn month_day_len(year: i64, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
    2 => 28,
    _ => 0,
  }
}

/// Bytes one row contributes to the pipelined write buffer.
fn copy_row_byte(row: &[OwnedDatum]) -> usize {
  row.iter().fold(0usize, |total, value| {
    let heap = match value {
      OwnedDatum::Text(text) => text.len(),
      OwnedDatum::Bytea(raw) => raw.len(),
      _ => 0,
    };
    total
      .saturating_add(size_of::<OwnedDatum>())
      .saturating_add(heap)
  })
}

fn parse_field(field: CopyField, ty: SqlType) -> Result<OwnedDatum> {
  let raw = match field {
    CopyField::Null => return Ok(OwnedDatum::Null),
    CopyField::Value(raw) => raw,
  };
  if ty == SqlType::Bytea {
    // Binary payloads skip the strict text validation entirely.
    return Ok(OwnedDatum::Bytea(parse_copy_bytea(&raw)?.into()));
  }
  // Every remaining type interprets the field as text.
  let field = String::from_utf8(raw).map_err(|_| Error::Invalid("COPY payload is not UTF-8"))?;
  if let Some(elem_ty) = ty.array_element() {
    return Ok(OwnedDatum::Array(
      SqlArray::parse_pg_text(elem_ty, field.as_bytes())
        .map_err(|_| Error::Invalid("COPY array value is invalid"))?,
    ));
  }
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(parse_copy_bool(&field)?),
    SqlType::Int1 => OwnedDatum::Int1(parse_copy_int(&field, "i8")?),
    SqlType::Uint1 => OwnedDatum::Uint1(parse_copy_int(&field, "u8")?),
    SqlType::Int2 => OwnedDatum::Int2(parse_copy_int(&field, "int2")?),
    SqlType::Uint2 => OwnedDatum::Uint2(parse_copy_int(&field, "u16")?),
    SqlType::Int4 => OwnedDatum::Int4(parse_copy_int(&field, "int4")?),
    SqlType::Uint4 => OwnedDatum::Uint4(parse_copy_int(&field, "u32")?),
    SqlType::Int8 => OwnedDatum::Int8(parse_copy_int(&field, "int8")?),
    SqlType::Uint8 => OwnedDatum::Uint8(parse_copy_int(&field, "u64")?),
    SqlType::Int128 => OwnedDatum::Int128(parse_copy_int::<i128>(&field, "i128")?.into()),
    SqlType::Uint128 => OwnedDatum::Uint128(parse_copy_int::<u128>(&field, "u128")?.into()),
    SqlType::Oid => OwnedDatum::Oid(parse_copy_int(&field, "oid")?),
    SqlType::Float4 => OwnedDatum::Float4(parse_copy_float(&field, "float4")?),
    SqlType::Float8 => OwnedDatum::Float8(parse_copy_float(&field, "float8")?),
    SqlType::Numeric => match SqlDecimal::from_str(&field) {
      Ok(decimal) => OwnedDatum::Numeric(decimal),
      Err(_) => return Err(Error::Invalid("COPY numeric value is invalid")),
    },
    SqlType::Money => match SqlDecimal::from_str(&field) {
      Ok(decimal) if decimal.is_finite() => OwnedDatum::Numeric(decimal),
      _ => return Err(Error::Invalid("COPY numeric value is invalid")),
    },
    SqlType::Vector => parse_copy_vector(&field)?,
    SqlType::Jsonb => {
      let doc = JsonbDoc::from_json_str(&field)
        .map_err(|_| Error::Invalid("COPY jsonb value is invalid"))?;
      OwnedDatum::Jsonb(doc)
    }
    // `json` keeps the original text; wrapping it in the binary `jsonb` form
    // would silently change the declared type and its duplicate-key hex_raw.
    SqlType::Json => OwnedDatum::Text(field.into()),
    SqlType::Uuid => OwnedDatum::Uuid(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY uuid value is invalid"))?,
    ),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY inet value is invalid"))?,
    ),
    SqlType::Date => OwnedDatum::Date(parse_copy_date(&field)?),
    SqlType::Time => OwnedDatum::Time(parse_copy_time(&field)?),
    SqlType::TimeTz => {
      let (micro, offset) = parse_copy_time_tz(&field)?;
      OwnedDatum::TimeTz(micro, offset)
    }
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(parse_copy_timestamp(&field)?)
        .map_err(|_| Error::Invalid("COPY timestamp is out of range"))?,
    ),
    SqlType::Interval => OwnedDatum::Interval(parse_copy_interval(&field)?),
    _ => OwnedDatum::Text(field.into()),
  })
}

fn parse_copy_bool(field: &str) -> Result<bool> {
  match field.to_ascii_lowercase().as_str() {
    "t" | "true" | "on" | "yes" | "1" => Ok(true),
    "f" | "false" | "off" | "no" | "0" => Ok(false),
    _ => Err(Error::Invalid("COPY bool value is invalid")),
  }
}

fn parse_copy_int<T: FromStr>(field: &str, name: &'static str) -> Result<T> {
  field.trim_ascii().parse().map_err(|_| {
    Error::Invalid(match name {
      "i8" => "COPY i8 value is invalid",
      "u8" => "COPY u8 value is invalid",
      "int2" => "COPY int2 value is invalid",
      "u16" => "COPY u16 value is invalid",
      "int4" => "COPY int4 value is invalid",
      "u32" => "COPY u32 value is invalid",
      "int8" => "COPY int8 value is invalid",
      "u64" => "COPY u64 value is invalid",
      "i128" => "COPY i128 value is invalid",
      "u128" => "COPY u128 value is invalid",
      _ => "COPY oid value is invalid",
    })
  })
}

fn parse_copy_float<T: FromStr>(field: &str, name: &'static str) -> Result<T> {
  let value = field.trim_ascii().parse().map_err(|_| {
    Error::Invalid(match name {
      "float4" => "COPY float4 value is invalid",
      _ => "COPY float8 value is invalid",
    })
  })?;
  Ok(value)
}

fn parse_copy_vector(field: &str) -> Result<OwnedDatum> {
  let inner = field
    .trim_ascii()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or(Error::Invalid("COPY vector value is invalid"))?;
  if inner.trim_ascii().is_empty() {
    return Ok(OwnedDatum::Vector(Vec::new()));
  }
  let mut out = Vec::new();
  for part in inner.split(',') {
    let val = part
      .trim_ascii()
      .parse::<f32>()
      .map_err(|_| Error::Invalid("COPY vector element is invalid"))?;
    if !val.is_finite() {
      return Err(Error::Invalid("COPY vector element must be finite"));
    }
    out.push(if val == 0.0 { 0.0 } else { val });
  }
  Ok(OwnedDatum::Vector(out))
}

/// Decodes PostgreSQL `bytea` bytes, including the `\x` hex form.
///
/// Non-hex payloads keep their raw bytes, so octal escapes already decoded by
/// the text parser reach the column without a UTF-8 round trip.
fn parse_copy_bytea(field: &[u8]) -> Result<Vec<u8>> {
  if let Some(hex) = field.strip_prefix(b"\\x") {
    if hex.len() % 2 != 0 {
      return Err(Error::Invalid("COPY bytea hex length is odd"));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_chunks::<2>().0 {
      let high = hex_digit(pair[0]).ok_or(Error::Invalid("COPY bytea hex digit is invalid"))?;
      let low = hex_digit(pair[1]).ok_or(Error::Invalid("COPY bytea hex digit is invalid"))?;
      out.push(high << 4 | low);
    }
    return Ok(out);
  }
  Ok(field.to_vec())
}

const fn hex_digit(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

fn parse_copy_date(text: &str) -> Result<i32> {
  parse_copy_date_day(text).ok_or(Error::Invalid("COPY date value is invalid"))
}

fn parse_copy_time(text: &str) -> Result<i64> {
  parse_copy_time_micro(text).ok_or(Error::Invalid("COPY time value is invalid"))
}

fn parse_copy_time_tz(text: &str) -> Result<(i64, i32)> {
  let (body, offset) = match split_copy_offset(text) {
    Some(split) => split,
    None => (text, 0),
  };
  let micro = parse_copy_time_micro(body).ok_or(Error::Invalid("COPY timetz value is invalid"))?;
  Ok((micro, offset))
}

fn parse_copy_timestamp(text: &str) -> Result<i64> {
  let split = text
    .find(['T', ' '])
    .ok_or(Error::Invalid("COPY timestamp value is invalid"))?;
  let day = i64::from(
    parse_copy_date_day(&text[..split]).ok_or(Error::Invalid("COPY timestamp value is invalid"))?,
  );
  if day == i64::from(i32::MAX) || day == i64::from(i32::MIN) {
    return Err(Error::Invalid("COPY timestamp is infinite"));
  }
  let rest = text[split + 1..].trim();
  let (body, offset) = match split_copy_offset(rest) {
    Some(split) => split,
    None => (rest, 0),
  };
  let time =
    parse_copy_time_micro(body).ok_or(Error::Invalid("COPY timestamp value is invalid"))?;
  day
    .checked_mul(86_400_000_000)
    .and_then(|value| value.checked_add(time))
    .and_then(|value| value.checked_sub(i64::from(offset).checked_mul(1_000_000)?))
    .ok_or(Error::Invalid("COPY timestamp is out of range"))
}
