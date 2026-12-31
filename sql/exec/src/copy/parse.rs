use pg_temporal_wire::{
  Error as TemporalError, PgDate, parse_date, parse_interval, parse_time, parse_time_tz,
  parse_timestamp, parse_timestamp_tz,
};

fn parse_copy_interval(text: &str) -> Result<anydb_base::SqlInterval> {
  if text.split_ascii_whitespace().next().is_none() {
    return Err(Error::Invalid("COPY interval value is empty"));
  }
  let interval = parse_interval(text).map_err(|err| match err {
    TemporalError::OutOfRange => Error::Invalid("COPY interval value is out of range"),
    _ => Error::Invalid("COPY interval value is invalid"),
  })?;
  Ok(anydb_base::SqlInterval {
    month: interval.month,
    day: interval.day,
    micro: interval.micro,
  })
}

/// Parses a PostgreSQL `date` literal into days from the Unix epoch, mapping
/// `infinity` to `i32::MAX` and `-infinity` to `i32::MIN`.
fn parse_copy_date_day(text: &str) -> Option<i32> {
  parse_date(text).ok().map(PgDate::to_unix_day_sentinel)
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
fn parse_copy_time_micro(text: &str) -> Option<i64> {
  parse_time(text).ok()
}

/// Bytes one row contributes to the pipelined write buffer.
fn copy_row_byte(row: &[OwnedDatum]) -> usize {
  row.iter().fold(0usize, |total, value| {
    let heap = match value {
      OwnedDatum::Text(text) => text.len(),
      OwnedDatum::Bytea(raw) => raw.len(),
      OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
      OwnedDatum::Array(array) => array.as_bytes().len(),
      OwnedDatum::Vector(items) => items.len().saturating_mul(size_of::<f32>()),
      OwnedDatum::Bit(bits) => bits.as_bytes().len(),
      OwnedDatum::TsVector(lexeme) => lexeme.as_bytes().len(),
      OwnedDatum::TsQuery(query) => query.as_bytes().len(),
      _ => 0,
    };
    total
      .saturating_add(size_of::<OwnedDatum>())
      .saturating_add(heap)
  })
}

fn parse_field(field: Option<&[u8]>, ty: SqlType) -> Result<OwnedDatum> {
  let Some(raw) = field else {
    return Ok(OwnedDatum::Null);
  };
  if ty == SqlType::Bytea {
    // Binary payloads skip the strict text validation entirely.
    return Ok(OwnedDatum::Bytea(parse_copy_bytea(raw)?.into()));
  }
  // Every remaining type interprets the field as text.
  let field =
    String::from_utf8(raw.to_vec()).map_err(|_| Error::Invalid("COPY payload is not UTF-8"))?;
  if let Some(elem_ty) = ty.array_element() {
    return Ok(OwnedDatum::Array(
      SqlArray::parse_pg_text(elem_ty, field.as_bytes())
        .map_err(|_| Error::Invalid("COPY array value is invalid"))?,
    ));
  }
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(
      anydb_base::parse_pg_bool(&field).ok_or(Error::Invalid("COPY bool value is invalid"))?,
    ),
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
      Timestamp::from_microsecond(parse_copy_timestamp(&field, ty)?)
        .map_err(|_| Error::Invalid("COPY timestamp is out of range"))?,
    ),
    SqlType::Interval => OwnedDatum::Interval(parse_copy_interval(&field)?),
    SqlType::MacAddr => parse_copy_cast(&field, SqlType::MacAddr, "COPY macaddr value is invalid")?,
    SqlType::MacAddr8 => {
      parse_copy_cast(&field, SqlType::MacAddr8, "COPY macaddr8 value is invalid")?
    }
    SqlType::Hash16 => parse_copy_cast(&field, SqlType::Hash16, "COPY hash16 value is invalid")?,
    SqlType::Hash32 => parse_copy_cast(&field, SqlType::Hash32, "COPY hash32 value is invalid")?,
    // Un-typmodded `bit` text must land in a variable-width `VarBit` cast so it
    // is not truncated to a single bit.
    SqlType::Bit | SqlType::VarBit => {
      parse_copy_cast(&field, SqlType::VarBit, "COPY bit value is invalid")?
    }
    SqlType::TsVector => {
      parse_copy_cast(&field, SqlType::TsVector, "COPY tsvector value is invalid")?
    }
    SqlType::TsQuery => parse_copy_cast(&field, SqlType::TsQuery, "COPY tsquery value is invalid")?,
    _ => OwnedDatum::Text(field.into()),
  })
}

/// Casts one text field through the shared cast kernel and owns the result.
fn parse_copy_cast(field: &str, ty: SqlType, message: &'static str) -> Result<OwnedDatum> {
  let eval_ctx = EvalCtx::new(&[], &[]);
  cast_datum(Datum::Text(field), ty, &eval_ctx)
    .map(Datum::into_owned)
    .map_err(|_| Error::Invalid(message))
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
  let Some(hex) = field.strip_prefix(br"\x") else {
    return Ok(field.to_vec());
  };
  pg_bytea::decode_hex(hex).map_err(|err| match err {
    ByteaError::OddLength => Error::Invalid("COPY bytea hex length is odd"),
    _ => Error::Invalid("COPY bytea hex digit is invalid"),
  })
}

fn parse_copy_date(text: &str) -> Result<i32> {
  parse_copy_date_day(text).ok_or(Error::Invalid("COPY date value is invalid"))
}

fn parse_copy_time(text: &str) -> Result<i64> {
  parse_copy_time_micro(text).ok_or(Error::Invalid("COPY time value is invalid"))
}

fn parse_copy_time_tz(text: &str) -> Result<(i64, i32)> {
  parse_time_tz(text).map_err(|_| Error::Invalid("COPY timetz value is invalid"))
}

fn parse_copy_timestamp(text: &str, ty: SqlType) -> Result<i64> {
  let parsed = match ty {
    SqlType::TimestampTz => parse_timestamp_tz(text),
    _ => parse_timestamp(text),
  }
  .map_err(|err| match err {
    TemporalError::OutOfRange => Error::Invalid("COPY timestamp is out of range"),
    _ => Error::Invalid("COPY timestamp value is invalid"),
  })?;
  if parsed.is_infinite() {
    return Err(Error::Invalid("COPY timestamp is infinite"));
  }
  parsed
    .finite()
    .ok_or(Error::Invalid("COPY timestamp value is invalid"))
}
