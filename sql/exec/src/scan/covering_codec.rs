use anydb_base::{Hash16, Hash32, apply_numeric_scale};
use anydb_tuple::{decode_bool_i64, decode_date_wire};

/// Converts a decoded integer or null `ScalarValue` into a typed `OwnedDatum`.
fn scalar_int_to_datum(val: &ScalarValue, ty: SqlType) -> Result<OwnedDatum> {
  let bad = || Error::Invalid("covering index scalar integer mismatch");
  match val {
    ScalarValue::Null => Ok(OwnedDatum::Null),
    ScalarValue::Int(raw) => Ok(match ty {
      SqlType::Bool => OwnedDatum::Bool(decode_bool_i64(*raw).ok_or_else(bad)?),
      SqlType::Int1 => OwnedDatum::Int1(i8::try_from(*raw).map_err(|_| bad())?),
      SqlType::Int2 | SqlType::Year => OwnedDatum::Int2(i16::try_from(*raw).map_err(|_| bad())?),
      SqlType::Int4 => OwnedDatum::Int4(i32::try_from(*raw).map_err(|_| bad())?),
      SqlType::Int8 => OwnedDatum::Int8(*raw),
      SqlType::Date => OwnedDatum::Date(
        decode_date_wire(*raw).ok_or(Error::Invalid("covering index date is out of range"))?,
      ),
      SqlType::Time => OwnedDatum::Time(*raw),
      SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
        Timestamp::from_microsecond(*raw)
          .map_err(|_| Error::Invalid("covering timestamp is out of range"))?,
      ),
      _ => return Err(bad()),
    }),
    ScalarValue::Uint(raw) => Ok(match ty {
      SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(*raw).map_err(|_| bad())?),
      SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(*raw).map_err(|_| bad())?),
      SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
        OwnedDatum::Uint4(u32::try_from(*raw).map_err(|_| bad())?)
      }
      SqlType::Uint8 | SqlType::Set64 => OwnedDatum::Uint8(*raw),
      SqlType::Oid => OwnedDatum::Oid(u32::try_from(*raw).map_err(|_| bad())?),
      _ => return Err(bad()),
    }),
    _ => Err(bad()),
  }
}

/// Reconstructs one `INCLUDE` `ScalarValue` into its exact `OwnedDatum`.
fn scalar_include_to_datum(
  val: &ScalarValue,
  ty: SqlType,
  numeric_scale: Option<u16>,
) -> Result<OwnedDatum> {
  match val {
    ScalarValue::Null => Ok(OwnedDatum::Null),
    ScalarValue::Int(_) | ScalarValue::Uint(_) => scalar_int_to_datum(val, ty),
    ScalarValue::Float(raw) => match ty {
      SqlType::Float4 | SqlType::BinaryFloat => Ok(OwnedDatum::Float4(*raw as f32)),
      SqlType::Float8 | SqlType::BinaryDouble => Ok(OwnedDatum::Float8(*raw)),
      _ => Err(Error::Invalid("covering include float type mismatch")),
    },
    ScalarValue::Vector(vec) if ty == SqlType::Vector => Ok(OwnedDatum::Vector(vec.clone())),
    ScalarValue::Raw(raw) => decode_include_raw(raw, ty, numeric_scale),
    _ => Err(Error::Invalid("covering include scalar type mismatch")),
  }
}

/// Decodes one lossless `INCLUDE` byte payload into `OwnedDatum`.
fn decode_include_raw(raw: &[u8], ty: SqlType, numeric_scale: Option<u16>) -> Result<OwnedDatum> {
  match ty {
    SqlType::Int128 => {
      let arr: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::Invalid("covering int128 width mismatch"))?;
      Ok(OwnedDatum::Int128(i128::from_be_bytes(arr).into()))
    }
    SqlType::Uint128 => {
      let arr: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::Invalid("covering uint128 width mismatch"))?;
      Ok(OwnedDatum::Uint128(u128::from_be_bytes(arr).into()))
    }
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Clob
    | SqlType::Citext
    | SqlType::Hstore
    | SqlType::Json => {
      let text = from_utf8(raw).map_err(|_| Error::Invalid("covering text is not valid UTF-8"))?;
      Ok(OwnedDatum::Text(LocalHipStr::from(text)))
    }
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => Ok(OwnedDatum::Bytea(LocalHipByt::from(raw))),
    SqlType::Uuid => {
      let uuid =
        Uuid::from_slice(raw).map_err(|_| Error::Invalid("covering uuid width mismatch"))?;
      Ok(OwnedDatum::Uuid(uuid))
    }
    SqlType::TimeTz => {
      if raw.len() != 12 {
        return Err(Error::Invalid("covering timetz width mismatch"));
      }
      let micro = i64::from_be_bytes(
        raw[0..8]
          .try_into()
          .map_err(|_| Error::Invalid("covering timetz slice"))?,
      );
      let offset = i32::from_be_bytes(
        raw[8..12]
          .try_into()
          .map_err(|_| Error::Invalid("covering timetz slice"))?,
      );
      Ok(OwnedDatum::TimeTz(micro, offset))
    }
    SqlType::Interval => {
      if raw.len() != 16 {
        return Err(Error::Invalid("covering interval width mismatch"));
      }
      let month = i32::from_be_bytes(
        raw[0..4]
          .try_into()
          .map_err(|_| Error::Invalid("covering interval slice"))?,
      );
      let day = i32::from_be_bytes(
        raw[4..8]
          .try_into()
          .map_err(|_| Error::Invalid("covering interval slice"))?,
      );
      let micro = i64::from_be_bytes(
        raw[8..16]
          .try_into()
          .map_err(|_| Error::Invalid("covering interval slice"))?,
      );
      Ok(OwnedDatum::Interval(SqlInterval { month, day, micro }))
    }
    SqlType::Numeric | SqlType::Money => {
      let text = from_utf8(raw).map_err(|_| Error::Invalid("covering numeric is not UTF-8"))?;
      let dec = match text {
        "NaN" => SqlDecimal::NaN,
        "Infinity" => SqlDecimal::Infinity,
        "-Infinity" => SqlDecimal::NegInfinity,
        _ => SqlDecimal::finite(
          text
            .parse::<BigDecimal>()
            .map_err(|_| Error::Invalid("covering numeric payload is invalid"))?,
        ),
      };
      Ok(apply_numeric_scale(OwnedDatum::Numeric(dec), numeric_scale))
    }
    SqlType::Inet | SqlType::Cidr => {
      let text = from_utf8(raw).map_err(|_| Error::Invalid("covering inet is not UTF-8"))?;
      let net = text
        .parse()
        .map_err(|_| Error::Invalid("covering inet payload is invalid"))?;
      Ok(OwnedDatum::Inet(net))
    }
    SqlType::Jsonb => {
      let view =
        JsonbRef::from_bytes(raw).ok_or(Error::Invalid("covering jsonb payload is invalid"))?;
      Ok(OwnedDatum::Jsonb(JsonbDoc::from_ref(&view)))
    }
    SqlType::MacAddr => {
      let addr: [u8; 6] = raw
        .try_into()
        .map_err(|_| Error::Invalid("covering macaddr width mismatch"))?;
      Ok(OwnedDatum::MacAddr(addr))
    }
    SqlType::MacAddr8 => {
      let addr: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::Invalid("covering macaddr8 width mismatch"))?;
      Ok(OwnedDatum::MacAddr8(addr))
    }
    SqlType::Hash16 => Ok(OwnedDatum::Hash16(
      Hash16::from_slice(raw).map_err(|_| Error::Invalid("covering hash16 width mismatch"))?,
    )),
    SqlType::Hash32 => Ok(OwnedDatum::Hash32(Box::new(
      Hash32::from_slice(raw).map_err(|_| Error::Invalid("covering hash32 width mismatch"))?,
    ))),
    SqlType::Bit | SqlType::VarBit => Ok(OwnedDatum::Bit(
      OwnedBit::from_wire(raw.into())
        .map_err(|_| Error::Invalid("covering bit payload is invalid"))?,
    )),
    SqlType::TsVector => Ok(OwnedDatum::TsVector(
      OwnedTsVector::from_wire(raw.into())
        .map_err(|_| Error::Invalid("covering tsvector payload is invalid"))?,
    )),
    SqlType::TsQuery => Ok(OwnedDatum::TsQuery(
      OwnedTsQuery::from_wire(raw.into())
        .map_err(|_| Error::Invalid("covering tsquery payload is invalid"))?,
    )),
    _ if ty.is_array() => {
      let arr = SqlArray::from_raw_bytes(LocalHipByt::from(raw))
        .ok_or(Error::Invalid("covering array payload is invalid"))?;
      Ok(OwnedDatum::Array(arr))
    }
    _ => Err(Error::Invalid("unsupported covering include raw type")),
  }
}

/// Fills `out_row` in projection order from decoded key and `INCLUDE` buffers.
fn materialize_covering_row(
  col_li: &[CoveringColSpec],
  key_buf: &[ScalarValue],
  include_buf: &[ScalarValue],
  out_row: &mut Vec<OwnedDatum>,
) -> Result<()> {
  out_row.clear();
  for col in col_li {
    let val = match col.source {
      None => OwnedDatum::Null,
      Some(CoveringSource::Key { buf_pos, .. }) => {
        let scalar = key_buf
          .get(buf_pos)
          .ok_or(Error::Invalid("covering key buffer out of bounds"))?;
        scalar_int_to_datum(scalar, col.sql_type)?
      }
      Some(CoveringSource::Include { buf_pos, .. }) => {
        let scalar = include_buf
          .get(buf_pos)
          .ok_or(Error::Invalid("covering include buffer out of bounds"))?;
        scalar_include_to_datum(scalar, col.sql_type, col.numeric_scale)?
      }
    };
    out_row.push(val);
  }
  Ok(())
}
