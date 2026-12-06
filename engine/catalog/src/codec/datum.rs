//! Canonical `OwnedDatum` codec.

use super::*;

pub(crate) fn encode_datum(w: &mut wire::Writer, value: &OwnedDatum) -> Result<()> {
  match value {
    OwnedDatum::Null => w.u8(datum_tag::NULL),
    OwnedDatum::Bool(value) => {
      w.u8(datum_tag::BOOL);
      w.u8(u8::from(*value));
    }
    OwnedDatum::Int1(value) => {
      w.u8(datum_tag::INT1);
      w.u8(*value as u8);
    }
    OwnedDatum::Uint1(value) => {
      w.u8(datum_tag::UINT1);
      w.u8(*value);
    }
    OwnedDatum::Int2(value) => {
      w.u8(datum_tag::INT2);
      w.i32(i32::from(*value));
    }
    OwnedDatum::Uint2(value) => {
      w.u8(datum_tag::UINT2);
      w.u32(u32::from(*value));
    }
    OwnedDatum::Int4(value) => {
      w.u8(datum_tag::INT4);
      w.i32(*value);
    }
    OwnedDatum::Uint4(value) => {
      w.u8(datum_tag::UINT4);
      w.u32(*value);
    }
    OwnedDatum::Int8(value) => {
      w.u8(datum_tag::INT8);
      w.i64(*value);
    }
    OwnedDatum::Uint8(value) => {
      w.u8(datum_tag::UINT8);
      w.u64(*value);
    }
    OwnedDatum::Int128(value) => {
      w.u8(datum_tag::INT128);
      w.i128(*value);
    }
    OwnedDatum::Uint128(value) => {
      w.u8(datum_tag::UINT128);
      w.u128(*value);
    }
    OwnedDatum::Float4(value) => {
      w.u8(datum_tag::FLOAT4);
      w.f32(*value);
    }
    OwnedDatum::Float8(value) => {
      w.u8(datum_tag::FLOAT8);
      w.u64(value.to_bits());
    }
    OwnedDatum::Text(value) => {
      w.u8(datum_tag::TEXT);
      w.text(value.as_str())?;
    }
    OwnedDatum::Bytea(value) => {
      w.u8(datum_tag::BYTEA);
      w.raw(value.as_slice())?;
    }
    OwnedDatum::Uuid(value) => {
      w.u8(datum_tag::UUID);
      w.buf.extend_from_slice(value.as_bytes());
    }
    OwnedDatum::Timestamp(value) => {
      w.u8(datum_tag::TIMESTAMP);
      w.i64(value.as_microsecond());
    }
    OwnedDatum::Date(value) => {
      w.u8(datum_tag::DATE);
      w.i32(*value);
    }
    OwnedDatum::Time(value) => {
      w.u8(datum_tag::TIME);
      w.i64(*value);
    }
    OwnedDatum::TimeTz(value, offset) => {
      w.u8(datum_tag::TIME_TZ);
      w.i64(*value);
      w.i32(*offset);
    }
    OwnedDatum::Interval(value) => {
      w.u8(datum_tag::INTERVAL);
      w.i32(value.month);
      w.i32(value.day);
      w.i64(value.micro);
    }
    OwnedDatum::Vector(value) => {
      w.u8(datum_tag::VECTOR);
      w.u32(u32::try_from(value.len()).map_err(|_| Error::CorruptValue)?);
      for element in value {
        w.f32(*element);
      }
    }
    OwnedDatum::Oid(value) => {
      w.u8(datum_tag::OID);
      w.u32(*value);
    }
    OwnedDatum::Jsonb(value) => {
      w.u8(datum_tag::JSONB);
      w.raw(value.as_slice())?;
    }
    OwnedDatum::Inet(value) => {
      w.u8(datum_tag::INET);
      w.display(value)?;
    }
    OwnedDatum::Numeric(value) => {
      w.u8(datum_tag::NUMERIC);
      w.display(value)?;
    }
    OwnedDatum::Array(value) => {
      w.u8(datum_tag::ARRAY);
      w.raw(value.as_bytes())?;
    }
  }
  Ok(())
}

pub(crate) fn decode_datum(r: &mut wire::Reader<'_>) -> Result<OwnedDatum> {
  Ok(match r.u8()? {
    datum_tag::NULL => OwnedDatum::Null,
    datum_tag::BOOL => OwnedDatum::Bool(read_bool(r)?),
    datum_tag::INT1 => OwnedDatum::Int1(r.u8()? as i8),
    datum_tag::UINT1 => OwnedDatum::Uint1(r.u8()?),
    datum_tag::INT2 => OwnedDatum::Int2(i16::try_from(r.i32()?).map_err(|_| Error::CorruptValue)?),
    datum_tag::UINT2 => {
      OwnedDatum::Uint2(u16::try_from(r.u32()?).map_err(|_| Error::CorruptValue)?)
    }
    datum_tag::INT4 => OwnedDatum::Int4(r.i32()?),
    datum_tag::UINT4 => OwnedDatum::Uint4(r.u32()?),
    datum_tag::INT8 => OwnedDatum::Int8(r.i64()?),
    datum_tag::UINT8 => OwnedDatum::Uint8(r.u64()?),
    datum_tag::INT128 => OwnedDatum::Int128(r.i128()?),
    datum_tag::UINT128 => OwnedDatum::Uint128(r.u128()?),
    datum_tag::FLOAT4 => OwnedDatum::Float4(r.f32()?),
    datum_tag::FLOAT8 => OwnedDatum::Float8(f64::from_bits(r.u64()?)),
    datum_tag::TEXT => OwnedDatum::Text(r.text()?),
    datum_tag::BYTEA => OwnedDatum::Bytea(LocalHipByt::from(r.raw()?)),
    datum_tag::UUID => {
      let raw = r.take(16)?;
      let mut buf = [0_u8; 16];
      buf.copy_from_slice(raw);
      OwnedDatum::Uuid(Uuid::from_bytes(buf))
    }
    datum_tag::TIMESTAMP => {
      let micro = r.i64()?;
      OwnedDatum::Timestamp(Timestamp::from_microsecond(micro).map_err(|_| Error::CorruptValue)?)
    }
    datum_tag::DATE => OwnedDatum::Date(r.i32()?),
    datum_tag::TIME => OwnedDatum::Time(r.i64()?),
    datum_tag::TIME_TZ => OwnedDatum::TimeTz(r.i64()?, r.i32()?),
    datum_tag::INTERVAL => OwnedDatum::Interval(SqlInterval {
      month: r.i32()?,
      day: r.i32()?,
      micro: r.i64()?,
    }),
    datum_tag::VECTOR => {
      let dim = r.u32()? as usize;
      if dim > r.remaining() / 4 {
        return Err(Error::CorruptValue);
      }
      let mut value = Vec::with_capacity(dim);
      for _ in 0..dim {
        value.push(r.f32()?);
      }
      OwnedDatum::Vector(value)
    }
    datum_tag::OID => OwnedDatum::Oid(r.u32()?),
    datum_tag::JSONB => {
      let raw = r.raw()?;
      let doc = JsonbDoc::from_raw_bytes(LocalHipByt::from(raw))
        .or_else(|| JsonbDoc::from_json_bytes(raw).ok())
        .ok_or(Error::CorruptValue)?;
      OwnedDatum::Jsonb(doc.into_bytes())
    }
    datum_tag::INET => OwnedDatum::Inet(
      r.str_ref()?
        .parse::<IpNet>()
        .map_err(|_| Error::CorruptValue)?,
    ),
    datum_tag::NUMERIC => OwnedDatum::Numeric(
      r.str_ref()?
        .parse::<SqlDecimal>()
        .map_err(|_| Error::CorruptValue)?,
    ),
    datum_tag::ARRAY => OwnedDatum::Array(
      SqlArray::from_raw_bytes(LocalHipByt::from(r.raw()?)).ok_or(Error::CorruptValue)?,
    ),
    _ => return Err(Error::CorruptValue),
  })
}
