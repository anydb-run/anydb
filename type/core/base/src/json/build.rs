//! Direct SQL-datum to indexed binary JSONB builders.

use core::fmt;

use anydb_hash::Hash32;
use jsonb_doc::JsonbDoc as CoreDoc;

use super::{JsonbDoc, encode::write_datum_payload};
use crate::{
  datum::{Datum, MICRO_PER_DAY, write_date, write_mac, write_time, write_time_tz},
  error::Error,
};

pub fn jsonb_build_array(value_li: &[Datum<'_>]) -> Result<JsonbDoc, Error> {
  let doc = jsonb_doc::build_array_with(value_li.len(), |idx, out, depth| {
    let datum = value_li.get(idx).copied().unwrap_or(Datum::Null);
    write_datum_payload(datum, out, depth)
  })?;
  Ok(JsonbDoc(doc))
}
pub fn jsonb_build_object(pair_li: &[(&str, Datum<'_>)]) -> Result<JsonbDoc, Error> {
  let pairs = pair_li.iter().map(|(key, datum)| (*key, *datum));
  let doc = jsonb_doc::build_object_with(pairs, |datum, out, depth| {
    write_datum_payload(datum, out, depth)
  })?;
  Ok(JsonbDoc(doc))
}
pub fn jsonb_from_datum(datum: Datum<'_>) -> Result<JsonbDoc, Error> {
  if let Datum::Jsonb(view) = datum {
    return Ok(JsonbDoc::from_ref(&view));
  }
  // A vector or packed array payload is already a complete container block;
  // every other datum is a scalar with a single `JEntry`.
  if matches!(datum, Datum::Vector(_) | Datum::Array(_)) {
    let mut out = Vec::with_capacity(16);
    out.push(jsonb_doc::JSONB_BIN_MAGIC);
    write_datum_payload(datum, &mut out, 0)?;
    return Ok(JsonbDoc(CoreDoc::from_vec(out)?));
  }
  let doc = jsonb_doc::build_scalar_with(|out| write_datum_payload(datum, out, 0))?;
  Ok(JsonbDoc(doc))
}
pub fn write_datum_json(datum: Datum<'_>, out: &mut String) -> Result<(), Error> {
  out.push_str(&jsonb_from_datum(datum)?.to_json_string());
  Ok(())
}
pub(crate) fn write_scalar_text(datum: Datum<'_>, out: &mut impl fmt::Write) -> Result<(), Error> {
  match datum {
    Datum::Uuid(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Hash16(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Hash32(value) => {
      let _ = write!(out, "{}", Hash32::new(*value));
    }
    Datum::Timestamp(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Date(day) => {
      let _ = write_date(out, day);
    }
    Datum::Time(micro) => {
      let _ = write_time(out, normalize_time_micro(micro));
    }
    Datum::TimeTz(micro, offset) => {
      let _ = write_time_tz(out, normalize_time_micro(micro), offset);
    }
    Datum::Interval(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Inet(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::MacAddr(value) => {
      let _ = write_mac(out, &value);
    }
    Datum::MacAddr8(value) => {
      let _ = write_mac(out, &value);
    }
    Datum::Bit(value) => {
      for idx in 0..value.bit_len() {
        let digit = if value.bit_at(idx) == Some(true) {
          '1'
        } else {
          '0'
        };
        let _ = out.write_char(digit);
      }
    }
    _ => return Err(Error::DatumType),
  }
  Ok(())
}
fn normalize_time_micro(micro: i64) -> i64 {
  if (0..=MICRO_PER_DAY).contains(&micro) {
    micro
  } else {
    micro.rem_euclid(MICRO_PER_DAY)
  }
}
