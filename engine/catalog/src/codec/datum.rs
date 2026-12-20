//! Catalog adapter delegating `OwnedDatum` binary encoding to `anydb_base`.

use super::*;

pub(crate) fn encode_datum(w: &mut wire::Writer, value: &OwnedDatum) -> Result<()> {
  anydb_base::encode_datum(value.as_datum(), &mut w.buf).map_err(|_| Error::CorruptValue)
}

pub(crate) fn decode_datum(r: &mut wire::Reader<'_>) -> Result<OwnedDatum> {
  let remain = r.remaining();
  let tail = r.take(remain)?;
  let (value, used) = anydb_base::decode_datum(tail, 0).map_err(|_| Error::CorruptValue)?;
  let rest = tail.get(used..).ok_or(Error::CorruptValue)?;
  *r = wire::Reader::new(rest);
  Ok(value)
}
