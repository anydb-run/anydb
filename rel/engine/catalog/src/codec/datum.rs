//! Catalog adapter delegating `OwnedDatum` binary encoding to `anydb_base`.

use super::*;

pub(crate) fn datum_to_bytes(value: &OwnedDatum) -> Result<Vec<u8>> {
  let mut buf = Vec::new();
  anydb_base::encode_datum(value.as_datum(), &mut buf).map_err(|_| Error::CorruptValue)?;
  Ok(buf)
}

pub(crate) fn datum_from_bytes(raw: &[u8]) -> Result<OwnedDatum> {
  let (value, used) = anydb_base::decode_datum(raw, 0).map_err(|_| Error::CorruptValue)?;
  if used != raw.len() {
    return Err(Error::CorruptValue);
  }
  Ok(value)
}
