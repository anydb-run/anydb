//! Small value helpers shared by model codecs.

use anydb_base::LeaseOwnerId;

use crate::{
  error::{Error, Result},
  wire,
};

/// Appends an optional `u64` as one presence byte plus the value.
#[inline]
pub(crate) fn push_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
  match value {
    Some(value) => {
      out.push(1);
      out.extend_from_slice(&value.to_be_bytes());
    }
    None => out.push(0),
  }
}

/// Reads an optional `u64` written by [`push_opt_u64`].
#[inline]
pub(crate) fn read_opt_u64(r: &mut wire::Reader<'_>) -> Result<Option<u64>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(r.u64()?)),
    _ => Err(Error::CorruptValue),
  }
}

/// Reads one big-endian `u32` at `offset`.
#[inline]
pub(crate) fn read_u32_at(raw: &[u8], offset: usize) -> Result<u32> {
  let end = offset.checked_add(4).ok_or(Error::CorruptValue)?;
  let bytes: [u8; 4] = raw
    .get(offset..end)
    .ok_or(Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)?;
  Ok(u32::from_be_bytes(bytes))
}

/// Reads one 128-bit lease owner at the start of `raw`.
#[inline]
pub(crate) fn read_owner(raw: &[u8]) -> Result<LeaseOwnerId> {
  let bytes: [u8; 16] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(LeaseOwnerId::new(bytes))
}

/// Reads one big-endian `u64` at `offset`.
#[inline]
pub(crate) fn read_u64_at(raw: &[u8], offset: usize) -> Result<u64> {
  let end = offset.checked_add(8).ok_or(Error::CorruptValue)?;
  let bytes: [u8; 8] = raw
    .get(offset..end)
    .ok_or(Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}
