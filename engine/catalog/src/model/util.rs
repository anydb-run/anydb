//! Small value helpers shared by model codecs.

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
