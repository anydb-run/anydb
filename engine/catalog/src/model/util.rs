//! Small value helpers shared by model codecs.

use crate::{
  error::{Error, Result},
  wire,
};

/// Reads an optional `u64` written by [`crate::wire::Writer::opt_u64`].
#[inline]
pub(crate) fn read_opt_u64(r: &mut wire::Reader<'_>) -> Result<Option<u64>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(r.u64()?)),
    _ => Err(Error::CorruptValue),
  }
}
