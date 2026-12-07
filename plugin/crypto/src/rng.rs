//! CSPRNG helpers shared by `pgcrypto` generation and encryption.

use anydb_base::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_plugin_spi::{Result, plugin_err};

pub(crate) fn fill_random<const N: usize>() -> Result<[u8; N]> {
  let mut buf = [0_u8; N];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

pub(crate) fn random_vec(len: usize) -> Result<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}
