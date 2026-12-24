//! CSPRNG helpers shared by `pgcrypto` generation and encryption.

use anydb_plugin_core::{plugin_err, sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_spi_plugin::PluginResult;

pub(crate) fn fill_random<const N: usize>() -> PluginResult<[u8; N]> {
  let mut buf = [0_u8; N];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

pub(crate) fn random_vec(len: usize) -> PluginResult<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}
