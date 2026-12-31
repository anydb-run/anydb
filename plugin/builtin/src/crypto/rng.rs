//! CSPRNG helpers shared by `pgcrypto` generation and encryption.

use anydb_plugin_core::{SQLSTATE_INTERNAL_ERROR, plugin_err, random_fill as shared_random_fill};
use anydb_spi_plugin::PluginResult;

/// Fills `buf` from the operating system CSPRNG, mirroring `px_random_bytes`.
pub(crate) fn random_fill(buf: &mut [u8]) -> PluginResult<()> {
  shared_random_fill(buf).map_err(|_| {
    plugin_err(
      SQLSTATE_INTERNAL_ERROR,
      "could not generate a random number",
    )
  })
}

pub(crate) fn random_vec(len: usize) -> PluginResult<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  random_fill(&mut buf)?;
  Ok(buf)
}

pub(crate) fn random_array<const N: usize>() -> PluginResult<[u8; N]> {
  let mut buf = [0_u8; N];
  random_fill(&mut buf)?;
  Ok(buf)
}
