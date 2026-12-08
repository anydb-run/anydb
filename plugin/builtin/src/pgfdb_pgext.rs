//! Built-in compatibility shim for the `pgfdb_pgext` unsigned integer extension.
//!
//! AnyDB natively provides fixed-width unsigned integer types (`u8`, `u16`,
//! `u32`, `u64`, `u128`), so installing `pgfdb_pgext` registers the extension
//! catalog metadata without requiring a dynamic `.so` library.

use anydb_plugin_spi::{PgPlugin, PluginManifest};

/// Built-in compatibility provider for `pgfdb_pgext`.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgFdbPgExtPlugin;

impl PgPlugin for PgFdbPgExtPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("pgfdb_pgext"),
      default_version: String::from("1.0"),
      comment: String::from("Fixed-width unsigned integer types (u8, u16, u32, u64, u128)"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: None,
    }
  }
}
