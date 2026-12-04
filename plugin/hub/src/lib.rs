//! Unified Cargo feature hub re-exporting enabled built-in `plugin/*` extensions and `PgPlugin` SPI.

#[cfg(feature = "pg_abi")]
pub use anydb_pg_abi as pg_abi;
#[cfg(feature = "pgcrypto")]
pub use anydb_plugin_crypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use anydb_plugin_crypto::UuidOsspPlugin;
#[cfg(feature = "hstore")]
pub use anydb_plugin_hstore::HstorePlugin;
pub use anydb_plugin_spi::{
  self as spi, AvailableExtension, InstalledExtension, PgPlugin, PluginCallCtx, PluginFuncDef,
  PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginRegistry, PluginSet,
  PluginSqlHost, PluginSqlResult, PluginSqlRow, PluginTypeDef, PluginVolatility,
};
#[cfg(feature = "citext")]
pub use anydb_plugin_text::CitextPlugin;
#[cfg(feature = "fuzzystrmatch")]
pub use anydb_plugin_text::FuzzyStrMatchPlugin;
#[cfg(feature = "unaccent")]
pub use anydb_plugin_text::UnaccentPlugin;
#[cfg(feature = "pg_trgm")]
pub use anydb_plugin_trgm::PgTrgmPlugin;
#[cfg(feature = "pgvector")]
pub use anydb_plugin_vector::PgVectorPlugin;

/// Builds a [`PluginSet`] containing every compiled-in built-in extension selected by Cargo features.
///
/// Built-in extensions are registered as available so SQL `CREATE EXTENSION <name>` binds directly
/// to the pure-Rust provider with zero `.so` setup, while preserving `pg_abi` native discovery when
/// the `pg_abi` feature is enabled.
#[must_use]
pub fn builtin_plugin_set() -> PluginSet {
  #[cfg(feature = "pg_trgm")]
  let set = PluginSet::new().with_plugin(PgTrgmPlugin);
  #[cfg(not(feature = "pg_trgm"))]
  let set = PluginSet::new();

  #[cfg(feature = "pgcrypto")]
  let set = set.with_plugin(PgCryptoPlugin);
  #[cfg(feature = "uuid_ossp")]
  let set = set.with_plugin(UuidOsspPlugin);
  #[cfg(feature = "citext")]
  let set = set.with_plugin(CitextPlugin);
  #[cfg(feature = "unaccent")]
  let set = set.with_plugin(UnaccentPlugin);
  #[cfg(feature = "fuzzystrmatch")]
  let set = set.with_plugin(FuzzyStrMatchPlugin);
  #[cfg(feature = "pgvector")]
  let set = set.with_plugin(PgVectorPlugin);
  #[cfg(feature = "hstore")]
  let set = set.with_plugin(HstorePlugin);

  set.with_native_abi(cfg!(feature = "pg_abi"))
}

/// Registers every enabled built-in extension directly into an existing [`PluginRegistry`].
pub fn register_enabled_builtins(registry: &mut PluginRegistry) {
  let _ = builtin_plugin_set().populate(registry);
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn hub_populates_enabled_builtins() {
    let mut reg = PluginRegistry::new();
    register_enabled_builtins(&mut reg);

    #[cfg(feature = "pg_trgm")]
    assert!(reg.has_builtin("pg_trgm"));
    #[cfg(feature = "pgcrypto")]
    assert!(reg.has_builtin("pgcrypto"));
    #[cfg(feature = "uuid_ossp")]
    assert!(reg.has_builtin("uuid-ossp"));
    #[cfg(feature = "citext")]
    assert!(reg.has_builtin("citext"));
    #[cfg(feature = "unaccent")]
    assert!(reg.has_builtin("unaccent"));
    #[cfg(feature = "fuzzystrmatch")]
    assert!(reg.has_builtin("fuzzystrmatch"));
    #[cfg(feature = "pgvector")]
    assert!(reg.has_builtin("vector"));
    #[cfg(feature = "hstore")]
    assert!(reg.has_builtin("hstore"));
  }
}
