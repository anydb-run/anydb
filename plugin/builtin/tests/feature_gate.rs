//! Verifies every Cargo plugin feature selects exactly its built-in provider.

use anydb_plugin::builtin_plugin_set;
use anydb_plugin_core::PluginRegistry;

/// Canonical names checked against the compiled feature set.
const ALL_PLUGIN_LI: [&str; 9] = [
  "pg_trgm",
  "pgcrypto",
  "uuid-ossp",
  "citext",
  "unaccent",
  "fuzzystrmatch",
  "vector",
  "hstore",
  "anydb_pgext",
];

/// Built-in names enabled by the current Cargo feature set.
const ENABLED_PLUGIN_LI: &[&str] = &[
  #[cfg(feature = "pg_trgm")]
  "pg_trgm",
  #[cfg(feature = "pgcrypto")]
  "pgcrypto",
  #[cfg(feature = "uuid_ossp")]
  "uuid-ossp",
  #[cfg(feature = "citext")]
  "citext",
  #[cfg(feature = "unaccent")]
  "unaccent",
  #[cfg(feature = "fuzzystrmatch")]
  "fuzzystrmatch",
  #[cfg(feature = "pgvector")]
  "vector",
  #[cfg(feature = "hstore")]
  "hstore",
  #[cfg(feature = "pgext")]
  "anydb_pgext",
];

#[test]
fn feature_gate_selects_exact_builtin_plugin_set() {
  let mut reg = PluginRegistry::new();
  builtin_plugin_set()
    .populate(&mut reg)
    .expect("built-in plugins populate");

  for name in ALL_PLUGIN_LI {
    assert_eq!(
      reg.has_builtin(name),
      ENABLED_PLUGIN_LI.contains(&name),
      "built-in feature mismatch for {name}"
    );
  }
  assert_eq!(reg.available_li().len(), ENABLED_PLUGIN_LI.len());
}

#[test]
fn native_abi_follows_pg_abi_feature() {
  assert_eq!(
    builtin_plugin_set().native_abi_enabled(),
    cfg!(feature = "pg_abi")
  );
}
