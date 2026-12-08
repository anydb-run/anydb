//! Built-in pure-Rust PostgreSQL extensions for anydb.
//!
//! Each extension is compiled only when its Cargo feature is enabled:
//! `pg_trgm`, `pgcrypto`, `uuid_ossp`, `citext`, `unaccent`,
//! `fuzzystrmatch`, `pgvector` and `hstore`. [`builtin_plugin_set`] assembles
//! the enabled providers into one [`anydb_plugin_spi::PluginSet`], while SQL
//! `CREATE EXTENSION` binds directly to the pure-Rust provider with no `.so`
//! setup. `pgfdb_pgext` is registered unconditionally because it carries the
//! base0 operator-class and extension compatibility surface. Enabling `pg_abi`
//! only advertises native discovery; the C-ABI host itself lives in
//! `anydb_pg_abi`.

#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
mod crypto;
#[cfg(feature = "hstore")]
mod hstore;
mod pgfdb_pgext;
#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
mod text;
#[cfg(feature = "pg_trgm")]
mod trgm;
#[cfg(feature = "pgvector")]
mod vector;

use anydb_plugin_spi::PluginSet;
#[cfg(feature = "pgcrypto")]
pub use crypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use crypto::UuidOsspPlugin;
#[cfg(feature = "hstore")]
pub use hstore::HstorePlugin;
pub use pgfdb_pgext::PgFdbPgExtPlugin;
#[cfg(feature = "citext")]
pub use text::CitextPlugin;
#[cfg(feature = "fuzzystrmatch")]
pub use text::FuzzyStrMatchPlugin;
#[cfg(feature = "unaccent")]
pub use text::UnaccentPlugin;
#[cfg(feature = "pg_trgm")]
pub use trgm::PgTrgmPlugin;
#[cfg(feature = "pgvector")]
pub use vector::PgVectorPlugin;

/// Builds a [`PluginSet`] containing every compiled-in built-in extension
/// selected by Cargo features.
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

  set
    .with_plugin(PgFdbPgExtPlugin)
    .with_native_abi(cfg!(feature = "pg_abi"))
}
