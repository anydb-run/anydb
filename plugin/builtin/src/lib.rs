//! Built-in pure-Rust PostgreSQL extensions for anydb.
//!
//! Each extension is compiled only when its Cargo feature is enabled:
//! `pg_trgm`, `pgcrypto`, `uuid_ossp`, `citext`, `unaccent`,
//! `fuzzystrmatch`, `pgvector`, `hstore` and `pgext`. [`builtin_plugin_set`]
//! assembles the enabled providers into one [`anydb_plugin_core::PluginSet`], while SQL
//! `CREATE EXTENSION` binds directly to the pure-Rust provider with no `.so`
//! setup. Enabling `pg_abi` only advertises native discovery; the C-ABI host
//! itself lives in `anydb_pg_abi`.

#[cfg(any(
  feature = "pg_trgm",
  feature = "pgcrypto",
  feature = "uuid_ossp",
  feature = "citext",
  feature = "unaccent",
  feature = "fuzzystrmatch",
  feature = "pgvector",
  feature = "hstore"
))]
mod dispatch;
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
mod crypto;
#[cfg(feature = "hstore")]
mod hstore;
#[cfg(feature = "pgext")]
mod pgext;
#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
mod text;
#[cfg(feature = "pg_trgm")]
mod trgm;
#[cfg(feature = "pgvector")]
mod vector;

use anydb_plugin_core::PluginSet;
#[cfg(feature = "pgcrypto")]
pub use crypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use crypto::{
  UuidOsspPlugin, clear_uuid_v1_db, clear_uuid_v1_scope, set_uuid_v1_max_scope_cnt,
  uuid_v1_scope_cnt,
};
#[cfg(feature = "hstore")]
pub use hstore::HstorePlugin;
#[cfg(feature = "pgext")]
pub use pgext::PgextPlugin;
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
  #[cfg(feature = "pgext")]
  let set = set.with_plugin_factory(PgextPlugin::new);

  set.with_native_abi(cfg!(feature = "pg_abi"))
}
