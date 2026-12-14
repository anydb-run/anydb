//! Built-in PostgreSQL `pgcrypto` and `uuid-ossp` extensions for `anydb`.
//!
//! The entry point only re-exports the two feature-gated providers; the shared
//! datum helpers and each extension live in focused submodules so a build that
//! enables one extension never compiles the other. Both extension paths reuse
//! the workspace SHA-1 primitives instead of carrying a private copy.

#[cfg(feature = "pgcrypto")]
mod datum;
#[cfg(feature = "pgcrypto")]
mod hash;
#[cfg(feature = "pgcrypto")]
mod pgcrypto;
#[cfg(feature = "pgcrypto")]
mod pgp;
#[cfg(feature = "pgcrypto")]
mod rng;
#[cfg(feature = "uuid_ossp")]
mod uuid_ossp;

#[cfg(feature = "pgcrypto")]
pub use pgcrypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use uuid_ossp::{
  UuidOsspPlugin, clear_uuid_v1_db, clear_uuid_v1_scope, set_uuid_v1_max_scope_cnt,
  uuid_v1_scope_cnt,
};
