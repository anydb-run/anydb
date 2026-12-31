//! Built-in PostgreSQL `pgcrypto` and `uuid-ossp` extensions.
//!
//! Each extension lives in its own submodule so a build that enables one
//! never compiles the other. `pgcrypto` is split by concern: raw block
//! ciphers, OpenPGP packets, ASCII armor, password salts and digests, all
//! sharing the workspace hash primitives and one random source.

#[cfg(feature = "pgcrypto")]
mod budget;
#[cfg(feature = "pgcrypto")]
mod cipher;
#[cfg(feature = "pgcrypto")]
mod error;
#[cfg(feature = "pgcrypto")]
mod hash;
#[cfg(feature = "pgcrypto")]
mod pgcrypto;
#[cfg(feature = "pgcrypto")]
mod pgp;
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
mod rng;
#[cfg(feature = "pgcrypto")]
mod salt;
#[cfg(feature = "uuid_ossp")]
mod uuid_ossp;

#[cfg(feature = "pgcrypto")]
pub use budget::{pgcrypto_budget_reject_counts, pgcrypto_derivation_counts};
#[cfg(feature = "pgcrypto")]
pub use pgcrypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use uuid_ossp::{UuidOsspPlugin, clear_uuid_v1_db, clear_uuid_v1_scope};
