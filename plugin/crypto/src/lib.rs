//! Built-in PostgreSQL `pgcrypto` and `uuid-ossp` extensions for `anydb`.
//!
//! The entry point only re-exports the two feature-gated providers; the shared
//! datum helpers, the stack-only SHA-1 hasher and each extension live in
//! focused submodules so a build that enables one extension never compiles the
//! other.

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
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
mod sha1;
#[cfg(feature = "uuid_ossp")]
mod uuid_ossp;

#[cfg(feature = "pgcrypto")]
pub use pgcrypto::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
pub use uuid_ossp::UuidOsspPlugin;
