//! Session and replication opener of one PostgreSQL worker core.
//!
//! The opener binds an accepted login to the embedded PostgreSQL engine, so it
//! lives with that engine. The daemon re-exports it instead of duplicating the
//! wiring, and only keeps the mock password seeder on the `mock` path.

pub use anydb::TikvOpener;
#[cfg(feature = "mock")]
pub(super) use anydb::seed_mock_password;
