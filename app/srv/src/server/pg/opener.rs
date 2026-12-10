//! Session and replication opener of one PostgreSQL worker core.
//!
//! The opener binds an accepted login to the embedded PostgreSQL engine, so it
//! lives with that engine. The daemon re-exports it instead of duplicating the
//! wiring.

pub use anydb::TikvOpener;
