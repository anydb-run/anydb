//! Embedded anydb engine: in-process SQL over storage SPI.
//!
//! The crate is the thin assembly point shared by the daemon and an embedded
//! caller. The protocol-neutral core lives in `anydb_runtime`, the PostgreSQL
//! engine in `anydb_pg_engine` and the remaining engines in their own server
//! crates, so enabling one engine never links another protocol stack.
//!
//! ```text
//! engine/runtime ─► anydb_runtime ─► db/pg/engine ─► db/pg/server
//!                                            │
//!                                          anydb  -- module registration
//!                                            │
//!                                         app/srv
//! ```

pub mod module;
pub mod proto_spi;

pub use anydb_pg_engine::PgModule;
pub use module::{EngineModuleDesc, module_addr, module_desc, module_li};
pub use proto_spi::{PgProtocolServer, open_protocol_server, server_module_set};
