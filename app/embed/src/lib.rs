//! Static-dispatch PostgreSQL protocol bridge with an optional single-node
//! storage assembly.
//!
//! By default the crate exposes `PgModule` registration metadata and the
//! static-dispatch [`proto_spi::PgProtocolServer`] assembled by
//! [`proto_spi::open_protocol_server`] from a caller-owned
//! `Rc<EngineCtx<B, P>>` where `P: TenantPlaneSpi`. The caller builds that
//! context with `EngineCtx::from_backend_with_plane` over any
//! `B: KvStore + Clone + 'static` backend and an injected tenant plane.
//!
//! Enabling the `local` feature additionally exposes [`local::open_local`],
//! which assembles one real `DiskObjStore + HybridCache + ShardMgr` stack under
//! a data directory and returns a leased [`local::LocalNode`] with an
//! `LsmKvStore` backend and an `EngineCtx` constructor.

pub mod module;
#[cfg(feature = "pg")]
pub mod proto_spi;

#[cfg(feature = "local")]
pub mod local;

#[cfg(feature = "pg")]
pub use anydb_pg_engine::PgModule;
pub use module::{EngineModuleDesc, module_addr, module_desc, module_li};
#[cfg(feature = "pg")]
pub use proto_spi::{PgProtocolServer, open_protocol_server, server_module_set};
