//! Per-core daemon assembly: engine listeners, admin endpoint and drain.
//!
//! The PostgreSQL feature keeps its dedicated implementation in the `pg`
//! submodule. Every other feature set binds the enabled static engine module
//! descriptors through `anydb_net::NetListener` in one shared `hio` event loop.

#[cfg(feature = "pg")]
mod pg;
#[cfg(feature = "pg")]
pub use pg::{
  TikvOpener, run, run_topology, run_topology_until, run_topology_until_with_plugins,
  run_topology_with_plugins, run_with_plugins, serve, serve_with_plugins,
};

#[cfg(not(feature = "pg"))]
mod generic;
#[cfg(not(feature = "pg"))]
pub use generic::{
  run, run_topology, run_topology_until, run_topology_until_with_plugins,
  run_topology_with_plugins, run_with_plugins, serve, serve_with_plugins,
};
