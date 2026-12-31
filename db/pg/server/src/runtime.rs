//! Host runtime orchestration surface shared with the engine topology.
//!
//! The server crate owns the hio facade dependency at the networking boundary,
//! so the engine topology consumes these platform aliases without naming the
//! facade crate directly.

pub use hio::{
  CoreCtx, RuntimeBuilder,
  net::NetBufPoolCfg,
  rt::{CoreIoCtxCfg, PlatTopo, PlatWake, run_each_resolved, run_each_unpinned_with},
  topo::{pin_verify, probe},
};
