#![forbid(unsafe_code)]
//! Deterministic fault-injecting doubles for `anydb_spi_cluster`.
//!
//! Provides per-core `!Send` implementations of `ConsensusDriver`, `LeaseSpi`,
//! `TopoSpi`, `TopoMutationSpi`, `RouteSpi`, and `RouteOverrideSpi` with targeted
//! fault injection knobs: network partitions, lease preemption and isolation,
//! persistence failures, and fail-stop self-fencing.

pub mod conformance;
mod consensus;
mod lease;
mod mem_log;
mod topo;
pub mod topo_conformance;
mod topo_conformance_parity;

pub use anydb_cluster_consensus::{envelope_from_wire, envelope_to_wire};
pub use consensus::{MemConsensusCluster, MemConsensusDriver};
pub use lease::{MemLeaseAuthority, MemLeaseClient};
pub use mem_log::{
  CrashPoint, CrashableMemLog, MemSnapReader, MemSnapSpoolFile, MemSnapSpoolReader,
  MemSnapSpoolStore, MemSnapStore,
};
pub use topo::MemTopoRouter;
