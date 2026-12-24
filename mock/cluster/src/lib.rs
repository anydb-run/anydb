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
mod topo;
pub mod topo_conformance;
mod topo_conformance_parity;

pub use consensus::{MemConsensusCluster, MemConsensusDriver};
pub use lease::{MemLeaseAuthority, MemLeaseClient};
pub use topo::MemTopoRouter;
