#![forbid(unsafe_code)]
//! Deterministic fault-injecting doubles for `anydb_spi_cluster`.
//!
//! Provides per-core `!Send` implementations of `DurableLog`, `ConsensusDriver`,
//! `LeaseSpi`, `TopoSpi`, and `RouteSpi` with targeted fault injection knobs:
//! power-loss crash points, torn WAL tails, lease preemption, network
//! partitions, self-fencing fail-stop, and leader step-down.

pub mod conformance;
mod consensus;
mod lease;
mod log;
mod topo;

pub use consensus::MemConsensusDriver;
pub use lease::MemLeaseMgr;
pub use log::{CrashPoint, CrashableMemLog, frame_checksum};
pub use topo::MemTopoRouter;
