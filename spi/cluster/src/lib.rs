#![forbid(unsafe_code)]
//! Per-core consensus, durable log, lease, topology, and routing SPI contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects.

mod consensus;
mod error;
mod lease;
mod log;
mod topo;

pub use consensus::{ConsensusDriver, OutboundMsg, ProposalRes, TrafficClass};
pub use error::{DriverErr, DriverResult};
pub use lease::{LeaseInfo, LeaseSpi};
pub use log::{DurableLog, LogFrame, LogSnapshot};
pub use topo::{
  ClusterTopo, MemberInfo, MemberState, RouteDecision, RoutePriority, RouteSpi, TopoSpi,
};
