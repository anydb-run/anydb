#![forbid(unsafe_code)]
//! Per-core consensus, lease, topology, and routing SPI contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects.

mod consensus;
mod error;
mod lease;
mod topo;

pub use consensus::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DropReason, ProposalTicket, Slot, ValueKey,
};
pub use error::{DriverErr, DriverResult};
pub use lease::{LeaseGrant, LeaseSpi};
pub use topo::{
  ClusterTopo, MemberCmd, MemberInfo, MemberState, NodeRoleMask, OverrideLease, OverrideTarget,
  RouteDecision, RouteOverrideSpi, RoutePriority, RouteSpi, TopoMutationSpi, TopoSpi,
};
