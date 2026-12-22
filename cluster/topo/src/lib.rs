//! Cluster membership view and hot/failover override delta state.

mod error;
mod snapshot;
mod types;
mod view;

pub use error::{TopoErr, TopoResult};
pub use snapshot::TopoSnapshot;
pub use types::{MemberInfo, MemberState, OverrideReason, OwnerOverride, TopoDelta, TopoOp};
pub use view::{ApplyOutcome, CatchUpOutcome, DEFAULT_MAX_DELTA_LOG, TopoView};
