//! Cluster membership view and hot/failover override delta state.

mod error;
mod types;
mod view;

pub use error::{TopoErr, TopoResult};
pub use types::{MemberInfo, MemberState, OverrideReason, OwnerOverride, TopoDelta, TopoOp};
pub use view::{DEFAULT_MAX_DELTA_LOG, TopoView};
