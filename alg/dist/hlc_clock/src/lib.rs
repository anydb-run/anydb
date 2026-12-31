//! Per-core monotonic hybrid logical clock with drift bounding.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod clock;
mod error;
mod ts;

pub use clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, SysWallClock, WallClock};
pub use error::{HlcErr, HlcResult};
pub use ts::HlcTs;
