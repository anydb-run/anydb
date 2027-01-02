//! Per-core monotonic hybrid logical clock with drift bounding and 80-bit canonical timestamps.

#![no_std]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "std")]
extern crate std;

mod clock;
mod error;
mod ts;

#[cfg(feature = "std")]
pub use clock::SysWallClock;
pub use clock::{DEFAULT_LOGICAL_HIGH_WATER, DEFAULT_MAX_DRIFT_MS, HlcClock, HlcStamp, WallClock};
pub use error::{HlcErr, HlcResult};
pub use ts::{HLC_WIRE_LEN, HlcTs, MAX_PHYSICAL_MS, MVCC_TRAILER_LEN};
