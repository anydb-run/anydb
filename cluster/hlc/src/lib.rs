//! Per-core monotonic hybrid logical clock with drift bounding.

mod clock;
mod error;

pub use anydb_kv_spi::HlcTs;
pub use clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, MockWallClock, SysWallClock, WallClock};
pub use error::{HlcErr, HlcResult};
