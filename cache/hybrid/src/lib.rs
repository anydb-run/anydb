//! Per-core fine-grained SST block hybrid cache backed by `hio_cache`.

#![forbid(unsafe_code)]

mod admit;
mod hybrid;
mod key;
mod spi;

pub use admit::{DEFAULT_MIN_ADMIT_FREQ, TinyLfuAdmission};
pub use hybrid::{HybridCache, ObjRangeLoader, open_region_cache};
pub use key::BlockKey;
pub use spi::{AlwaysSpiAdmit, HybridBlockCache};
