//! Per-core fine-grained SST block hybrid cache backed by `hio_cache`.

#![forbid(unsafe_code)]

mod admit;
mod hybrid;
mod spi;

pub use admit::{DEFAULT_MIN_ADMIT_FREQ, HybridAdmit, TinyLfuAdmission, TinyLfuAdmit};
pub use hybrid::{HybridCache, open_region_cache};
pub use spi::HybridBlock;
