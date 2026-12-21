//! Per-core append-only fixed-size region block cache built on `hio::fs`.

mod format;
mod region;

pub use region::{DiskCacheErr, DiskCacheResult, RegionCache, RegionCfg};
