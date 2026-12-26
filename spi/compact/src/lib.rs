//! Remote compaction scheduler, fencing, and watermark SPI contracts.
//!
//! All async traits use `!Send` static dispatch without `Arc`, `Mutex`,
//! `RwLock`, or `dyn`, and enforce mandatory epoch, manifest version, ULID
//! timestamp, and GC watermark monotonicity checks.

#![forbid(unsafe_code)]

mod error;
mod scheduler;
mod types;

pub use error::{CompactErr, CompactResult};
pub use scheduler::CompactScheduler;
pub use types::{
  CompactProgress, CompactState, CompactionJob, CompactionJobState, CompactionManifestFence,
  GcWatermark, ManifestPublishFenceReq, PublishedManifestProof, SstId, is_publish_version_claimed,
  validate_manifest_publish_fence,
};
