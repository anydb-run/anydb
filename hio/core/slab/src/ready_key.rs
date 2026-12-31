//! Generation-guarded readiness key shared by edge-triggered event backends.
//!
//! A `kevent64` loop or an `epoll` registration can report one user value per
//! event, so the readiness layer packs the slot index and its generation into
//! one `u64`. Only the key encoding and the segment size live here: each
//! backend owns the slot array and its platform commit policy, while the key
//! layout stays a single shared ABI.

pub use crate::key::{GenKey as ReadyKey, READY_GEN_MAX as GEN_MAX};

/// Number of readiness slots in one segment.
pub const READY_PER_SEG: usize = 64;
