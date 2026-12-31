//! Deterministic restart-point prefix-delta ordered block codec.
//!
//! Stores strictly increasing byte keys and arbitrary byte values in a compact
//! `#![no_std]` block format. Restart-point byte offsets are indexed with
//! `eliasfano`, and shared prefix lengths are computed with `fearless_simd`.

#![no_std]

extern crate alloc;

mod builder;
mod cursor;
mod error;
mod scan;
mod simd;
mod view;

pub use builder::BlockBuilder;
pub use cursor::Cursor;
pub use error::Error;
pub use scan::{ScanEntry, ScanState};
pub use simd::{common_prefix_len, common_prefix_len_scalar};
pub use view::{Block, BlockRef};

/// Default number of entries per restart group.
pub const DEFAULT_RESTART_INTERVAL: u16 = 16;

pub(crate) const MAGIC: [u8; 4] = *b"PBLK";
pub(crate) const VERSION: u16 = 1;
pub(crate) const FOOTER_LEN: usize = 24;
pub(crate) const FLAG_U16_RESTARTS: u32 = 1 << 1;
