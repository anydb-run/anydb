//! Sans-IO immutable small-file pack volume format using `ptr_mph` and `eliasfano`.
//!
//! Aggregates small and medium blobs into aligned append-only volumes with a
//! compact footer index and strict dual CRC32C verification so object storage
//! avoids per-file POSIX inode exhaustion while supporting single-IO range reads.

#![no_std]

extern crate alloc;

mod builder;
mod compact;
mod error;
mod format;
mod stream;
mod view;

pub use builder::PackBuilder;
pub use compact::{CompactionPicker, CompactionPolicy, PackStat};
pub use error::Error;
pub use format::{
  MAGIC, MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, NEEDLE_HDR_LEN, NeedleSpan, PackTrailer, TRAILER_LEN,
  VERSION,
};
pub use stream::{
  NeedlePlacement, PackFooter, PackIndexBuilder, encode_needle_header, padded_needle_len,
};
pub use view::{PackIndexRef, PackIter, PackView, decode_needle_record};
