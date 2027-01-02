//! Asynchronous file-system layer for hio.
//!
//! One open handle, one positional transfer pair and one set of free operations
//! cover what a storage engine asks of a disk: read and write at an offset,
//! three durability levels, space reservation, cache hints, directory creation,
//! rename and listing. The layer names no operating system anywhere, so the same
//! call drives a mock, a kqueue backend and an io_uring backend.
//!
//! - [`OpenOpt`] binds the options of one open to its driver and returns a
//!   [`File`] directly; [`File`] implements the positional rental traits, so a
//!   generic helper accepts it without naming the driver.
//! - [`DirectBufWriter`] turns arbitrary small slices into whole sectors for a
//!   file opened with unbuffered transfers, while [`FileBufReader`] and
//!   [`FileBufWriter`] borrow one pooled block at a time instead of owning a
//!   private buffer.
//! - [`FixedBufPool`] manages a single-core set of driver-registered aligned
//!   buffers with an explicit capacity cap, and [`SpillFile`] keeps one
//!   persistent `O_DIRECT` file handle for aligned sequential appends and
//!   random positional reads into borrowed [`FixedBuf`] slots.
//! - [`send_file`] and [`send_file_exact`] join a file and a socket only when
//!   both belong to the same driver, and [`send_file_fallback`] copies through
//!   a buffer pool for a backend without a kernel send-file call.
//!
//! Every path parameter keeps its own lifetime, so a path built in a short-lived
//! local can be handed to any operation without extending a driver borrow.
//!
//! On a bare-metal target the crate compiles under `#![no_std]` with `alloc`:
//! every path argument goes through [`PathArg`], which accepts the portable
//! path views there and any `AsRef<Path>` in the hosted build, which also adds
//! the `ext` helpers.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(feature = "std")]
mod active;
mod atomic;
#[cfg(feature = "std")]
mod block;
mod buf_io;
mod error;
#[cfg(all(feature = "ext", feature = "std"))]
pub mod ext;
mod file;
mod fixed_buf;
#[cfg(feature = "std")]
mod nocow;
mod op;
mod opt;
mod reload;
mod sched;
mod send_file;
mod spill;
mod tear;

#[cfg(feature = "std")]
pub use active::{
  ActiveDriver, ActiveFile, ActiveFuture, ActiveOpenOpt, bind_active_driver, swap_active_driver,
  try_active_concrete_driver, try_active_driver,
};
#[cfg(all(feature = "std", unix))]
pub use block::{block_size_byte_fd, discard_range_fd, logical_sector_byte_fd};
pub use buf_io::{DirectBufWriter, FileBufReader, FileBufWriter, FlushMode};
pub use error::{FsError, Result};
pub use file::File;
pub use fixed_buf::{FixedBuf, FixedBufPool, MAX_FIXED_BUF_SLOT};
pub use hio_trait::FsDriver;
#[cfg(feature = "std")]
pub use nocow::{nocow_non_ignorable_err_count, try_set_nocow_fd};
pub use op::{
  AtomicWrite, PathArg, SyncMode, SyncMode as AtomicSyncMode, create_dir, create_dir_all,
  list_file_li, metadata, read, read_dir, read_to_end_yielding, remove_dir, remove_file,
  remove_file_if_exists, rename, sync_dir, volume_info, write, write_atomic, write_atomic_owned,
  write_atomic_stream_with, write_atomic_with, write_owned,
};
pub use opt::OpenOpt;
pub use reload::{ContentDigest, FileFingerprint, FileReloader, ReloadErr, ReloadOutcome};
pub use sched::{
  DEFAULT_MAX_INFLIGHT_COST, IoClass, IoClassCfg, IoOpKind, IoPermit, IoPermitFut, IoSched,
  MAX_IO_CLASS,
};
pub use send_file::{send_file, send_file_exact, send_file_fallback};
pub use spill::{SpillFile, SpillRange};
pub use tear::{WAL_TEAR_SECTOR_BYTE, is_eof_header_sector_tear, is_eof_sector_tear};
