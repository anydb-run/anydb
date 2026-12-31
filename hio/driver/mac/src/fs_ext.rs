#![cfg(all(target_os = "macos", feature = "fs"))]

//! Extended macOS filesystem operations implementing [`FsExtDriver`](hio_trait::FsExtDriver).
//!
//! Raw descriptor adoption, offloaded scatter-gather `preadv`/`pwritev`, POSIX
//! advisory byte-range locking, symlink/hardlink management and nanosecond
//! timestamp updates all forward to [`hio_fsblock::op`] through the shared
//! driver expansion.

use crate::{fs::MacFile, kqueue::MacDriver};

hio_fsblock::fs_ext_driver_impl!(MacDriver, MacFile);
