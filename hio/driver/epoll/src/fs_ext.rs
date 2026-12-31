#![cfg(all(target_os = "linux", feature = "fs"))]

//! Extended Linux filesystem operations implementing [`FsExtDriver`](hio_trait::FsExtDriver).
//!
//! Raw descriptor adoption, offloaded scatter-gather `preadv`/`pwritev`, POSIX
//! advisory byte-range locking, symlink/hardlink management and nanosecond
//! timestamp updates all forward to [`hio_fsblock::op`] through the shared
//! driver expansion.

use crate::{epoll::EpollDriver, fs::EpollFile};

hio_fsblock::fs_ext_driver_impl!(EpollDriver, EpollFile);
