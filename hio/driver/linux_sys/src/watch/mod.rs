#![cfg(all(target_os = "linux", feature = "watch"))]

//! Shared Linux watch primitives for the `io_uring` and `epoll` backends.
//!
//! The directory watcher is one non-blocking `inotify` descriptor drained on
//! demand by the owning event loop, so no background watcher thread exists.
//! Process termination rides on `pidfd`, and raw descriptor readiness is
//! expressed as a poll mask the completion or readiness loop can submit. The
//! module parses nothing on its own beyond the inotify stream: every wait is
//! driven by the caller's loop through [`LinuxDirWatch::fd_rc`] or
//! [`open_pidfd`].

mod dir;
mod mux;
mod parse;
mod pidfd;

pub use dir::{LinuxDirWatch, drive_dir_watch};
pub use mux::{InotifyMux, inotify_mux};
pub use pidfd::{
  decode_poll_ready, open_pidfd, raw_poll_mask, reap_pidfd, try_reap_pid, wait_proc_exit,
  wait_raw_fd,
};
