//! Shared blocking file engine for the hio readiness backends.
//!
//! A readiness loop cannot drive a regular file, so `FsPool` hands every call
//! that may park to one lazily started worker thread, and `BlockFile` keeps the
//! descriptor a handle owns alive across a cancelled operation. The `op`
//! module turns that pool into the generic `FsDriver` and `FsExtDriver`
//! operations each backend forwards to, so Linux `epoll` and macOS `kqueue`
//! stay free of a file-system copy.
//!
//! On non-Unix targets (such as Windows), [`OffloadPool`] provides the shared
//! bounded `SpscSeg` blocking offload worker with close-reservation quota.

pub mod offload;
mod worker_exit;

#[cfg(unix)]
mod file;
#[cfg(unix)]
pub mod op;
#[cfg(unix)]
mod pool;

#[cfg(unix)]
pub use file::BlockFile;
pub use offload::{OFFLOAD_INFLIGHT_MAX, OffloadPool, OffloadQuota};
#[cfg(unix)]
pub use op::{FsBlockHost, run_fd_blocking};
#[cfg(all(unix, feature = "test-support"))]
pub use pool::__cap_iov_lens;
#[cfg(unix)]
pub use pool::{FsFuture, FsOp, FsOutcome, FsPool, LoopFsPool, detached_worker_cnt};
