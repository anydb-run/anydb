//! Generic file operations layered on the shared blocking pool.
//!
//! Each readiness backend implements [`FsBlockHost`] for its driver and forwards
//! the `FsDriver` and `FsExtDriver` contract here, so the POSIX calls, the
//! pool handoff, the cancellation-safe buffer guards and the macOS/Linux cache
//! differences live in one place.

mod dir;
mod file;
mod host;
mod macros;

pub use dir::*;
pub use file::*;
pub use host::*;
