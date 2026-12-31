//! Managed receive-buffer pool aliases.

use hio_buf::{ManagedBuf, ManagedBufPool};

/// Handle to one managed buffer pool owned by a loop.
pub type WinBufPool = ManagedBufPool;

/// Buffer borrowed from a [`WinBufPool`] and returned on drop.
pub type WinManagedBuf = ManagedBuf;
