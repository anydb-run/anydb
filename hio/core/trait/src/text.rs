//! Static failure messages shared by every backend.
//!
//! [`IoError`](crate::IoError) carries only a kind and an optional OS code, so
//! these texts are source-level documentation at the construction site rather
//! than payload. Keeping one copy per message stops the same sentence from
//! drifting between the POSIX, Linux, Windows and mock backends.

/// A handle was reached through a driver that did not open it.
pub const TXT_FOREIGN_FILE: &str = "file belongs to another driver";

/// A file operation was attempted on an already closed handle.
pub const TXT_FILE_CLOSED: &str = "file already closed";

/// An open requested neither read nor write access.
pub const TXT_NO_ACCESS: &str = "open options grant no access";

/// An open requested creation or truncation without write or append access.
pub const TXT_WRITE_REQUIRED: &str =
  "creating or truncating a file requires write or append access";

/// An open requested append and truncate together.
pub const TXT_APPEND_TRUNCATE: &str = "an append handle cannot also truncate";

/// A datagram send asked for a zero segment size.
pub const TXT_SEG_ZERO: &str = "segment size must be non-zero";

/// A datagram receive offered no writable capacity.
pub(crate) const TXT_UDP_EMPTY_CAP: &str = "datagram receive buffer capacity must be non-zero";

/// A batched send named no destination for its packets.
pub const TXT_BATCH_ADDR: &str =
  "a batched send needs one destination per packet or one broadcast address";

/// A buffer pool was built with a zero capacity or zero buffer length.
pub const TXT_POOL_CFG: &str = "buffer pool capacity and length must be non-zero";

/// A socket was reached through a driver that did not open it.
pub const TXT_FOREIGN_SOCK: &str = "socket does not belong to this driver";

/// A buffer pool ran out of rented buffers.
pub const TXT_POOL_EMPTY: &str = "buffer pool is exhausted";

/// A socket option value does not fit the kernel's integer type.
pub const TXT_OPT_RANGE: &str = "socket option value out of range";

/// A socket address names a family the backend does not encode.
pub const TXT_FAMILY: &str = "unsupported socket address family";

/// A socket address reports a length below its variant.
pub const TXT_ADDR_LEN: &str = "socket address length is invalid";

/// A coalesced send exceeds the per-call segment capacity.
pub const TXT_BATCH_CAP: &str = "coalesced segment count exceeds the per-call batch cap";

/// A Unix-domain socket path has no bytes at all.
pub const TXT_PATH_EMPTY: &str = "unix socket path is empty";

/// A Unix-domain socket path does not fit the kernel address field.
pub const TXT_PATH_LONG: &str = "unix socket path is too long";

/// A Unix-domain socket path selects the abstract namespace on a backend that
/// has none.
pub const TXT_PATH_ABSTRACT: &str = "abstract unix socket path is not supported on this platform";

/// A Unix-domain socket path carries an interior NUL byte.
pub const TXT_PATH_NUL: &str = "unix socket path contains an interior NUL";

/// A descriptor-passing receive buffer offers no writable capacity.
pub const TXT_PASS_CAP_ZERO: &str = "receive buffer must have positive capacity";

/// A shared-memory region length is empty or wider than the kernel can size.
pub const TXT_SHM_LEN: &str = "shared memory region length is out of range";

/// A shared-memory backing object is shorter than the requested mapping.
pub const TXT_SHM_SHORT: &str = "shared memory backing is smaller than the requested map length";

/// An environment key is empty, carries `=` or an interior NUL byte.
pub const TXT_ENV_KEY: &str = "environment key is empty or contains '=' or an interior NUL byte";

/// A signal watch was opened without selecting any kind.
pub const TXT_SIGNAL_EMPTY_SET: &str = "signal set is empty";

/// A signal kind cannot be delivered on this platform.
pub const TXT_SIGNAL_UNSUPPORTED: &str = "signal kind is not supported on this platform";

/// A signal handle was reached through a driver that did not open it.
pub const TXT_FOREIGN_SIGNAL: &str = "signal belongs to another driver";

/// A watch handle was reached through a driver that did not open it.
pub const TXT_FOREIGN_WATCH: &str = "watch belongs to another driver";

/// A mount watch was reached through a driver that did not open it.
pub const TXT_FOREIGN_MOUNT: &str = "mount watch belongs to another driver";

/// An unbound socket was adopted by a driver that did not create it.
pub const TXT_FOREIGN_UNBOUND: &str = "unbound socket belongs to another driver";

/// A handle was reached through a driver or loop that did not open it.
pub const TXT_FOREIGN_HANDLE: &str = "handle belongs to another driver";
