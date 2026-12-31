//! Stable descriptor ABI shared with the board.
//!
//! The selectors and bit words fill [`crate::BareSubmitItem`]; a board-side
//! device driver matches on them and never depends on Rust enum layout.

// File operations.
/// Open a path with [`crate::op::OPEN_READ`] and friends set in `flag`.
pub const FILE_OPEN: u16 = 1;
/// Read into the descriptor buffer at `off`.
pub const FILE_READ: u16 = 2;
/// Write the descriptor buffer at `off`.
pub const FILE_WRITE: u16 = 3;
/// Flush a file at the durability level in `flag`.
pub const FILE_SYNC: u16 = 4;
/// Truncate or extend a file to `arg0` bytes.
pub const FILE_SET_LEN: u16 = 5;
/// Reserve `arg0` bytes from `off`.
pub const FILE_ALLOC: u16 = 6;
/// Apply the advice in `flag` to `arg0` bytes from `off`.
pub const FILE_ADVISE: u16 = 7;
/// Read file metadata into the output buffer.
pub const FILE_STAT: u16 = 8;
/// Close a file handle.
pub const FILE_CLOSE: u16 = 9;
/// Read metadata of a path into the output buffer.
pub const PATH_STAT: u16 = 10;
/// Create one directory.
pub const PATH_MKDIR: u16 = 11;
/// Create a directory together with its parents.
pub const PATH_MKDIR_ALL: u16 = 12;
/// Remove one file.
pub const PATH_UNLINK: u16 = 13;
/// Remove one empty directory.
pub const PATH_RMDIR: u16 = 14;
/// Rename `addr` onto `arg0`.
pub const PATH_RENAME: u16 = 15;
/// Flush one directory entry.
pub const PATH_SYNC_DIR: u16 = 16;

// Open option bits.
/// Read access.
pub const OPEN_READ: u16 = 1 << 0;
/// Write access.
pub const OPEN_WRITE: u16 = 1 << 1;
/// Create a missing file.
pub const OPEN_CREATE: u16 = 1 << 2;
/// Create exclusively.
pub const OPEN_CREATE_NEW: u16 = 1 << 3;
/// Truncate before use.
pub const OPEN_TRUNCATE: u16 = 1 << 4;
/// Append every write.
pub const OPEN_APPEND: u16 = 1 << 5;
/// Unbuffered transfers.
pub const OPEN_DIRECT: u16 = 1 << 6;
/// Bypass the page cache.
pub const OPEN_NO_CACHE: u16 = 1 << 7;

// Durability levels.
/// File content only.
pub const SYNC_DATA: u16 = 1;
/// Content and metadata.
pub const SYNC_BARRIER: u16 = 2;
/// Content, metadata and device cache.
pub const SYNC_FULL: u16 = 3;

// Access advice.
/// Drop cached pages.
pub const ADVISE_DONT_NEED: u16 = 1;
/// Sequential scan.
pub const ADVISE_SEQUENTIAL: u16 = 2;
/// Random access.
pub const ADVISE_RANDOM: u16 = 3;

// Network operations.
/// Open and configure a socket; `handle` is the new socket id.
pub const SOCK_OPEN: u16 = 32;
/// Close a socket.
pub const SOCK_CLOSE: u16 = 33;

// Socket configuration bits of [`SOCK_OPEN`].
/// IPv6 address family; clear for IPv4.
pub const SOCK_V6: u16 = 1 << 0;
/// Datagram transport; clear for a byte stream.
pub const SOCK_DGRAM: u16 = 1 << 1;
/// Allow rebinding an address in the timeout state.
pub const SOCK_REUSE_ADDR: u16 = 1 << 2;
/// Allow several sockets to share an address.
pub const SOCK_REUSE_PORT: u16 = 1 << 3;
/// Disable Nagle's algorithm.
pub const SOCK_NODELAY: u16 = 1 << 4;
/// Report oversized datagrams instead of fragmenting them.
pub const SOCK_DONT_FRAG: u16 = 1 << 5;
/// `IPV6_V6ONLY` was requested; its value is [`SOCK_V6_ONLY`].
pub const SOCK_V6_ONLY_SET: u16 = 1 << 6;
/// Value of the requested `IPV6_V6ONLY` setting.
pub const SOCK_V6_ONLY: u16 = 1 << 7;

// Watch operations.
/// Wait for child process exit; `handle` is the process id.
pub const PROC_WAIT: u16 = 48;
/// Wait for raw handle readiness; `flag` is a [`crate::op::RAW_READ`] bit.
pub const RAW_POLL: u16 = 49;

// Raw readiness request bits.
/// Wake on readable.
pub const RAW_READ: u16 = 1 << 0;
/// Wake on writable.
pub const RAW_WRITE: u16 = 1 << 1;

// Raw readiness completion flags.
/// Readable without blocking.
pub const READY_READ: u32 = 1 << 0;
/// Writable without blocking.
pub const READY_WRITE: u32 = 1 << 1;
/// Peer closed or hang-up.
pub const READY_HUP: u32 = 1 << 2;
/// Error condition.
pub const READY_ERR: u32 = 1 << 3;

// Process exit completion flags.
/// The child was terminated by a signal instead of exiting.
pub const EXIT_SIGNALED: u32 = 1 << 0;
