//! `libc::syscall`, so no user-space ring library sits between this backend and
//! the kernel.

/// No-op request.
pub const OP_NOP: u8 = 0;
/// Vectored read into an `iovec` array.
pub const OP_READV: u8 = 1;
/// Vectored write from an `iovec` array.
pub const OP_WRITEV: u8 = 2;
/// Flush a file to stable storage.
pub const OP_FSYNC: u8 = 3;
/// Read using pre-registered fixed buffers.
pub const OP_READ_FIXED: u8 = 4;
/// Write using pre-registered fixed buffers.
pub const OP_WRITE_FIXED: u8 = 5;
/// Arm a poll on a file descriptor.
pub const OP_POLL_ADD: u8 = 6;
/// Send one message described by a `msghdr`.
pub const OP_SENDMSG: u8 = 9;
/// Receive one message into a `msghdr`.
pub const OP_RECVMSG: u8 = 10;
/// Arm a relative timeout.
pub const OP_TIMEOUT: u8 = 11;
/// Remove or update one armed standalone timeout.
///
/// Number 12 in the kernel's `enum io_uring_op`
/// (`include/uapi/linux/io_uring.h`, stable since Linux 5.5): it sits between
/// [`OP_TIMEOUT`] (11) and [`OP_ACCEPT`] (13), which this table already
/// carries, so a removal can never collide with an accept.
pub const OP_TIMEOUT_REMOVE: u8 = 12;
/// Accept an incoming socket connection.
pub const OP_ACCEPT: u8 = 13;
/// Cancel a matching request.
pub const OP_ASYNC_CANCEL: u8 = 14;
/// Deadline linked to the entry before it.
pub const OP_LINK_TIMEOUT: u8 = 15;
/// Connect a socket to a remote address.
pub const OP_CONNECT: u8 = 16;
/// Preallocate a byte range of a file.
pub const OP_FALLOCATE: u8 = 17;
/// Open a path relative to a directory descriptor.
pub const OP_OPENAT: u8 = 18;
/// Close a file descriptor.
pub const OP_CLOSE: u8 = 19;
/// Fetch extended file attributes.
pub const OP_STATX: u8 = 21;
/// Read from a file into one buffer.
pub const OP_READ: u8 = 22;
/// Write one buffer to a file.
pub const OP_WRITE: u8 = 23;
/// Advise the kernel about a file range.
pub const OP_FADVISE: u8 = 24;
/// Send bytes on a connected socket.
pub const OP_SEND: u8 = 26;
/// Receive from a socket into one buffer.
pub const OP_RECV: u8 = 27;
/// Move bytes between a pipe and a file or socket.
pub const OP_SPLICE: u8 = 30;
/// Shut down one or both halves of a full-duplex socket.
pub const OP_SHUTDOWN: u8 = 34;
/// Rename one path to another.
pub const OP_RENAMEAT: u8 = 35;
/// Remove one path.
pub const OP_UNLINKAT: u8 = 36;
/// Create a directory.
pub const OP_MKDIRAT: u8 = 37;
/// Post a message to another ring.
pub const OP_MSG_RING: u8 = 40;
/// Send with zero-copy semantics.
pub const OP_SEND_ZC: u8 = 47;
/// Truncate a file.
pub const OP_FTRUNCATE: u8 = 55;
