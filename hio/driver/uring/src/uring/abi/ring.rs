use std::mem::offset_of;

use hio_trait::{assert_align, assert_size};

/// Offsets of the shared submission queue words inside the ring mapping.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoSqringOffset {
  /// Shared producer-consumed head cursor.
  pub head: u32,
  /// Shared producer tail cursor.
  pub tail: u32,
  /// Mask selecting a ring slot from a cursor.
  pub ring_mask: u32,
  /// Number of submitted entries the ring can hold.
  pub ring_entry_cnt: u32,
  /// Shared flags word.
  pub flag: u32,
  /// Count of requests the kernel dropped.
  pub dropped: u32,
  /// Offset of the SQ index array.
  pub array: u32,
  /// Reserved.
  pub resv1: u32,
  /// Userspace address of the SQEs when the application provides memory.
  pub user_addr: u64,
}

assert_size!(IoSqringOffset, 40);
assert_align!(IoSqringOffset, 8);
const _: () = assert!(offset_of!(IoSqringOffset, user_addr) == 32);

/// Offsets of the shared completion queue words inside the ring mapping.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoCqringOffset {
  /// Shared consumer head cursor.
  pub head: u32,
  /// Shared producer tail cursor.
  pub tail: u32,
  /// Mask selecting a ring slot from a cursor.
  pub ring_mask: u32,
  /// Number of completion entries the ring can hold.
  pub ring_entry_cnt: u32,
  /// Count of completions that did not fit and were queued internally.
  pub overflow: u32,
  /// Offset of the CQE array.
  pub cqe: u32,
  /// Shared flags word.
  pub flag: u32,
  /// Reserved.
  pub resv1: u32,
  /// Userspace address of the ring region when the application provides it.
  pub user_addr: u64,
}

assert_size!(IoCqringOffset, 40);
assert_align!(IoCqringOffset, 8);
const _: () = assert!(offset_of!(IoCqringOffset, user_addr) == 32);

/// Parameters of `io_uring_setup`, copied back with the negotiated geometry.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringParam {
  /// Submission queue depth the kernel accepted.
  pub sq_entry_cnt: u32,
  /// Completion queue depth the kernel accepted.
  pub cq_entry_cnt: u32,
  /// Negotiated setup flags.
  pub flag: u32,
  /// CPU of an SQ poll thread.
  pub sq_thread_cpu: u32,
  /// Idle timeout of an SQ poll thread.
  pub sq_thread_idle: u32,
  /// Supported feature bits.
  pub feat_flag: u32,
  /// Ring descriptor a work queue attaches to.
  pub wq_fd: u32,
  /// Reserved.
  pub resv: [u32; 3],
  /// Submission queue ring offsets.
  pub sq_off: IoSqringOffset,
  /// Completion queue ring offsets.
  pub cq_off: IoCqringOffset,
}

assert_size!(IoUringParam, 120);
assert_align!(IoUringParam, 8);
const _: () = assert!(offset_of!(IoUringParam, feat_flag) == 20);
const _: () = assert!(offset_of!(IoUringParam, sq_off) == 40);
const _: () = assert!(offset_of!(IoUringParam, cq_off) == 80);

/// One submission queue entry, exactly one 64-byte cache line.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sqe {
  /// Operation code.
  pub opcode: u8,
  /// Per-request `IOSQE_*` flags.
  pub flag: u8,
  /// Request priority.
  pub ioprio: u16,
  /// Target file descriptor.
  pub fd: i32,
  /// Offset or secondary address argument.
  pub off: u64,
  /// Buffer or argument address.
  pub addr: u64,
  /// Buffer length or argument count.
  pub len: u32,
  /// Operation-specific flags, including the poll event mask.
  pub op_flag: u32,
  /// Opaque value returned in the completion.
  pub user_data: u64,
  /// Registered buffer index.
  pub buf_index: u16,
  /// Registered personality.
  pub personality: u16,
  /// Registered file index or splice input descriptor.
  pub splice_fd_in: u32,
  /// Third address argument.
  pub addr3: u64,
  /// Reserved.
  pub pad2: u64,
}

assert_size!(Sqe, 64);
assert_align!(Sqe, 8);
const _: () = assert!(offset_of!(Sqe, fd) == 4);
const _: () = assert!(offset_of!(Sqe, addr) == 16);
const _: () = assert!(offset_of!(Sqe, len) == 24);
const _: () = assert!(offset_of!(Sqe, op_flag) == 28);
const _: () = assert!(offset_of!(Sqe, user_data) == 32);
