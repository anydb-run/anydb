//! `libc::syscall`, so no user-space ring library sits between this backend and
//! the kernel.

use std::mem::offset_of;

use hio_trait::{assert_align, assert_size};

use super::*;

/// One completion queue entry.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cqe {
  /// Opaque value copied from the submission.
  pub user_data: u64,
  /// Result of the operation, negative errno on failure.
  pub res: i32,
  /// `IORING_CQE_F_*` flags.
  pub flag: u32,
}

assert_size!(Cqe, 16);
assert_align!(Cqe, 8);

/// Relative timeout passed to an extended enter.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct KernelTimespec {
  /// Whole seconds.
  pub tv_sec: i64,
  /// Nanoseconds below one second.
  pub tv_nsec: i64,
}

assert_size!(KernelTimespec, 16);
assert_align!(KernelTimespec, 8);

/// Head of one multishot `recvmsg` block, byte for byte from
/// `struct io_uring_recvmsg_out` in `<linux/io_uring.h>`.
///
/// The kernel writes this header, the peer address it received and the
/// ancillary data at the start of every block a multishot entry selected, then
/// the payload; the completion reports the whole length, so the payload offset
/// follows from the reservation the submission made.
#[cfg(all(feature = "udp", feature = "tcp"))]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringRecvmsgOut {
  /// Peer address bytes the kernel copied, before any truncation.
  pub namelen: u32,
  /// Ancillary bytes the kernel wrote inside the reserved region.
  pub controllen: u32,
  /// Payload bytes behind the reserved header region.
  pub payloadlen: u32,
  /// `MSG_*` flags the receive reported.
  pub flag: u32,
}

#[cfg(all(feature = "udp", feature = "tcp"))]
assert_size!(IoUringRecvmsgOut, 16);
#[cfg(all(feature = "udp", feature = "tcp"))]
assert_align!(IoUringRecvmsgOut, 4);

/// Sixth argument of `io_uring_enter` when `IORING_ENTER_EXT_ARG` is set.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringGeteventArg {
  /// Optional signal mask address.
  pub sigmask: u64,
  /// Size of the signal mask.
  pub sigmask_sz: u32,
  /// Minimum wait before the kernel returns early, in microseconds.
  pub min_wait_usec: u32,
  /// Address of an optional `KernelTimespec`.
  pub ts: u64,
}

assert_size!(IoUringGeteventArg, 24);
assert_align!(IoUringGeteventArg, 8);
const _: () = assert!(offset_of!(IoUringGeteventArg, ts) == 16);

/// One resource update record used by the ring descriptor registration.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringRsrcUpdate {
  /// Slot index to update, or `u32::MAX` to append.
  pub offset: u32,
  /// Reserved.
  pub resv: u32,
  /// Resource value, a file descriptor here.
  pub data: u64,
}

assert_size!(IoUringRsrcUpdate, 16);
assert_align!(IoUringRsrcUpdate, 8);

/// NAPI busy-polling description used by `IORING_REGISTER_NAPI`.
///
/// The kernel grew the structure over releases: 6.2 shipped only the timeout and
/// the preference byte, while 6.9 added the operation selector and its
/// parameter. The full layout is declared and the trailing words stay zero, so a
/// kernel that reads only the older prefix sees the same request as one that
/// reads every field.
#[cfg(feature = "net")]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringNapi {
  /// Busy-polling budget in microseconds.
  pub busy_poll_to: u32,
  /// Whether busy polling is preferred over sleeping.
  pub prefer_busy_poll: u8,
  /// `IO_URING_NAPI_*` operation selector.
  pub opcode: u8,
  /// Padding up to the parameter word.
  pub pad: [u8; 2],
  /// Operation parameter; zero selects dynamic tracking.
  pub op_param: u32,
  /// Reserved.
  pub resv: u32,
}

#[cfg(feature = "net")]
assert_size!(IoUringNapi, 16);
#[cfg(feature = "net")]
assert_align!(IoUringNapi, 4);
#[cfg(feature = "net")]
const _: () = assert!(offset_of!(IoUringNapi, prefer_busy_poll) == 4);
#[cfg(feature = "net")]
const _: () = assert!(offset_of!(IoUringNapi, opcode) == 5);
#[cfg(feature = "net")]
const _: () = assert!(offset_of!(IoUringNapi, op_param) == 8);
#[cfg(feature = "net")]
const _: () = assert!(offset_of!(IoUringNapi, resv) == 12);

/// One tagged resource table description used by `IORING_REGISTER_FILES2`.
#[cfg(any(feature = "net", feature = "fs"))]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringRsrcRegister {
  /// Number of resources to register.
  pub nr: u32,
  /// `IORING_RSRC_REGISTER_*` flags.
  pub flag: u32,
  /// Reserved.
  pub resv2: u64,
  /// Address of the resource array.
  pub data: u64,
  /// Resource tag.
  pub tag: u64,
}

#[cfg(any(feature = "net", feature = "fs"))]
assert_size!(IoUringRsrcRegister, 32);
#[cfg(any(feature = "net", feature = "fs"))]
assert_align!(IoUringRsrcRegister, 8);
#[cfg(any(feature = "net", feature = "fs"))]
const _: () = assert!(offset_of!(IoUringRsrcRegister, data) == 16);
#[cfg(any(feature = "net", feature = "fs"))]
const _: () = assert!(offset_of!(IoUringRsrcRegister, tag) == 24);

/// One entry of a provided buffer ring.
#[cfg(feature = "tcp")]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringBuf {
  /// Address of the buffer.
  pub addr: u64,
  /// Bytes the kernel may use at `addr`.
  pub len: u32,
  /// Identifier reported back in the completion flags.
  pub bid: u16,
  /// Reserved; the shared tail cursor of the ring lives at this offset.
  pub resv: u16,
}

#[cfg(feature = "tcp")]
assert_size!(IoUringBuf, 16);
#[cfg(feature = "tcp")]
assert_align!(IoUringBuf, 8);
#[cfg(feature = "tcp")]
const _: () = assert!(offset_of!(IoUringBuf, addr) == 0);
#[cfg(feature = "tcp")]
const _: () = assert!(offset_of!(IoUringBuf, bid) == 12);
#[cfg(feature = "tcp")]
const _: () = assert!(offset_of!(IoUringBuf, resv) == 14);

/// `IOU_PBUF_RING_*` flag: blocks are consumed incrementally, so a completion
/// may report `IORING_CQE_F_BUF_MORE` and keep the block for later data.
#[cfg(feature = "tcp")]
pub(crate) const IOU_PBUF_RING_INC: u16 = 1 << 1;

/// `IORING_RECVSEND_*` flag: the payload lies in a registered fixed buffer.
#[cfg(feature = "tcp")]
pub(crate) const IORING_RECVSEND_FIXED_BUF: u16 = 1 << 2;

/// Description of one provided buffer ring registration.
///
/// Byte for byte from `struct io_uring_buf_reg` in `<linux/io_uring.h>`: the
/// header has no `min_left` field, only the three reserved words the kernel
/// requires to be zero.
#[cfg(feature = "tcp")]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringBufReg {
  /// Base address of the shared ring mapping.
  pub ring_addr: u64,
  /// Number of entries in the ring, a power of two.
  pub ring_entry_cnt: u32,
  /// Buffer group identifier.
  pub bgid: u16,
  /// `IOU_PBUF_RING_*` flags.
  pub flag: u16,
  /// Reserved words. Every mainline kernel requires all three to be zero; a
  /// vendor 6.8 build inverts that check and accepts only a one in the last
  /// word, so the driver probes both shapes and keeps the accepted one.
  pub resv: [u64; 3],
}

#[cfg(feature = "tcp")]
assert_size!(IoUringBufReg, 40);
#[cfg(feature = "tcp")]
assert_align!(IoUringBufReg, 8);
#[cfg(feature = "tcp")]
const _: () = assert!(offset_of!(IoUringBufReg, bgid) == 12);
#[cfg(feature = "tcp")]
const _: () = assert!(offset_of!(IoUringBufReg, resv) == 16);

/// One row of an operation support table.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IoUringProbeOp {
  /// Operation code.
  pub op: u8,
  /// Reserved.
  pub resv: u8,
  /// `IO_URING_OP_*` flags.
  pub flag: u16,
  /// Reserved.
  pub resv2: u32,
}

assert_size!(IoUringProbeOp, 8);

impl IoUringProbeOp {
  /// All-zero row.
  pub(crate) const ZERO: Self = Self {
    op: 0,
    resv: 0,
    flag: 0,
    resv2: 0,
  };
}

/// Operation support table filled by `IORING_REGISTER_PROBE`.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct IoUringProbe {
  /// Highest operation code the kernel knows.
  pub last_op: u8,
  /// Number of filled rows.
  pub op_len: u8,
  /// Reserved.
  pub resv: u16,
  /// Reserved.
  pub resv2: [u32; 3],
  /// One row per candidate operation.
  pub op_li: [IoUringProbeOp; PROBE_OP_MAX],
}

assert_size!(IoUringProbe, 16 + PROBE_OP_MAX * 8);
assert_align!(IoUringProbe, 4);
const _: () = assert!(offset_of!(IoUringProbe, op_li) == 16);

impl IoUringProbe {
  /// Creates an empty table for the kernel to fill.
  #[inline]
  pub(crate) const fn zeroed() -> Self {
    Self {
      last_op: 0,
      op_len: 0,
      resv: 0,
      resv2: [0; 3],
      op_li: [IoUringProbeOp::ZERO; PROBE_OP_MAX],
    }
  }
}
