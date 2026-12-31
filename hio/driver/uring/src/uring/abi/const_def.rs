//! `io_uring` flag values and table sizes used by the raw ABI.
//!
//! The syscall wrappers go straight through `libc::syscall`, so no user-space
//! ring library sits between this backend and the kernel.

use libc::off_t;

/// Bytes the kernel reserves for the SQ and CQ ring header inside a shared
/// userspace ring region.
pub(crate) const KRING_SIZE: usize = 64;

/// Largest submission queue the kernel accepts, in entries.
pub(crate) const KERN_MAX_ENTRY: u32 = 32_768;

/// Largest completion queue the kernel accepts, in entries.
pub(crate) const KERN_MAX_CQ_ENTRY: u32 = 65_536;

/// Page size used when `sysconf` cannot report one.
pub(crate) const DEFAULT_PAGE_SIZE: usize = 4096;

/// Number of operation slots an `IORING_REGISTER_PROBE` buffer describes.
pub(crate) const PROBE_OP_MAX: usize = 256;

/// `IORING_SETUP_*` flag: the completion queue is polled from the submit path.
pub(crate) const IORING_SETUP_IOPOLL: u32 = 1 << 0;
/// `IORING_SETUP_*` flag: a kernel thread polls the submission queue.
pub(crate) const IORING_SETUP_SQPOLL: u32 = 1 << 1;
/// `IORING_SETUP_*` flag: the application provides the completion depth.
pub(crate) const IORING_SETUP_CQSIZE: u32 = 1 << 3;
/// `IORING_SETUP_*` flag: clamp oversized queue depths instead of failing.
pub(crate) const IORING_SETUP_CLAMP: u32 = 1 << 4;
/// `IORING_SETUP_*` flag: keep submitting after one request fails.
pub(crate) const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
/// `IORING_SETUP_*` flag: run task work when the task transitions anyway.
pub(crate) const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
/// `IORING_SETUP_*` flag: report pending task work in the SQ flags.
pub(crate) const IORING_SETUP_TASKRUN_FLAG: u32 = 1 << 9;
/// `IORING_SETUP_*` flag: only one task submits on this ring.
pub(crate) const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
/// `IORING_SETUP_*` flag: run task work just before it is needed.
pub(crate) const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;
/// `IORING_SETUP_*` flag: the application provides the ring memory.
pub(crate) const IORING_SETUP_NO_MMAP: u32 = 1 << 14;
/// `IORING_SETUP_*` flag: skip the SQ index array indirection.
pub(crate) const IORING_SETUP_NO_SQARRAY: u32 = 1 << 16;

/// `IORING_FEAT_*` bit: one mapping holds both the SQ and CQ ring.
pub(crate) const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
/// `IORING_FEAT_*` bit: the kernel copies submission-time pointers during submit.
#[cfg(any(feature = "tcp", feature = "fs"))]
pub(crate) const IORING_FEAT_SUBMIT_STABLE: u32 = 1 << 2;
/// `IORING_FEAT_*` bit (bit 8): a blocking enter may carry an extended argument
/// with a relative timeout (`IORING_ENTER_EXT_ARG`), available since 5.11.
///
/// This is the kernel feature bit, not the enter flag: it shares its value only
/// with `IORING_FEAT_RW_CUR_POS` (bit 3), which every 5.6+ kernel advertises.
/// Using bit 3 here made 5.6–5.10 kernels look EXT_ARG-capable, so timeouts were
/// passed as an extended argument and rejected with `EINVAL`.
pub(crate) const IORING_FEAT_EXT_ARG: u32 = 1 << 8;
/// `IORING_FEAT_*` bit: an entry may skip its completion on success.
pub(crate) const IORING_FEAT_CQE_SKIP: u32 = 1 << 11;
/// `IORING_FEAT_*` bit: the ring can register its own descriptor.
pub(crate) const IORING_FEAT_REG_REG_RING: u32 = 1 << 13;
/// `IORING_FEAT_*` bit: blocking waits may carry `IORING_ENTER_NO_IOWAIT`.
pub(crate) const IORING_FEAT_NO_IOWAIT: u32 = 1 << 17;

/// `IORING_ENTER_*` flag: wait for `min_complete` completions.
pub(crate) const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
/// `IORING_ENTER_*` flag: wake a sleeping kernel poll thread.
pub(crate) const IORING_ENTER_SQ_WAKEUP: u32 = 1 << 1;
/// `IORING_ENTER_*` flag: the sixth argument is an `IoUringGeteventArg`.
pub(crate) const IORING_ENTER_EXT_ARG: u32 = 1 << 3;
/// `IORING_ENTER_*` flag: `fd` is a ring descriptor index.
pub(crate) const IORING_ENTER_REGISTERED_RING: u32 = 1 << 4;
/// `IORING_ENTER_*` flag: this blocking wait must not count as iowait.
pub(crate) const IORING_ENTER_NO_IOWAIT: u32 = 1 << 7;

// The feature bit and the enter flag live in different bit namespaces. They must
// never share a value: bit 3 is `IORING_FEAT_RW_CUR_POS` on the feature side, so
// aliasing it to the enter flag makes every 5.6+ kernel claim EXT_ARG support.
const _: () = assert!(IORING_FEAT_EXT_ARG != IORING_ENTER_EXT_ARG);
const _: () = assert!(IORING_FEAT_EXT_ARG == 1 << 8);
const _: () = assert!(IORING_ENTER_EXT_ARG == 1 << 3);

/// `IORING_FSYNC_*` flag: flush only the data, not the metadata.
#[cfg(feature = "fs")]
pub(crate) const IORING_FSYNC_DATASYNC: u32 = 1 << 0;

/// `IOSQE_*` flag: post no completion when the request succeeds.
pub(crate) const IOSQE_CQE_SKIP_SUCCESS: u8 = 1 << 6;
/// `IOSQE_*` flag: chain this entry to the one after it.
pub(crate) const IOSQE_IO_LINK: u8 = 1 << 2;
/// `IOSQE_*` flag: pick a buffer from the registered buffer group.
#[cfg(feature = "tcp")]
pub(crate) const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
/// `IOSQE_*` flag: `sqe::fd` holds an index into the registered file table.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IOSQE_FIXED_FILE: u8 = 1 << 0;

/// `IORING_REGISTER_*` opcode: register the user buffers fixed-buffer I/O reads
/// from and writes into.
#[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
pub(crate) const IORING_REGISTER_BUFFERS: u32 = 0;
/// `IORING_UNREGISTER_*` opcode: drop every registered fixed buffer.
#[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
pub(crate) const IORING_UNREGISTER_BUFFERS: u32 = 1;

/// `IORING_REGISTER_*` opcode: register a fixed file descriptor table.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IORING_REGISTER_FILES: u32 = 2;
/// `IORING_REGISTER_*` opcode: drop the fixed file descriptor table.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IORING_UNREGISTER_FILES: u32 = 3;
/// `IORING_REGISTER_*` opcode: replace entries of the fixed table.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IORING_REGISTER_FILES_UPDATE: u32 = 6;
/// `IORING_REGISTER_*` opcode: register a tagged resource table.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IORING_REGISTER_FILES2: u32 = 13;
/// `IoUringRsrcRegister::flag` bit: empty entries stay holes instead of failing.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) const IORING_RSRC_REGISTER_SPARSE: u32 = 1 << 0;

/// `IORING_POLL_ADD_*` bit: keep the poll armed after the first event.
pub(crate) const IORING_POLL_ADD_MULTI: u32 = 1 << 0;

/// `ioprio` bit that keeps an accept entry reporting further connections.
///
/// The multishot flag travels in the priority word, exactly like liburing's
/// `io_uring_prep_multishot_accept`, and the accept flags keep their usual home
/// in `op_flag`.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) const IORING_ACCEPT_MULTISHOT: u16 = 1;

/// `IORING_ASYNC_CANCEL_*` bit: cancel every request matching the key.
pub(crate) const IORING_ASYNC_CANCEL_ALL: u32 = 1 << 0;
/// `IORING_ASYNC_CANCEL_*` bit: match any request.
pub(crate) const IORING_ASYNC_CANCEL_ANY: u32 = 1 << 2;

/// `IORING_TIMEOUT_*` bit in `sqe::op_flag`: re-arm an armed timeout instead of
/// removing it, taking the new deadline from the `addr` timespec.
pub(crate) const IORING_TIMEOUT_UPDATE: u32 = 1 << 1;

/// `IORING_SQ_*` bit: the kernel poll thread sleeps and needs an explicit wake.
pub(crate) const IORING_SQ_NEED_WAKEUP: u32 = 1 << 0;
/// `IORING_SQ_*` bit: the completion queue overflowed and needs an enter.
pub(crate) const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;
/// `IORING_SQ_*` bit: task work is pending and needs an enter.
pub(crate) const IORING_SQ_TASKRUN: u32 = 1 << 2;

/// `IORING_REGISTER_*` opcode: register a provided buffer ring.
#[cfg(feature = "tcp")]
pub(crate) const IORING_REGISTER_PBUF_RING: u32 = 22;
/// `IORING_UNREGISTER_*` opcode: drop a provided buffer ring.
#[cfg(feature = "tcp")]
pub(crate) const IORING_UNREGISTER_PBUF_RING: u32 = 23;

/// `IORING_REGISTER_*` opcode: enable NAPI busy polling for this ring.
#[cfg(feature = "net")]
pub(crate) const IORING_REGISTER_NAPI: u32 = 27;
/// `IORING_REGISTER_*` opcode: disable NAPI busy polling for this ring.
#[cfg(feature = "net")]
pub(crate) const IORING_UNREGISTER_NAPI: u32 = 28;

/// `IoUringNapi::opcode` value: register or unregister the tracking context.
#[cfg(feature = "net")]
pub(crate) const IO_URING_NAPI_REGISTER_OP: u8 = 0;

/// `IORING_RECV_MULTISHOT` bit inside `sqe::ioprio`.
#[cfg(feature = "tcp")]
pub(crate) const IORING_RECV_MULTISHOT: u16 = 1 << 1;

/// `IORING_CQE_F_*` bit: the same request will post another completion.
pub(crate) const IORING_CQE_F_MORE: u32 = 1 << 1;
/// `IORING_CQE_F_*` bit: second completion of a two-stage request.
pub(crate) const IORING_CQE_F_NOTIF: u32 = 1 << 3;
/// `IORING_CQE_F_*` bit: the selected block was only partially consumed and
/// keeps serving later completions (`IOU_PBUF_RING_INC` rings).
#[cfg(feature = "tcp")]
pub(crate) const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;
/// `IORING_CQE_F_*` bit: the completion selected a buffer whose ID sits in
/// upper flag bits.
#[cfg(feature = "tcp")]
pub(crate) const IORING_CQE_F_BUFFER: u32 = 1 << 0;
/// Bit position of the selected buffer identifier inside CQE flags.
#[cfg(feature = "tcp")]
pub(crate) const IORING_CQE_BUFFER_SHIFT: u32 = 16;

/// `IORING_REGISTER_*` opcode: fill an operation support table.
pub(crate) const IORING_REGISTER_PROBE: u32 = 8;
/// `IORING_REGISTER_*` opcode: register the ring descriptor with itself.
pub(crate) const IORING_REGISTER_RING_FDS: u32 = 20;
/// `IORING_UNREGISTER_*` opcode: drop a registered ring descriptor.
pub(crate) const IORING_UNREGISTER_RING_FDS: u32 = 21;
/// High bit of a register opcode: address the ring by its registered index.
pub(crate) const IORING_REGISTER_USE_REGISTERED_RING: u32 = 1 << 31;
/// `io_uring_probe_op::flag` bit: the kernel implements this opcode.
pub(crate) const IO_URING_OP_SUPPORTED: u16 = 1 << 0;

/// `mmap` offset of the submission queue ring.
pub(crate) const IORING_OFF_SQ_RING: off_t = 0;
/// `mmap` offset of the completion queue ring.
pub(crate) const IORING_OFF_CQ_RING: off_t = 0x0800_0000;
/// `mmap` offset of the submission queue entries.
pub(crate) const IORING_OFF_SQES: off_t = 0x1000_0000;
