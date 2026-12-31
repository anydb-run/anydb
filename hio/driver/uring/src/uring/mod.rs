#![cfg(target_os = "linux")]

//! Linux `io_uring` event-loop driver.
//!
//! [`RawRing`] owns the kernel ABI interaction, [`PagedSlab`] owns the in-flight
//! slots, and the shared wake handle interrupts the loop from another thread or
//! another core. This module wires the three together into the portable
//! [`IoDriver`] contract; the per-core state, the completion pass, the
//! standalone deadline guard and the fixed-buffer registration each live in a
//! focused submodule.

use crate::uring::ring::ProbeMap;
pub(crate) mod abi;
mod aux;
mod deadline;
#[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
mod fixed;
pub(crate) mod inner;
mod lifecycle;
mod link_ts;
mod reap;
pub(crate) mod ring;

#[cfg(any(feature = "fs", feature = "watch"))]
use std::cell::OnceCell;
#[cfg(feature = "net")]
use std::ffi::c_void;
#[cfg(any(feature = "tcp", feature = "uds", feature = "fs", feature = "net"))]
use std::os::fd::FromRawFd;
#[cfg(any(feature = "net", feature = "fs"))]
use std::os::fd::OwnedFd;
#[cfg(any(feature = "tcp", feature = "fs"))]
use std::rc::Weak;
use std::{
  any::Any,
  cell::{Cell, RefCell},
  future::Future,
  io,
  mem::{forget, size_of, take},
  os::fd::RawFd,
  pin::Pin,
  ptr,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
  },
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

#[cfg(all(feature = "fs", feature = "test-support"))]
#[doc(hidden)]
pub use aux::__SLOW_OPEN_STREAK;
#[cfg(feature = "fs")]
use hio_fsblock::FsPool;
#[cfg(feature = "signal")]
use hio_linux_sys::signal::LinuxSignalState;
use hio_linux_sys::topo::mono_now_ns;
#[cfg(feature = "watch")]
use hio_linux_sys::watch::InotifyMux;
#[cfg(feature = "net")]
use hio_posix::err::interrupted;
#[cfg(feature = "signal")]
use hio_posix::signal::POSIX_SUPPORTED;
#[cfg(feature = "tcp")]
use hio_slab::IN_FLIGHT_GEN_MAX;
#[cfg(feature = "net")]
use hio_slab::Slab;
#[cfg(any(feature = "net", feature = "fs"))]
use hio_slab::WeakHookList;
use hio_slab::{CompleteAction, InFlightSlot, PagedSlab, SlotKey, SlotState};
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_slab::{GenSlab, ReadyKey};
#[cfg(feature = "fs")]
use hio_trait::AuxDrain;
#[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
use hio_trait::IoSliceRaw;
#[cfg(feature = "net")]
use hio_trait::PollMode;
#[cfg(feature = "net")]
use hio_trait::ReclaimHook;
use hio_trait::{
  BufResult, Cap, DriverCfg, IoBuf, IoDriver, IoError, IoResult, ReactorKind, SignalSet,
};
pub(crate) use link_ts::LinkTag;
use link_ts::LinkTs;
#[cfg(any(feature = "tcp", feature = "uds"))]
use op_code::OP_ACCEPT;
#[cfg(any(feature = "net", feature = "fs"))]
use op_code::OP_CLOSE;
#[cfg(feature = "fs")]
use op_code::OP_OPENAT;
#[cfg(feature = "tcp")]
use op_code::OP_RECV;
#[cfg(feature = "tcp")]
use op_code::OP_SEND_ZC;
use op_code::{OP_NOP, OP_POLL_ADD, OP_TIMEOUT};

#[cfg(feature = "tcp")]
use self::abi::IORING_CQE_F_BUFFER;
#[cfg(feature = "net")]
use self::abi::{
  IO_URING_NAPI_REGISTER_OP, IORING_REGISTER_NAPI, IORING_UNREGISTER_NAPI, IoUringNapi,
};
#[cfg(any(feature = "fs", feature = "tcp"))]
pub(crate) use self::inner::FixedBufRange;
#[cfg(feature = "signal")]
use self::reap::drain_signal;
pub use self::{abi::op_code, deadline::StandaloneTimeoutWait};

/// Queues a multishot completion hands to the loop after the driver borrow.
///
/// Shared by the stream/datagram pumps and the accept pump, so a build that
/// only enables `uds` still reaches the same bundle type.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) struct MultiApply<'a> {
  /// Entries whose arm still needs an SQ entry.
  pub(crate) need_arm_li: &'a mut Vec<ReadyKey>,
  /// Identifiers whose backpressure cancel still needs an SQ entry.
  pub(crate) cancel_li: &'a mut Vec<u64>,
  /// Loop-wide form flag the completion retires, when the protocol keeps one.
  pub(crate) multi_off: Option<&'a mut bool>,
  /// Woken callers, drained by the loop after the borrow.
  pub(crate) waker_li: &'a mut Vec<Waker>,
}

#[cfg(all(feature = "test-support", any(feature = "net", feature = "fs")))]
#[doc(hidden)]
pub use self::reap::{__reclaim_close_orphan, __take_close_orphan, __track_close_orphan};
use self::{
  abi::{
    Cqe, IORING_CQE_F_MORE, IORING_CQE_F_NOTIF, IORING_SETUP_IOPOLL, IORING_SETUP_SQPOLL,
    KernelTimespec, Sqe,
  },
  reap::{
    push_cancel_any, queue_timeout_remove_li, reap, shrink_scratch, submit_wait_inner, wake_task_li,
  },
  ring::RawRing,
};
pub(crate) use self::{
  inner::DriverInner,
  reap::{flush_cancel_li, queue_cancel_li},
};
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::accept::{ACCEPT_GEN_MAX, AcceptPump, MultiAccept, UDATA_ACCEPT_BASE, UDATA_ACCEPT_MAX};
#[cfg(feature = "tcp")]
use crate::bufring::PbufRing;
#[cfg(any(feature = "net", feature = "fs"))]
use crate::cancel::close_recoverable;
#[cfg(any(feature = "net", feature = "fs"))]
use crate::fixedfd::{FixedFdTable, drain_pending_fixed_release};
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::multishot::apply_multishot_completion;
#[cfg(feature = "tcp")]
use crate::multishot::decode_cqe;
#[cfg(feature = "net")]
use crate::net::{UringSock, drain_pending_fd_release};
#[cfg(feature = "tcp")]
use crate::recvm::{MultiRecv, RecvPump};
#[cfg(any(feature = "fs", feature = "tcp"))]
use crate::scratch::{PoolRef, ScratchPool};
#[cfg(feature = "tcp")]
use crate::tcp_zc::SendZcGate;
#[cfg(all(feature = "udp", feature = "tcp"))]
use crate::udp::recvmsg::{MultiRecvMsg, RecvmsgPump};
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::waiter::drain_parked_waker_li;
#[cfg(feature = "tcp")]
use crate::wake::UDATA_RECV_MAX;
#[cfg(all(feature = "udp", feature = "tcp"))]
use crate::wake::UDATA_RECVMSG_BASE;
use crate::{
  cancel::{self, NopOp, OpFuture, PollInOp, TimedOpFuture, TimeoutOp, deadline_expired},
  wake::{
    UDATA_CANCEL, UDATA_LINK_BASE, UDATA_LINK_MAX, UDATA_MSG_RING_DST, UDATA_MSG_RING_SRC,
    UDATA_WAKE_POLL, UringWake, clear_active, drain_event_fd, register_active,
  },
};

/// Message returned when the submission queue has no room for a new entry.
pub(crate) const TXT_RING_FULL: &str = "submission queue is full";

/// How long teardown waits for canceled requests to complete.
const DROP_WAIT: Duration = Duration::from_millis(100);

/// One bounded teardown wait.
const DROP_POLL: Duration = Duration::from_millis(5);

/// Consecutive slow inline opens after which the loop stops opening inline.
///
/// One cold or delayed lookup must not retire a fast path that serves every
/// later open, so only a streak moves the loop back to the ring. The bound the
/// file layer measures against is wide enough that a preempted lookup does not
/// count, so a streak means the lookup now waits on something else.
#[cfg(feature = "fs")]
const SLOW_OPEN_STREAK: u8 = 2;

/// Loops whose slot table had to be leaked at teardown.
///
/// The counter is process-wide because the driver that incremented it is gone by
/// the time a caller reads it. A non-zero value reports a kernel request that
/// outlived its driver past the bounded wait, so its slot pages and payloads were
/// left mapped instead of being freed under the kernel.
static TEARDOWN_LEAK_CNT: AtomicU64 = AtomicU64::new(0);

/// Number of loops whose slot table was deliberately leaked at teardown.
///
/// The counter counts leaks, not slots: one abandoned slot table or one
/// kernel-held provided buffer ring adds one. A leak happens only when a
/// bounded teardown still finds kernel-shared memory it cannot release, because
/// the kernel may then still read through the pages, so freeing them would be a
/// use-after-free. An armed multishot receive keeps the teardown loop alive but
/// owns no slot table memory, so it never counts. The pages and their payloads
/// stay mapped for the life of the process, and this counter makes the trade
/// observable.
#[inline]
pub fn teardown_leak_cnt() -> u64 {
  TEARDOWN_LEAK_CNT.load(Ordering::Relaxed)
}

/// Records one deliberate teardown leak of kernel-shared memory.
#[inline]
pub(crate) fn note_teardown_leak() {
  TEARDOWN_LEAK_CNT.fetch_add(1, Ordering::Relaxed);
}

/// Scratch-buffer capacity above which idle reclamation releases the allocation.
pub(crate) const SCRATCH_KEEP: usize = 64;

/// Signals the compiled completion backend can deliver.
#[cfg(feature = "signal")]
const CAP_SIGNAL: SignalSet = POSIX_SUPPORTED;

/// Signals the compiled completion backend can deliver.
#[cfg(not(feature = "signal"))]
const CAP_SIGNAL: SignalSet = SignalSet::EMPTY;

/// Outcome entries one multishot accept or receive entry may queue before its
/// entry pauses.
///
/// The kernel keeps producing after submit, so an application that stops
/// draining would otherwise queue descriptors or blocks without bound. The
/// shared bound keeps both pumps and their bounded-queue cancels in lockstep.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) const MULTI_READY_MAX: usize = 64;

/// Deferred slot tokens whose kernel overlay is still live, indexed by slot
/// index so releasing a completed slot is one direct store instead of a scan.
pub(crate) type DeferredRaw = Vec<Option<Box<dyn Any>>>;

/// Descriptors of abandoned closes whose kernel completion is still owed,
/// indexed by slot index and guarded by the generation that abandoned them.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) type CloseOrphan = Vec<Option<(u32, RawFd)>>;

/// Event loop driver backed by a raw `io_uring` ring.
pub struct UringDriver {
  /// Ring, slots and wake handle of this loop.
  pub(crate) inner: Rc<RefCell<DriverInner>>,
  /// Setup flags the kernel accepted, fixed for the life of the ring.
  setup_flag: u32,
  /// Feature bits the kernel reported, fixed for the life of the ring.
  feat_flag: u32,
  /// Operation support table built at registration, fixed for the ring's life.
  probe: ProbeMap,
  /// Whether the ring reports `IORING_FEAT_NO_IOWAIT`, fixed for its life.
  no_iowait: bool,
  /// Whether a file open may run in the submitting thread.
  #[cfg(feature = "fs")]
  pub(crate) inline_open: bool,
  /// Whether a buffered transfer may complete in the submitting thread.
  #[cfg(feature = "fs")]
  pub(crate) inline_probe: bool,
  /// Set once an inline open blocked long enough to look like a slow lookup.
  ///
  /// A local lookup answers in a few microseconds, so the loop keeps opening
  /// paths inline and saves the ring round trip. A lookup that took longer than
  /// the file layer's slow bound may have waited on a network file system, and
  /// later opens return to the ring so the loop is not parked on the next one.
  #[cfg(feature = "fs")]
  pub(crate) open_inline_off: Cell<bool>,
  /// Consecutive inline opens that took longer than the file layer's bound.
  #[cfg(feature = "fs")]
  open_slow_streak: Cell<u8>,
  /// Disk pool for blocking file operations, started on demand.
  #[cfg(feature = "fs")]
  fs_pool: OnceCell<Rc<FsPool>>,
  /// Fast check skipping [`Self::drain_aux`] borrow when no auxiliary drain is active.
  #[cfg(feature = "fs")]
  has_aux: Cell<bool>,
  /// Fast check skipping the [`Self::inner`] borrow while no fixed buffer is registered.
  ///
  /// Registration is the uncommon case, so the plain path answers without
  /// touching the `RefCell`.
  #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
  fixed_buf_active: Cell<bool>,
  /// Whether the kernel accepted the NAPI registration.
  ///
  /// The registration happens once at construction, so the effective
  /// capability is read straight from this cell instead of the driver borrow.
  #[cfg(feature = "net")]
  pub(crate) napi_on: Cell<bool>,
  /// Whether the fixed-descriptor table was registered with the kernel.
  ///
  /// The table migrates from uninitialized to registered or disabled exactly
  /// once, on its first reservation, and this cell mirrors that transition so
  /// the capability read never takes the driver borrow.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) fixed_fd_on: Cell<bool>,
  /// Per-driver `IORING_OP_SEND_ZC` capability and `-ENOMEM` backoff gate.
  #[cfg(feature = "tcp")]
  pub(crate) send_zc_gate: Cell<SendZcGate>,
  /// Shared `inotify` multiplexer for directory watches on this loop.
  #[cfg(feature = "watch")]
  inotify: OnceCell<Rc<InotifyMux>>,
  /// Waker scratch reused across turns without taking the inner `RefCell`.
  waker_buf_li: Cell<Vec<Waker>>,
  /// Cached `waker_buf_li.capacity() > SCRATCH_KEEP` to avoid swapping in `has_dirty_reclaim`.
  waker_buf_dirty: Cell<bool>,
  /// Deferred-token scratch reused across turns without taking the inner `RefCell`.
  release_raw_buf_li: Cell<Vec<Box<dyn Any>>>,
  /// Cached `release_raw_buf_li.capacity() > SCRATCH_KEEP` to avoid swapping in `has_dirty_reclaim`.
  release_raw_dirty: Cell<bool>,
}

impl UringDriver {
  /// Creates a driver and a matching wake handle.
  pub fn new(cfg: &DriverCfg) -> IoResult<(Rc<Self>, UringWake)> {
    cfg
      .validate()
      .map_err(|_| IoError::invalid_input("invalid driver configuration"))?;
    let ring = RawRing::new(cfg)?;
    let setup_flag = ring.setup_flag;
    let feat_flag = ring.feat_flag;
    let probe = ring.probe;
    let no_iowait = ring.no_iowait;
    let link_cap = ring.sq_cap() as usize;
    // The driver reports the geometry, tier and wait policy the kernel really
    // accepted instead of the request, so the runtime profile reads back the
    // effective values after a fallback.
    let mut actual = *cfg;
    actual.sq_cap = ring.sq_cap();
    actual.cq_mult = ring.cq_mult();
    actual.setup_tier = ring.setup_tier();
    actual.poll_mode = ring.effective_poll_mode(cfg.poll_mode);
    // NAPI is opt-in and only becomes effective after the kernel accepts the
    // registration below, which also records the network poll budget. Unlike
    // the readiness backend, this loop never applies `SO_BUSY_POLL` to adopted
    // sockets, so an unaccepted registration leaves no budget in force.
    actual.napi = false;
    actual.net_busy_poll_us = 0;
    let wake = UringWake::from_inner(Arc::clone(ring.wake_inner()));
    let inner = DriverInner {
      ring,
      slab: PagedSlab::with_min_keep_page(0),
      #[cfg(feature = "signal")]
      signal: LinuxSignalState::new(wake.event_fd()),
      #[cfg(feature = "signal")]
      signal_armed: false,
      wake: wake.clone(),
      cfg: actual,
      cancel_li: Vec::new(),
      timeout_remove_li: Vec::new(),
      pending_msg_target_li: Vec::new(),
      deferred_raw_li: Vec::new(),
      deferred_live_cnt: 0,
      #[cfg(any(feature = "fs", feature = "tcp"))]
      scratch: ScratchPool::new(),
      wake_armed: false,
      wake_poll_multi: true,
      msg_wake_cnt: 0,
      event_wake_cnt: 0,
      #[cfg(any(feature = "tcp", feature = "uds"))]
      accept_multi_complete_cnt: 0,
      #[cfg(feature = "tcp")]
      send_zc_complete_cnt: 0,
      #[cfg(feature = "tcp")]
      recv_multi_complete_cnt: 0,
      link_timeout_complete_cnt: 0,
      #[cfg(any(feature = "net", feature = "fs"))]
      fixed_fd: FixedFdTable::new(cfg.fixed_fd_cap),
      #[cfg(feature = "net")]
      fd_slab: Slab::new(),
      #[cfg(feature = "net")]
      detach_wait_li: Vec::new(),
      #[cfg(any(feature = "net", feature = "fs"))]
      release_fd_li: Vec::new(),
      #[cfg(feature = "fs")]
      aux_li: WeakHookList::new(),
      #[cfg(feature = "fs")]
      aux_live_li: Vec::new(),
      #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
      fixed_buf_registered: false,
      #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
      fixed_buf_range_li: Vec::new(),
      #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
      fixed_buf_overlap: false,
      #[cfg(feature = "net")]
      reclaim_li: WeakHookList::new(),
      #[cfg(feature = "tcp")]
      next_bgid: 1,
      #[cfg(feature = "tcp")]
      free_bgid: Rc::new(RefCell::new(Vec::new())),
      #[cfg(feature = "tcp")]
      pbuf_ring_li: Vec::new(),
      #[cfg(feature = "tcp")]
      pbuf_tail_dirty: Rc::new(Cell::new(0)),
      #[cfg(all(feature = "fs", feature = "tcp"))]
      splice_pipe_li: Vec::new(),
      #[cfg(any(feature = "tcp", feature = "uds"))]
      accept_slab: GenSlab::with_gen_max(1, ACCEPT_GEN_MAX),
      #[cfg(any(feature = "tcp", feature = "uds"))]
      accept_need_arm_li: Vec::new(),
      #[cfg(any(feature = "tcp", feature = "uds"))]
      accept_multi_off: false,
      #[cfg(feature = "tcp")]
      recv_slab: GenSlab::with_gen_max(1, IN_FLIGHT_GEN_MAX),
      #[cfg(feature = "tcp")]
      recv_need_arm_li: Vec::new(),
      #[cfg(feature = "tcp")]
      recv_multi_off: false,
      #[cfg(all(feature = "udp", feature = "tcp"))]
      recvmsg_slab: GenSlab::with_gen_max(1, IN_FLIGHT_GEN_MAX),
      #[cfg(all(feature = "udp", feature = "tcp"))]
      recvmsg_need_arm_li: Vec::new(),
      #[cfg(all(feature = "udp", feature = "tcp"))]
      recvmsg_multi_off: false,
      link_ts: LinkTs::new(link_cap),
      #[cfg(any(feature = "net", feature = "fs"))]
      close_orphan_li: Vec::new(),
      #[cfg(any(feature = "net", feature = "fs"))]
      close_orphan_live_cnt: 0,
      #[cfg(feature = "net")]
      napi_reg: None,
    };
    let driver = Rc::new(Self {
      inner: Rc::new(RefCell::new(inner)),
      setup_flag,
      feat_flag,
      probe,
      no_iowait,
      #[cfg(feature = "fs")]
      inline_open: cfg.inline_open,
      #[cfg(feature = "fs")]
      inline_probe: cfg.inline_probe,
      #[cfg(feature = "fs")]
      open_inline_off: Cell::new(false),
      #[cfg(feature = "fs")]
      open_slow_streak: Cell::new(0),
      #[cfg(feature = "fs")]
      fs_pool: OnceCell::new(),
      #[cfg(feature = "fs")]
      has_aux: Cell::new(false),
      #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
      fixed_buf_active: Cell::new(false),
      #[cfg(feature = "net")]
      napi_on: Cell::new(false),
      #[cfg(any(feature = "net", feature = "fs"))]
      fixed_fd_on: Cell::new(false),
      #[cfg(feature = "tcp")]
      send_zc_gate: Cell::new(SendZcGate::new()),
      #[cfg(feature = "watch")]
      inotify: OnceCell::new(),
      waker_buf_li: Cell::new(Vec::new()),
      waker_buf_dirty: Cell::new(false),
      release_raw_buf_li: Cell::new(Vec::new()),
      release_raw_dirty: Cell::new(false),
    });
    // An explicit `cfg.napi` fails fast with the kernel error if registration
    // is rejected; `PollMode::BusyPoll` without `cfg.napi` probes best effort
    // because user-space busy polling works without kernel NAPI.
    #[cfg(feature = "net")]
    if cfg.napi || cfg.poll_mode.is_busy_poll() {
      let busy_poll_to = match cfg.poll_mode {
        PollMode::BusyPoll { us } => us,
        _ => cfg.net_busy_poll_us,
      };
      driver.register_napi_inner(busy_poll_to, cfg.napi)?;
    }
    // Cross-core wakes find this ring through the calling thread's registration.
    register_active(&driver.inner);
    Ok((driver, wake))
  }

  /// Setup flags the kernel accepted.
  #[inline]
  pub fn setup_flag(&self) -> u32 {
    self.setup_flag
  }

  /// Feature bits the kernel reported.
  #[inline]
  pub fn feat_flag(&self) -> u32 {
    self.feat_flag
  }

  /// Whether the kernel advertised feature bit `bit`.
  #[cfg(any(feature = "tcp", feature = "fs"))]
  #[inline]
  pub(crate) fn has_feat(&self, bit: u32) -> bool {
    self.feat_flag & bit != 0
  }

  /// Reports whether the kernel advertises `op`.
  #[inline]
  pub fn supports_op(&self, op: u8) -> bool {
    self.probe.has(op)
  }

  /// Reports whether the ring descriptor was registered with itself.
  #[inline]
  pub fn ring_registered(&self) -> bool {
    self.inner.borrow().ring.ring_registered
  }

  /// Reports whether blocking waits can skip the iowait accounting.
  #[inline]
  pub fn no_iowait(&self) -> bool {
    self.no_iowait
  }

  /// Number of slots currently owned by an operation.
  #[inline]
  pub fn live_slot_cnt(&self) -> usize {
    self.inner.borrow().slab.live_slot_cnt()
  }

  /// Number of live slot pages.
  #[inline]
  pub fn live_page_cnt(&self) -> usize {
    self.inner.borrow().slab.live_page_cnt()
  }

  /// Cross-core `MSG_RING` wakes this loop reaped.
  #[inline]
  pub fn msg_wake_cnt(&self) -> u64 {
    self.inner.borrow().msg_wake_cnt
  }

  /// Event-descriptor wake polls this loop reaped.
  #[inline]
  pub fn event_wake_cnt(&self) -> u64 {
    self.inner.borrow().event_wake_cnt
  }

  /// Linked deadline SQEs this loop submitted to the kernel.
  #[inline]
  pub fn link_timeout_submit_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.link_timeout
  }

  /// Linked deadline CQEs this loop reaped.
  #[inline]
  pub fn link_timeout_complete_cnt(&self) -> u64 {
    self.inner.borrow().link_timeout_complete_cnt
  }

  /// Geometry this driver was built with.
  #[inline]
  pub fn cfg(&self) -> DriverCfg {
    self.inner.borrow().cfg
  }

  /// Submits one no-op operation.
  pub fn submit_nop(&self) -> IoResult<SlotKey> {
    self.submit_slot(OP_NOP, |key| Sqe::prep_nop(key.encode()))
  }

  /// Submits one readable poll on `fd`.
  pub fn submit_poll_in(&self, fd: RawFd) -> IoResult<SlotKey> {
    self.submit_slot(OP_POLL_ADD, |key| Sqe::prep_poll_in(fd, key.encode()))
  }

  /// Reserves a slot, builds its entry and pushes the entry into the ring.
  fn submit_slot(&self, kind: u8, build: impl FnOnce(SlotKey) -> Sqe) -> IoResult<SlotKey> {
    let mut inner = self.inner.borrow_mut();
    let key = inner.slab.alloc(kind, 0);
    match inner.ring.push_sqe(build(key)) {
      Ok(()) => Ok(key),
      Err(_) => {
        inner.slab.free(key);
        Err(IoError::from(io::Error::new(
          io::ErrorKind::WouldBlock,
          TXT_RING_FULL,
        )))
      }
    }
  }

  /// Takes the result of a completed operation and frees its slot.
  ///
  /// Returns `None` while the kernel has not completed the operation yet, or
  /// when `key` no longer names a live slot.
  pub fn take_slot_res(&self, key: SlotKey) -> Option<(i32, u32)> {
    let mut inner = self.inner.borrow_mut();
    let res = inner.slab.get_checked(key)?.take_result()?;
    inner.slab.free(key);
    Some(res)
  }

  /// Runs one no-op and resolves when the kernel completes it.
  ///
  /// Kept public for the workspace integration tests, which pin the entry and
  /// its cancellation behaviour on a live kernel.
  #[inline]
  pub fn nop(&self) -> impl Future<Output = IoResult<()>> + use<'_> {
    OpFuture::new(&self.inner, NopOp)
  }

  /// Waits for readable data on `fd` under an inline kernel deadline.
  ///
  /// The deadline rides on `IORING_OP_LINK_TIMEOUT` instead of a user-space
  /// timer node, so an expiry cancels the poll in the kernel and resolves as
  /// [`io::ErrorKind::TimedOut`] rather than surfacing `-ECANCELED`.
  ///
  /// Kept public for the workspace integration tests, which pin the linked
  /// deadline expiry on a live kernel.
  #[inline]
  pub fn poll_in_timeout(
    &self,
    fd: RawFd,
    dur: Duration,
  ) -> impl Future<Output = IoResult<()>> + use<'_> {
    TimedOpFuture::new(&self.inner, PollInOp::new(fd), dur)
  }

  /// Waits for `dur`, keeping `buf` alive and handing it back afterwards.
  #[inline]
  pub fn timeout_with_buf<B: IoBuf>(
    &self,
    dur: Duration,
    buf: B,
  ) -> impl Future<Output = BufResult<(), B>> + use<'_, B> {
    OpFuture::new(&self.inner, TimeoutOp::new(dur, buf))
  }

  /// Arms `dur` as a standalone deadline the caller can end early.
  ///
  /// The default wait deadline rides the extended `io_uring_enter` argument and
  /// a per-operation deadline rides `IORING_OP_LINK_TIMEOUT`; this third mode
  /// submits an independent `IORING_OP_TIMEOUT` entry for a batch wait instead.
  /// The future resolves as [`io::ErrorKind::TimedOut`] when the deadline
  /// expires and as `Ok` when the entry was removed (or already gone) through
  /// [`UringDriver::timeout_remove`]; dropping the wait queues the removal, so
  /// a batch that finished early never pays a user-space timer node.
  #[inline]
  pub fn timeout_standalone(&self, dur: Duration) -> StandaloneTimeoutWait<'_> {
    StandaloneTimeoutWait::new(&self.inner, dur)
  }

  /// Removes the armed standalone deadline named by `tag`.
  ///
  /// The removal is queued and flushed like a cancel; a kernel that reports the
  /// entry already gone (`-ENOENT`/`-EALREADY`) is the normal end of a wait
  /// that finished first, so neither surfaces as an error. A tag taken from a
  /// wait that already resolved removes nothing.
  pub fn timeout_remove(&self, tag: u64) -> IoResult<()> {
    let mut inner = self.inner.borrow_mut();
    inner.timeout_remove_li.push(tag);
    queue_timeout_remove_li(&mut inner);
    if inner.timeout_remove_li.is_empty() {
      // The queued removals fit the ring; one submit puts them and every staged
      // entry into the kernel so the deadline stops at once.
      inner.ring.submit_and_wait(0, Some(Duration::ZERO))?;
    }
    Ok(())
  }

  /// Re-arms the armed standalone deadline named by `tag` to `dur`.
  ///
  /// The new deadline rides `IORING_OP_TIMEOUT_REMOVE` with
  /// `IORING_TIMEOUT_UPDATE`; its timespec is owned by the driver until the
  /// kernel reports the tag back, exactly like a linked deadline. A kernel
  /// without the update form rejects the entry, which keeps the old deadline in
  /// force instead of cancelling the wait.
  pub fn timeout_update(&self, tag: u64, dur: Duration) -> IoResult<()> {
    let mut inner = self.inner.borrow_mut();
    let (new_tag, addr) = inner.alloc_link_ts(dur);
    if inner.ring.sq_free() == 0
      && let Err(err) = inner.ring.submit_zero_retry_eintr()
    {
      inner.free_link_ts(new_tag.tag);
      return Err(err);
    }
    if inner
      .ring
      .push_sqe(Sqe::prep_timeout_update(addr, tag, new_tag.tag))
      .is_err()
    {
      // The deadline never reached the kernel, so the driver keeps it.
      inner.free_link_ts(new_tag.tag);
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WouldBlock,
        TXT_RING_FULL,
      )));
    }
    // No request future owns this reservation: the caller re-arms a standalone
    // wait and only keeps the tag it already had. Once the entry is accepted, an
    // abandoned reservation is released by its own completion, expired or not,
    // instead of recording an expiry nobody would consume.
    //
    // The SQE already reached the ring, so a later submit error must not skip
    // this mark: the kernel may still report the entry and the slot would leak
    // without an owner.
    inner.link_ts.mark_update(new_tag.tag, new_tag.r#gen);
    inner.ring.submit_zero_retry_eintr()?;
    inner.reclaim_msg_targets();
    Ok(())
  }

  /// Flushes queued cancellations and `DEFER_TASKRUN` completions in one enter call
  /// and settles any resulting descriptor reference drops.
  #[cfg(feature = "net")]
  pub(crate) fn flush_cqe_and_settle(&self) -> IoResult<()> {
    let mut waker_li = self.waker_buf_li.take();
    let mut release_raw_li = self.release_raw_buf_li.take();
    let res = {
      let mut inner = self.inner.borrow_mut();
      queue_cancel_li(&mut inner);
      let enter_res = loop {
        match inner.ring.submit_and_get_events() {
          Ok(_) => break Ok(()),
          Err(err) if interrupted(&err) => continue,
          Err(err) => break Err(err),
        }
      };
      inner.reclaim_msg_targets();
      reap(&mut inner, &mut waker_li, &mut release_raw_li);
      enter_res
    };
    self.settle_turn(waker_li, release_raw_li);
    res
  }

  /// Runs the wakers and releases deferred tokens outside the cell borrow,
  /// then recycles both emptied scratch buffers for the next turn.
  fn settle_turn(&self, mut waker_li: Vec<Waker>, mut release_raw_li: Vec<Box<dyn Any>>) {
    #[cfg(feature = "net")]
    drain_pending_fd_release();
    #[cfg(any(feature = "net", feature = "fs"))]
    drain_pending_fixed_release();
    #[cfg(any(feature = "tcp", feature = "uds"))]
    drain_parked_waker_li();
    // Drop deferred orphan futures before scanning detach waiters so `ref_cnt` drops to 1 first.
    release_raw_li.clear();
    #[cfg(feature = "net")]
    if let Ok(mut inner) = self.inner.try_borrow_mut()
      && !inner.detach_wait_li.is_empty()
    {
      inner.drain_ready_detach_wakers(&mut waker_li);
    }
    wake_task_li(&mut waker_li);
    let prev_waker = self.waker_buf_li.take();
    let waker = if prev_waker.capacity() > waker_li.capacity() {
      prev_waker
    } else {
      waker_li
    };
    self.waker_buf_dirty.set(waker.capacity() > SCRATCH_KEEP);
    self.waker_buf_li.set(waker);
    let prev_raw = self.release_raw_buf_li.take();
    let raw = if prev_raw.capacity() > release_raw_li.capacity() {
      prev_raw
    } else {
      release_raw_li
    };
    self.release_raw_dirty.set(raw.capacity() > SCRATCH_KEEP);
    self.release_raw_buf_li.set(raw);
  }
}
