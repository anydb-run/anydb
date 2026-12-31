#![cfg(target_os = "windows")]

//! Private completion port, batch harvest and inline-overlapped slot loop.
//!
//! One loop owns one completion port created with `Concurrency = 1`. Every
//! operation reserves a 64 B slot of the paged slab and overlays its first
//! 32 B with the `OVERLAPPED` the kernel fills, so the address the kernel hands
//! back *is* the slot address. A completion resolves that address through the
//! page-address cache of the slab, which turns a foreign or stale address into
//! a clean rejection instead of a dereference. A turn harvests up to
//! [`HARVEST_CAP`] completions in one `GetQueuedCompletionStatusEx` call, which
//! turns a burst of finished operations into a single kernel round trip.
//!
//! The loop is reference counted because it must stay on its core thread;
//! only clones of [`WinWake`] cross a thread boundary.

#[cfg(feature = "fs")]
use std::cell::Cell;
use std::{
  any::Any,
  cell::RefCell,
  io,
  mem::{self, MaybeUninit, align_of, size_of, take},
  os::windows::io::{FromRawHandle, OwnedHandle},
  pin::Pin,
  ptr::{self, NonNull},
  rc::{Rc, Weak},
  slice::from_raw_parts,
  sync::atomic::{AtomicU64, Ordering},
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_slab::{
  CompleteAction, InFlightSlot, Page, PagedSlab, SLOT_PER_PAGE, SlotKey, SlotState, WeakHookList,
};
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
use hio_trait::BufResult;
use hio_trait::{
  AuxDrain, Cap, DriverCfg, IoDriver, IoError, IoResult, Platform, PollMode, ReactorKind,
  ReclaimHook, SignalSet, Topology,
};
use ihash::{HashMap, HashMapExt};
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
use windows_sys::Win32::Foundation::ERROR_IO_PENDING;
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
use windows_sys::Win32::System::IO::CancelIoEx;
use windows_sys::Win32::{
  Foundation::{
    ERROR_CANCELLED, ERROR_GEN_FAILURE, ERROR_INVALID_HANDLE, ERROR_MR_MID_NOT_FOUND,
    ERROR_OPERATION_ABORTED, HANDLE, INVALID_HANDLE_VALUE, NTSTATUS, RtlNtStatusToDosError,
    WAIT_TIMEOUT,
  },
  System::{
    IO::{
      CreateIoCompletionPort, GetQueuedCompletionStatusEx, OVERLAPPED, OVERLAPPED_ENTRY,
      PostQueuedCompletionStatus,
    },
    Threading::INFINITE,
  },
};

#[cfg(feature = "fs")]
use crate::ioring::{IORING_CANCEL_USER_DATA, IoRingBridge, hresult_to_win32, queue_limit};
#[cfg(feature = "fs")]
use crate::key::IORING_KEY;
#[cfg(feature = "watch")]
use crate::key::{MOUNT_NOTIFY_KEY, WAIT_PACKET_KEY};
#[cfg(feature = "watch")]
use crate::mount::MountState;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::net::WsaExtCache;
#[cfg(any(feature = "fs", feature = "watch"))]
use crate::offload::Offload;
#[cfg(feature = "signal")]
use crate::signal::{SignalState, WIN_SUPPORTED};
#[cfg(feature = "watch")]
use crate::watch::{WaitPacketTable, drain_defer_wait};
use crate::{
  key::{SLOT_COMPLETION_KEY, WAKE_KEY},
  topo::{WinTopo, apply_worker_qos, low_power, mono_now_ns, set_normal_priority},
  wake::WinWake,
};

mod future;
mod harvest;
mod pump;
mod slot;
#[cfg(feature = "tcp")]
pub(crate) use slot::{abandon_slot_in, poll_slot_in};
mod table;

use future::{NopBufFuture, NopFuture};
use table::{OrphanTable, PageAddrTable};

/// Completions one harvest call asks the kernel for.
///
/// A full batch costs one system call, and the next call picks up whatever did
/// not fit, so the loop never allocates a completion buffer on the heap.
pub(crate) const HARVEST_CAP: usize = 256;

/// Bytes the slot context offers to a kernel overlay.
const OVERLAY_SIZE: usize = 32;

/// Alignment the slot context guarantees to a kernel overlay.
const OVERLAY_ALIGN: usize = 8;

/// Bytes in one in-flight slot.
const SLOT_SIZE: usize = 64;

/// Alignment of every in-flight slot.
const SLOT_ALIGN: usize = 64;

/// Bytes in one slab page holding the in-flight slots.
const PAGE_SIZE: usize = 4096;

/// A page base maps a completion address back to its slot, so the page geometry
/// of the slab and the mask used here must be the same.
const _: () = assert!(PAGE_SIZE == SLOT_PER_PAGE * SLOT_SIZE);
// The mask below only separates pages when every page is page aligned.
const _: () = assert!(align_of::<Page>() == PAGE_SIZE);

/// Auxiliary buffers a loop keeps between turns before it releases them.
const IDLE_AUX_CAP: usize = 64;

/// Longest the driver drop waits for cancelled operations to report back.
const ORPHAN_DRAIN_BOUND: Duration = Duration::from_secs(2);

/// Loops whose teardown had to leak kernel-owned state.
///
/// The counter is process-wide because the loop that incremented it is gone by
/// the time a caller reads it.
static TEARDOWN_LEAK_CNT: AtomicU64 = AtomicU64::new(0);

/// Number of loops whose teardown deliberately leaked kernel-owned state.
///
/// The leak happens at most once per loop, only when a bounded drain still finds
/// an operation the kernel refused to cancel: its slot pages and payloads stay
/// mapped for the life of the process instead of being freed under a request that
/// may still write through them. Every normal teardown leaves the counter
/// untouched, so a non-zero value names a kernel that lost a cancellation.
#[cfg(feature = "test-support")]
#[inline]
pub fn teardown_leak_cnt() -> u64 {
  TEARDOWN_LEAK_CNT.load(Ordering::Relaxed)
}

/// Reports whether a completion status names a cancelled operation.
///
/// `ERROR_OPERATION_ABORTED` (995) is what `CancelIoEx` reports, and both it
/// and `ERROR_CANCELLED` (1223) are also what the kernel reports for an
/// operation whose handle was closed under it. The only cancellation this
/// backend issues belongs to an abandoned future, whose completion is
/// discarded, so a waiter that observes either status lost its handle and
/// answers with [`IoError::closed`] like the Linux backend answers `EBADF`.
/// std reads 995 as `TimedOut`, which would hide a dead handle behind a
/// timeout, and 1223 as `Uncategorized`.
#[inline]
pub(crate) const fn cancelled_status(code: u32) -> bool {
  matches!(code, ERROR_OPERATION_ABORTED | ERROR_CANCELLED)
}

/// Signal kinds this backend promises, or none when the signal layer is absent.
#[cfg(feature = "signal")]
const SIGNAL_CAP: SignalSet = WIN_SUPPORTED;
#[cfg(not(feature = "signal"))]
const SIGNAL_CAP: SignalSet = SignalSet::EMPTY;

// The kernel writes an `OVERLAPPED` through the slot pointer, so the inline
// context must hold one whole record without overrunning the slot.
const _: () = assert!(
  size_of::<OVERLAPPED>() <= OVERLAY_SIZE,
  "the slot context must hold a whole OVERLAPPED",
);
const _: () = assert!(
  align_of::<OVERLAPPED>() <= OVERLAY_ALIGN,
  "the slot context must align an OVERLAPPED",
);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(
  size_of::<OVERLAPPED>() == OVERLAY_SIZE,
  "a 64-bit OVERLAPPED must fill the slot context exactly",
);
const _: () = assert!(
  size_of::<InFlightSlot>() == SLOT_SIZE,
  "an in-flight slot must stay one cache line",
);
const _: () = assert!(
  align_of::<InFlightSlot>() == SLOT_ALIGN,
  "an in-flight slot must be cache-line aligned",
);

/// Address of the inline `OVERLAPPED` of `slot`.
///
/// `raw_ctx_ptr` is the slot's own projection of the context at offset zero,
/// but its byte-array view carries no alignment. Re-deriving that address
/// through the slot pointer keeps the slot's 64-byte alignment and allocation
/// provenance, so the narrowing cast to `OVERLAPPED` stays sound.
#[inline]
fn overlay_ptr(slot: NonNull<InFlightSlot>) -> *mut OVERLAPPED {
  let ctx_addr = InFlightSlot::raw_ctx_ptr(slot).addr();
  slot.as_ptr().with_addr(ctx_addr).cast::<OVERLAPPED>()
}

/// Windows backend selected by the runtime assembly.
pub struct WinPlatform;

impl Platform for WinPlatform {
  type Topo = WinTopo;
  type Wake = WinWake;
  type Driver = WinDriver;

  fn probe_topo() -> IoResult<WinTopo> {
    WinTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<(Rc<WinDriver>, WinWake)> {
    WinDriver::new(cfg)
  }
}

/// Kernel operation an abandoned slot still has to cancel.
#[derive(Clone, Copy)]
pub(crate) enum CancelTarget {
  /// No kernel operation references the slot.
  None,
  /// A completion-port operation overlays the slot of this handle.
  #[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
  Overlapped(HANDLE),
  /// A ring operation of this file handle is pending on the slot.
  #[cfg(feature = "fs")]
  IoRing(HANDLE),
}

/// State of one submitted overlapped operation.
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
pub(crate) enum OvState {
  /// The kernel owns the slot until the port reports the completion.
  Pending(SlotKey),
  /// The operation finished before the future was polled.
  Ready(IoResult<usize>),
}

/// Payload of one overlapped operation.
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
struct OvInner<P: 'static> {
  /// Submission state of this operation.
  state: OvState,
  /// Value the kernel may still reference until the completion arrives.
  payload: P,
}

/// Future of one submitted overlapped operation.
///
/// The payload travels with the future and, when the future is dropped before
/// the completion, with the orphan entry that the loop releases afterwards.
/// That keeps the buffer and every table the kernel was given alive across a
/// cancellation. The cancellation target names the kernel object the pending
/// operation belongs to, so a socket handle cancels through the completion port
/// and a file handle cancels through the ring that carries its operation.
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
pub(crate) struct OverlappedFuture<'a, P: 'static> {
  /// Loop that owns the slot and the port.
  driver: &'a WinDriver,
  /// Kernel operation a drop has to cancel.
  cancel: CancelTarget,
  /// State and payload, or `None` once the outcome was handed back.
  inner: Option<OvInner<P>>,
}

#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
impl<'a, P: 'static> OverlappedFuture<'a, P> {
  /// Wraps one submitted operation.
  #[inline]
  pub(crate) fn new(
    driver: &'a WinDriver,
    cancel: CancelTarget,
    state: OvState,
    payload: P,
  ) -> Self {
    Self {
      driver,
      cancel,
      inner: Some(OvInner { state, payload }),
    }
  }
}

// The future never pins the payload: a payload that is moved out is never used
// again, so the whole future may move even after it was pinned.
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
impl<P: 'static> Unpin for OverlappedFuture<'_, P> {}

#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
impl<P: 'static> Future for OverlappedFuture<'_, P> {
  type Output = BufResult<usize, P>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let Some(inner) = this.inner.take() else {
      // The payload was already returned on completion; stay safely pending on re-poll.
      return Poll::Pending;
    };
    match inner.state {
      OvState::Pending(key) => match this.driver.poll_slot(key, cx) {
        Poll::Ready(res) => Poll::Ready((res, inner.payload)),
        Poll::Pending => {
          this.inner = Some(inner);
          Poll::Pending
        }
      },
      OvState::Ready(res) => Poll::Ready((res, inner.payload)),
    }
  }
}

#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
impl<P: 'static> Drop for OverlappedFuture<'_, P> {
  fn drop(&mut self) {
    let Some(inner) = self.inner.take() else {
      return;
    };
    let OvState::Pending(key) = inner.state else {
      return;
    };
    // The kernel may still reference the inline overlay and the payload, so
    // both travel to the completion that releases them.
    self.driver.abandon_slot(key, self.cancel, inner.payload);
  }
}

/// Builds the state of one submitted operation from the raw submission result.
///
/// An inline success on a skip-mode handle frees its slot immediately: the
/// kernel will never post a record for it. Every other inline success keeps the
/// slot, because the completion port still receives the record, and a call that
/// failed for a reason other than "pending" frees the slot and reports the raw
/// error; a socket layer translates that error before calling here, which keeps
/// this module independent of Winsock.
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
pub(crate) fn submit_ov_state(
  driver: &WinDriver,
  key: SlotKey,
  outcome: IoResult<usize>,
  skip_iocp: bool,
) -> OvState {
  match outcome {
    Ok(byte_cnt) if skip_iocp => {
      driver.free_slot(key);
      OvState::Ready(Ok(byte_cnt))
    }
    Ok(_) => OvState::Pending(key),
    Err(err) if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) => OvState::Pending(key),
    Err(err) => {
      driver.free_slot(key);
      OvState::Ready(Err(err))
    }
  }
}

/// Converts the `NTSTATUS` a completion port wrote into a Win32 error code.
///
/// A non-negative status is success. The converter returns zero for statuses
/// it cannot map, which downstream would read as success, so those and the
/// "message id not found" placeholder collapse to [`ERROR_GEN_FAILURE`].
#[inline]
pub(crate) fn ntstatus_to_win32(status: NTSTATUS) -> i32 {
  if status >= 0 {
    return 0;
  }
  // SAFETY: `status` is a kernel-written NTSTATUS, the value the documented
  // conversion accepts.
  match unsafe { RtlNtStatusToDosError(status) } {
    0 | ERROR_MR_MID_NOT_FOUND => ERROR_GEN_FAILURE as i32,
    code => code as i32,
  }
}

/// State owned by the loop thread.
pub(crate) struct DriverInner {
  /// Worker that offloads blocking file calls, created by the file layer.
  ///
  /// It precedes the ring and the wake handle so it drops first: closing the
  /// job queue wakes the worker before the ring and the completion port it
  /// reports to are torn down, without joining a parked thread.
  #[cfg(any(feature = "fs", feature = "watch"))]
  pub(crate) offload: Option<Rc<Offload>>,
  /// Ring bound to this port once the file layer probes for one.
  ///
  /// Both ring fields precede `wake` so they drop first: the bridge tears its
  /// ring down while `WinWake` still owns the completion port handle it is
  /// bound to, instead of running after that handle has closed.
  #[cfg(feature = "fs")]
  pub(crate) ioring: Option<IoRingBridge>,
  /// The ring was probed, so a missing ring is not retried.
  #[cfg(feature = "fs")]
  pub(crate) ioring_probed: bool,
  /// Drain or re-arm failure the next submission must report.
  ///
  /// A harvest cannot return an error to its caller, so it stores the first
  /// failure here instead of dropping it silently; the next turn surfaces it
  /// while the ring retries its association.
  #[cfg(feature = "fs")]
  pub(crate) ioring_err: Option<IoError>,
  /// Wait-completion-packet associations owned by this loop.
  ///
  /// It precedes `wake` so an orphaned packet closes while the completion port
  /// it reports to is still open.
  #[cfg(feature = "watch")]
  pub(crate) wait_table: WaitPacketTable,
  /// Mount watch table and its volume notification registration.
  ///
  /// It precedes `wake` so `CM_Unregister_Notification` waits for any running
  /// callback before the completion port handle closes.
  #[cfg(feature = "watch")]
  pub(crate) mount: MountState,
  /// Wake handle registered on this loop's completion port.
  pub(crate) wake: WinWake,
  /// Console-control subscriptions and their pending deliveries.
  #[cfg(feature = "signal")]
  pub(crate) signal: SignalState,
  /// Ring geometry chosen when the loop was created.
  pub(crate) cfg: DriverCfg,
  /// Whether a fast file open has already armed the inline path.
  ///
  /// The loop starts with every open on the offload worker, so it never runs a
  /// lookup that could wait on a redirector timeout on its own thread.
  #[cfg(feature = "fs")]
  pub(crate) open_inline_armed: Cell<bool>,
  /// Whether a file open runs on the loop thread instead of the offload worker.
  ///
  /// The inline path is retired for the rest of the loop's life once a few
  /// consecutive opens stay slow, which is what a network share looks like.
  #[cfg(feature = "fs")]
  pub(crate) open_inline_off: Cell<bool>,
  /// Consecutive slow inline opens seen by this loop.
  #[cfg(feature = "fs")]
  pub(crate) open_slow_streak: Cell<u32>,
  /// In-flight slots, each addressable by the kernel through its own overlay.
  pub(crate) slab: PagedSlab,
  /// Abandoned futures waiting for the completion that releases them.
  orphan: OrphanTable,
  /// Page base address per page index; zero when the entry holds no page.
  page_addr_li: Vec<usize>,
  /// Page base address back to the page index that owns it.
  page_addr: PageAddrTable,
  /// Wake records this loop has harvested.
  wake_event_cnt: u64,
  /// Idle drains of pools owned by this loop.
  ///
  /// The list keeps the upgraded scratch buffer between turns, so a steady turn
  /// neither allocates nor re-registers a live hook.
  aux_drain: WeakHookList<dyn AuxDrain>,
  /// Idle reclaim hooks owned by this loop.
  pub(crate) reclaim_hook: WeakHookList<dyn ReclaimHook>,
  /// Scratch waker queue kept between harvests to avoid per-turn allocations.
  waker_buf: Vec<Waker>,
  /// Scratch orphan payload queue kept between harvests to avoid allocations.
  dropped_buf: Vec<Box<dyn Any>>,
  /// Slots this loop allocated so far, counted only by tests.
  #[cfg(feature = "test-support")]
  pub(crate) alloc_slot_cnt: u64,
  /// Cached Winsock extension function pointers.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  pub(crate) wsa_ext: WsaExtCache,
}

/// Event loop driver backed by a private completion port.
pub struct WinDriver {
  /// Port, slots and wake handle of this loop.
  inner: Rc<RefCell<DriverInner>>,
}

/// Rewrites a requested configuration into the one this backend can honour.
///
/// A completion port has no in-kernel submission-polling thread and no I/O
/// polling queue, and Windows offers no NAPI registration, so those requests
/// fall back to interrupt waits with NAPI off. Battery or battery-saver mode
/// also forces interrupt waits, and the queue hints are clamped to the limits
/// the installed kernel reports for its `IoRing`.
fn effective_cfg(cfg: &DriverCfg, low_power: bool) -> DriverCfg {
  let mut eff = *cfg;
  if matches!(eff.poll_mode, PollMode::SqPoll { .. } | PollMode::IoPoll) {
    eff.poll_mode = PollMode::Interrupt;
  }
  if low_power {
    eff.poll_mode = PollMode::Interrupt;
  }
  eff.napi = false;
  eff.net_busy_poll_us = 0;
  #[cfg(feature = "fs")]
  if let Some((max_sq, max_cq)) = queue_limit() {
    eff.sq_cap = eff.sq_cap.min(max_sq).min(max_cq);
    eff.cq_mult = eff.cq_mult.min(max_cq / eff.sq_cap);
  }
  eff
}

impl WinDriver {
  /// Creates a driver and a matching wake handle.
  ///
  /// The port is private to this loop and admits one concurrent thread, so the
  /// kernel never hands a completion of this driver to another worker. The
  /// calling thread is moved to the normal priority class, because the loop
  /// must not outrank the workers it starts.
  pub fn new(cfg: &DriverCfg) -> IoResult<(Rc<Self>, WinWake)> {
    cfg
      .validate()
      .map_err(|_| IoError::invalid_input("invalid driver configuration"))?;
    // The loop keeps the normal priority class so it never outranks a worker
    // the system already throttled; a denied change leaves the inherited class.
    let _ = set_normal_priority();
    // One power probe decides both the wait policy and the worker policy, so a
    // loop never consults the power status twice for two different answers.
    let low_power = low_power();
    let cfg = effective_cfg(cfg, low_power);
    // SAFETY: `INVALID_HANDLE_VALUE` asks for a fresh, unassociated port, and
    // the returned handle is a new kernel object this function then owns.
    let port = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, ptr::null_mut(), 0, 1) };
    if port.is_null() {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    // SAFETY: `port` is a fresh handle owned by this function, and every later
    // error path releases it through the `OwnedHandle`.
    let iocp = unsafe { OwnedHandle::from_raw_handle(port) };
    let wake = WinWake::new(iocp);
    let inner = DriverInner {
      #[cfg(any(feature = "fs", feature = "watch"))]
      offload: None,
      #[cfg(feature = "fs")]
      ioring: None,
      #[cfg(feature = "fs")]
      ioring_probed: false,
      #[cfg(feature = "fs")]
      ioring_err: None,
      #[cfg(feature = "watch")]
      wait_table: WaitPacketTable::new(),
      #[cfg(feature = "watch")]
      mount: MountState::new(),
      wake: wake.clone(),
      #[cfg(feature = "signal")]
      signal: SignalState::new(wake.clone()),
      cfg,
      #[cfg(feature = "fs")]
      open_inline_armed: Cell::new(false),
      #[cfg(feature = "fs")]
      open_inline_off: Cell::new(false),
      #[cfg(feature = "fs")]
      open_slow_streak: Cell::new(0),
      slab: PagedSlab::with_min_keep_page(0),
      orphan: OrphanTable::new(),
      page_addr_li: Vec::new(),
      page_addr: PageAddrTable::new(),
      wake_event_cnt: 0,
      aux_drain: WeakHookList::new(),
      reclaim_hook: WeakHookList::new(),
      waker_buf: Vec::new(),
      dropped_buf: Vec::new(),
      #[cfg(feature = "test-support")]
      alloc_slot_cnt: 0,
      #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
      wsa_ext: WsaExtCache::default(),
    };
    let driver = Rc::new(Self {
      inner: Rc::new(RefCell::new(inner)),
    });
    Ok((driver, wake))
  }

  /// Effective ring geometry and wait policy of this loop.
  ///
  /// The value follows what the backend can honour rather than the request:
  /// unsupported polling modes are already rewritten and queue hints are
  /// clamped to the installed kernel.
  #[inline]
  pub fn cfg(&self) -> DriverCfg {
    self.inner.borrow().cfg
  }

  /// Initializes the calling thread as a blocking worker of this process.
  ///
  /// A balanced, latency or throughput loop keeps its blocking workers on the
  /// same core class as the event loop, so this only installs the thread's
  /// normal priority there. A low-power process opts the worker into EcoQoS,
  /// which is what keeps background work off the performance cores; a policy
  /// that rejects the request leaves the thread as it was.
  pub fn init_blocking_thread() {
    let _ = set_normal_priority();
    let _ = apply_worker_qos();
  }

  /// Raw completion port handle this loop harvests.
  #[inline]
  pub fn iocp_raw(&self) -> HANDLE {
    self.inner.borrow().wake.iocp_raw()
  }

  /// Shared loop state a network, file, watch or signal layer reads and updates.
  #[cfg(any(feature = "net", feature = "fs", feature = "signal", feature = "watch"))]
  #[inline]
  pub(crate) fn inner(&self) -> &Rc<RefCell<DriverInner>> {
    &self.inner
  }

  /// Registers an idle reclaim hook owned by this loop.
  pub fn register_reclaim(&self, hook: Weak<dyn ReclaimHook>) {
    self.inner.borrow_mut().reclaim_hook.register(hook);
  }

  /// Winsock extension queries this loop has made.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn wsa_ext_query_cnt(&self) -> u64 {
    self.inner.borrow().wsa_ext.query_cnt()
  }

  /// Binds `handle` to this loop's port so its completions arrive here.
  #[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
  pub(crate) fn associate_handle(&self, handle: HANDLE, key: usize) -> IoResult<()> {
    // SAFETY: `handle` is a live socket the caller owns, the port is live, and
    // the completion key is an integer-shaped context with no provenance.
    let res = unsafe { CreateIoCompletionPort(handle, self.iocp_raw(), key, 0) };
    if res.is_null() {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    Ok(())
  }

  /// Wake records this loop has reaped.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn wake_event_cnt(&self) -> u64 {
    self.inner.borrow().wake_event_cnt
  }

  /// Slots this loop has allocated so far.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn alloc_slot_cnt(&self) -> u64 {
    self.inner.borrow().alloc_slot_cnt
  }

  /// Slots currently owned by an operation.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn live_slot_cnt(&self) -> usize {
    self.inner.borrow().slab.live_slot_cnt()
  }

  /// Pages currently allocated by the slot table.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn live_page_cnt(&self) -> usize {
    self.inner.borrow().slab.live_page_cnt()
  }

  /// Abandoned futures still waiting for their completion.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn orphan_cnt(&self) -> usize {
    self.inner.borrow().orphan.len()
  }

  /// Registers an idle drain owned by this loop.
  pub fn register_aux_drain(&self, hook: Weak<dyn AuxDrain>) {
    self.inner.borrow_mut().aux_drain.register(hook);
  }
}

/// Milliseconds `GetQueuedCompletionStatusEx` should wait.
///
/// A non-blocking turn passes zero, a blocking turn without a timeout waits
/// forever, and any other timeout is rounded up to the next millisecond so that
/// a sub-millisecond wait still sleeps, then clamped below `INFINITE` because a
/// caller timeout of `Duration::MAX` must not be mistaken for a signal.
fn wait_ms(timeout: Option<Duration>, block: bool) -> u32 {
  if !block {
    return 0;
  }
  let Some(dur) = timeout else {
    return INFINITE;
  };
  let ms = dur.as_nanos().div_ceil(1_000_000).max(1);
  ms.min(u128::from(INFINITE - 1)) as u32
}
