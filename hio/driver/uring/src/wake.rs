#![cfg(target_os = "linux")]

//! Cross-thread and cross-core wake handle for one Linux loop.
//!
//! A wake usually comes from a plain operating-system thread that owns no
//! `io_uring` ring, so the always-available path writes one `eventfd` counter
//! that the target loop polls with a multishot entry. When the wake instead
//! originates on another core of this backend, the calling thread already owns
//! a driver, so [`UringWake::wake_from_core`] can post a completion straight
//! into the target ring through `IORING_OP_MSG_RING` and skip the descriptor.
//!
//! Edge coalescing is owned solely by the outer `CoreState` (`SleepGate`), so
//! this handle keeps only a cold `closed` latch and delivers straight to the
//! kernel without a second atomic state machine.

use std::{
  cell::RefCell,
  os::fd::{AsRawFd, OwnedFd, RawFd},
  ptr::eq,
  rc::{Rc, Weak},
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

pub(crate) use hio_linux_sys::eventfd::drain_event_fd;
use hio_linux_sys::eventfd::{new_event_fd, signal_event_fd};
use hio_slab::IN_FLIGHT_GEN_MAX;
use hio_trait::{CoreId, IoError, IoResult, RemoteWake};

#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::accept::UDATA_ACCEPT_MAX;
use crate::uring::{DriverInner, abi::Sqe};

/// Completion identifier of the internal multishot wake poll.
pub(crate) const UDATA_WAKE_POLL: u64 = 1;
/// Completion identifier of an internal cancel entry.
pub(crate) const UDATA_CANCEL: u64 = 2;
/// Completion identifier a `MSG_RING` message posts on the target ring.
pub(crate) const UDATA_MSG_RING_DST: u64 = 3;
/// Completion identifier a `MSG_RING` message reports on the source ring.
pub(crate) const UDATA_MSG_RING_SRC: u64 = 4;
/// First completion identifier of a linked deadline entry.
///
/// Slot keys pack a generation at or above bit 32, the accept range tops out at
/// `u32::MAX` and the multishot receive range starts at bit 63, so this range
/// between them never names any other live request.
pub(crate) const UDATA_LINK_BASE: u64 = 1 << 62;
/// Highest completion identifier of a linked deadline entry.
pub(crate) const UDATA_LINK_MAX: u64 = (1 << 63) - 1;

/// First completion identifier a multishot receive entry may carry.
///
/// A receive-table key packs a generation capped at [`IN_FLIGHT_GEN_MAX`] above
/// bit 32, so setting the top bit keeps every receive identifier in the top
/// quarter of the tag space, above the slot, accept and linked-deadline ranges.
#[cfg(feature = "tcp")]
pub(crate) const UDATA_RECV_BASE: u64 = 1 << 63;

/// First completion identifier a multishot `recvmsg` entry may carry.
///
/// A stream-receive identifier packs its generation below bit 62, so the top
/// quarter of the identifier space stays free for the datagram pump, which
/// keeps the two multishot dispatches one range test apart.
#[cfg(all(feature = "udp", feature = "tcp"))]
pub(crate) const UDATA_RECVMSG_BASE: u64 = UDATA_RECV_BASE | UDATA_LINK_BASE;

/// Highest completion identifier a multishot receive entry may carry.
///
/// The `recvmsg` range starts at [`UDATA_RECVMSG_BASE`], so this range ends one
/// below it; the in-flight generation cap keeps a key below bit 62, so no
/// stream receive identifier can ever reach the end.
#[cfg(feature = "tcp")]
pub(crate) const UDATA_RECV_MAX: u64 = UDATA_RECV_BASE | (UDATA_LINK_BASE - 1);

// Disjointness of the completion-tag space: a slot key packs `gen << 32 | idx`
// and every in-flight table caps its generation at `IN_FLIGHT_GEN_MAX`, so the
// highest key a slot can encode stays below the linked-deadline range and no
// internal range can swallow a user completion. The accept and receive ranges
// sit on either side of the deadline range, so every reap dispatch is one
// ordered comparison per range.
const _: () = assert!(
  ((IN_FLIGHT_GEN_MAX as u64) << u32::BITS) | (u32::MAX as u64) < UDATA_LINK_BASE,
  "slot keys must stay below the internal completion-tag ranges",
);
#[cfg(any(feature = "tcp", feature = "uds"))]
const _: () = assert!(
  UDATA_ACCEPT_MAX < (1 << 32),
  "the accept range must stay below any packed slot key",
);
#[cfg(feature = "tcp")]
const _: () = assert!(
  UDATA_LINK_MAX < UDATA_RECV_BASE,
  "the deadline range must stay below the multishot receive range",
);
#[cfg(feature = "tcp")]
const _: () = assert!(
  UDATA_RECV_BASE | ((IN_FLIGHT_GEN_MAX as u64) << u32::BITS) | (u32::MAX as u64) <= UDATA_RECV_MAX,
  "a receive key must stay inside the multishot receive range",
);
#[cfg(all(feature = "udp", feature = "tcp"))]
const _: () = assert!(
  UDATA_RECV_MAX < UDATA_RECVMSG_BASE,
  "the stream receive range must stay below the datagram receive range",
);
#[cfg(feature = "tcp")]
const _: () = assert!((UDATA_RECV_BASE | UDATA_LINK_BASE) == 0xC000_0000_0000_0000);

/// State shared by every clone of one wake handle.
pub(crate) struct WakeInner {
  /// Cold lifecycle flag raised once the owning loop tears down.
  closed: AtomicBool,
  /// Counter the loop polls and the external path raises.
  pub(crate) event_fd: OwnedFd,
  /// Ring descriptor `MSG_RING` addresses from another core.
  pub(crate) ring_fd: OwnedFd,
  /// Whether this kernel can deliver a cross-ring message.
  pub(crate) msg_ring_ok: bool,
}

impl WakeInner {
  /// Creates the counter beside an already open ring descriptor.
  pub(crate) fn new(ring_fd: OwnedFd, msg_ring_ok: bool) -> IoResult<Self> {
    Ok(Self {
      closed: AtomicBool::new(false),
      event_fd: new_event_fd()?,
      ring_fd,
      msg_ring_ok,
    })
  }

  /// Descriptor the loop polls.
  #[inline]
  pub(crate) fn event_fd(&self) -> RawFd {
    self.event_fd.as_raw_fd()
  }

  /// Whether the owning loop has already closed.
  #[inline]
  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

/// Handle that interrupts one Linux loop from any thread or another core.
#[derive(Clone)]
pub struct UringWake {
  /// State shared across every clone.
  pub(crate) inner: Arc<WakeInner>,
}

impl UringWake {
  /// Wraps the state a ring already built.
  #[inline]
  pub(crate) fn from_inner(inner: Arc<WakeInner>) -> Self {
    Self { inner }
  }

  /// Marks the owning loop as gone so later wakes become no-ops.
  #[inline]
  pub(crate) fn close(&self) {
    self.inner.closed.store(true, Ordering::Release);
  }

  /// Descriptor the loop polls.
  #[inline]
  pub(crate) fn event_fd(&self) -> RawFd {
    self.inner.event_fd()
  }
}

impl RemoteWake for UringWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    if self.inner.is_closed() {
      return Ok(());
    }
    signal_event_fd(self.inner.event_fd())
  }

  fn wake_from_core(&self, _src_core: CoreId) -> IoResult<()> {
    if self.inner.is_closed() {
      return Ok(());
    }
    // Once `OP_MSG_RING` is pushed into the source ring, never fall back to
    // the event descriptor: doing so would double-wake the target.
    match try_msg_ring(&self.inner) {
      MsgRingRes::Queued => Ok(()),
      MsgRingRes::Fallback => signal_event_fd(self.inner.event_fd()),
      MsgRingRes::ErrBeforePush(err) | MsgRingRes::ErrAfterPush(err) => Err(err),
    }
  }
}

// Driver currently owned by the calling thread, if any.
thread_local! {
  static ACTIVE_RING: RefCell<Option<Weak<RefCell<DriverInner>>>> = const { RefCell::new(None) };
}

/// Records the driver the calling thread just created.
pub(crate) fn register_active(driver: &Rc<RefCell<DriverInner>>) {
  ACTIVE_RING.with(|slot| *slot.borrow_mut() = Some(Rc::downgrade(driver)));
}

/// Clears the record when it still names `driver`.
pub(crate) fn clear_active(driver: &Rc<RefCell<DriverInner>>) {
  // The driver may drop during thread teardown after the TLS slot is gone.
  let _ = ACTIVE_RING.try_with(|slot| {
    let mut slot = slot.borrow_mut();
    let mine = slot
      .as_ref()
      .is_some_and(|weak| eq(weak.as_ptr(), Rc::as_ptr(driver)));
    if mine {
      *slot = None;
    }
  });
}

/// Outcome of attempting to post one `OP_MSG_RING` wake from the calling core.
enum MsgRingRes {
  /// The entry was pushed (and submitted or published for `SQPOLL`).
  Queued,
  /// The message path could not accept the entry before pushing; use `eventfd`.
  Fallback,
  /// A fatal source-ring error happened before pushing the message entry.
  ErrBeforePush(IoError),
  /// A fatal source-ring error happened after pushing; never fall back to `eventfd`.
  ErrAfterPush(IoError),
}

/// Posts one message into `target` through the calling thread's own ring.
///
/// Only returns [`MsgRingRes::Fallback`] when the calling thread owns no other
/// driver, either side lacks `OP_MSG_RING`, or the entry could not be pushed.
/// Once `push_sqe` succeeds, `SQPOLL` rings only publish `sq_tail` (entering
/// solely when `IORING_SQ_NEED_WAKEUP` is set) while non-`SQPOLL` rings submit
/// immediately (retrying `EINTR` only) to avoid cross-core wait deadlocks.
/// Any still-unconsumed message target stays retained in
/// `DriverInner::pending_msg_target_li` so `target.ring_fd` cannot close or be
/// reused before the kernel consumes the SQE.
fn try_msg_ring(target: &Arc<WakeInner>) -> MsgRingRes {
  ACTIVE_RING.with(|slot| {
    let Some(source) = slot.borrow().as_ref().and_then(Weak::upgrade) else {
      return MsgRingRes::Fallback;
    };
    let Ok(mut inner) = source.try_borrow_mut() else {
      return MsgRingRes::Fallback;
    };
    let source_inner = inner.ring.wake_inner();
    // The same ring cannot message itself, and both kernels must support the
    // operation for the fast path to be worth trying.
    if eq(Arc::as_ptr(source_inner), Arc::as_ptr(target))
      || !source_inner.msg_ring_ok
      || !target.msg_ring_ok
    {
      return MsgRingRes::Fallback;
    }
    inner.reclaim_msg_targets();
    if inner.ring.sq_free() == 0 {
      // Make room without blocking; only a pre-push ring error aborts before
      // falling back, while a still-full healthy ring uses the event descriptor.
      let make_room = if inner.ring.is_sqpoll() {
        inner.ring.publish_sq_for_sqpoll()
      } else {
        inner.ring.submit_zero_retry_eintr().map(|_| ())
      };
      if let Err(err) = make_room {
        return MsgRingRes::ErrBeforePush(err);
      }
      inner.reclaim_msg_targets();
    }
    if inner.ring.sq_free() == 0 {
      return MsgRingRes::Fallback;
    }
    let sqe = Sqe::prep_msg_ring(
      target.ring_fd.as_raw_fd(),
      UDATA_MSG_RING_DST,
      UDATA_MSG_RING_SRC,
      inner.ring.cqe_skip(),
    );
    if inner.ring.push_sqe(sqe).is_err() {
      return MsgRingRes::Fallback;
    }
    // From this point on the entry lives in the source ring; never write
    // `eventfd` regardless of partial submit or submit error.
    let submit_res = if inner.ring.is_sqpoll() {
      inner.ring.publish_sq_for_sqpoll()
    } else {
      inner.ring.submit_zero_retry_eintr().map(|_| ())
    };
    if inner.ring.sq_unflushed() > 0 || inner.ring.sq_pending() > 0 {
      // Retain `target` until the kernel advances `sq_head` past this entry.
      inner.pending_msg_target_li.push(Arc::clone(target));
    }
    match submit_res {
      Ok(()) => MsgRingRes::Queued,
      Err(err) => MsgRingRes::ErrAfterPush(err),
    }
  })
}
