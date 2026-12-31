//! Standalone `IORING_OP_TIMEOUT` deadline guard.
//!
//! A batch wait that may finish early arms the deadline as its own entry, so
//! dropping the future before expiry queues a targeted removal instead of a
//! blanket cancel. The deadline value lives in the driver slot table, so the
//! kernel never reads memory the future already freed.

use hio_posix::{err::interrupted, time::MAX_KTIME_SEC};

use super::*;

/// Progress of one standalone deadline wait.
enum StandaloneState {
  /// Not armed yet.
  Init(Duration),
  /// The entry is in the ring and its slot carries the deadline and the waker.
  Armed(SlotKey),
  /// Resolved or dropped; polling again stays pending.
  Done,
}

/// Deadline guarded by a standalone `IORING_OP_TIMEOUT` entry.
///
/// `EnterTimeout` puts a turn's whole deadline into the extended enter argument
/// and `InlineTimeout` links an `IORING_OP_LINK_TIMEOUT` to one request; a
/// batch wait that may finish early arms this third mode instead. The deadline
/// is an independent entry whose slot the future owns, so dropping the wait
/// early queues an `IORING_OP_TIMEOUT_REMOVE` instead of a blanket cancel, and
/// [`UringDriver::timeout_remove`] or [`UringDriver::timeout_update`] reach the
/// armed entry by the tag [`StandaloneTimeoutWait::tag`] reports.
///
/// The deadline lives in the slot context, so the driver owns it until the
/// kernel reports the entry back and a dropped future can never free memory
/// the kernel still reads.
pub struct StandaloneTimeoutWait<'a> {
  /// Loop that owns the deadline slot.
  driver: &'a Rc<RefCell<DriverInner>>,
  /// Current progress.
  state: StandaloneState,
}

impl<'a> StandaloneTimeoutWait<'a> {
  /// Builds a wait that arms `dur` as a standalone deadline on its first poll.
  #[inline]
  pub(crate) fn new(driver: &'a Rc<RefCell<DriverInner>>, dur: Duration) -> Self {
    Self {
      driver,
      state: StandaloneState::Init(dur),
    }
  }

  /// Encoded slot key of the armed entry, for the removal and update APIs.
  ///
  /// The key carries a slot generation, so a tag taken after the wait resolved
  /// can only name a removal that finds nothing, which both APIs treat as the
  /// normal end of a wait.
  #[inline]
  pub fn tag(&self) -> Option<u64> {
    match &self.state {
      StandaloneState::Armed(key) => Some(key.encode()),
      StandaloneState::Init(_) | StandaloneState::Done => None,
    }
  }
}

impl Future for StandaloneTimeoutWait<'_> {
  type Output = IoResult<()>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Every state value is plain data the driver never projects, so the future
    // is `Unpin` and a plain mutable borrow is sound.
    let this = self.get_mut();
    match &mut this.state {
      StandaloneState::Init(dur) => {
        let dur = *dur;
        let mut inner = this.driver.borrow_mut();
        if !inner.cancel_li.is_empty() {
          queue_cancel_li(&mut inner);
        }
        // A full queue is the only reason arming cannot proceed; flushing first
        // keeps a busy loop from failing a valid submission. Retry only `EINTR`
        // and surface fatal kernel errors instead of masking them as `WouldBlock`.
        if inner.ring.sq_free() == 0 {
          let flush_res = loop {
            match inner.ring.submit_and_wait(0, Some(Duration::ZERO)) {
              Ok(_) => break Ok(()),
              Err(err) if interrupted(&err) => continue,
              Err(err) if err.raw_os_error() == Some(libc::EAGAIN) => break Ok(()),
              Err(err) => break Err(err),
            }
          };
          if let Err(err) = flush_res {
            this.state = StandaloneState::Done;
            return Poll::Ready(Err(err));
          }
          inner.reclaim_msg_targets();
        }
        if inner.ring.sq_free() == 0 {
          this.state = StandaloneState::Done;
          return Poll::Ready(Err(IoError::from(io::Error::new(
            io::ErrorKind::WouldBlock,
            TXT_RING_FULL,
          ))));
        }
        // The allocation hands back the address it already computed, so the
        // submission never re-resolves the key it just created.
        let (key, slot_nn) = inner.slab.alloc_with_ptr(OP_TIMEOUT, 0);
        let ctx_ptr = InFlightSlot::raw_ctx_ptr(slot_nn);
        let ts = KernelTimespec {
          // The kernel widens `tv_sec` into an s64 nanosecond ktime, so the
          // second count is clamped below that product instead of wrapping
          // into a negative deadline that expires immediately.
          tv_sec: dur.as_secs().min(MAX_KTIME_SEC) as i64,
          tv_nsec: i64::from(dur.subsec_nanos()),
        };
        // SAFETY: the slot context is at least as large and as aligned as one
        // `KernelTimespec` (pinned by the assertions beside `TimeoutOp`), and
        // the slot keeps the value at this address until the kernel has
        // consumed the entry, so every read the kernel performs targets a live
        // deadline.
        unsafe {
          ptr::copy_nonoverlapping(
            (&raw const ts).cast::<u8>(),
            ctx_ptr.cast::<u8>(),
            size_of::<KernelTimespec>(),
          );
        }
        // The free-space check above reserved this slot, so the push is total.
        inner
          .ring
          .push_sqe_known(Sqe::prep_timeout(ctx_ptr.addr() as u64, key.encode()));
        this.state = StandaloneState::Armed(key);
        // SAFETY: `slot_nn` was resolved for `key` before the submission and
        // points into a slab-owned page, so it is never null. The submission
        // above never frees or reuses that slot, and `inner` still holds the
        // only mutable borrow of the slab, so this is a unique reference to a
        // live slot.
        let displaced = unsafe { &mut *slot_nn.as_ptr() }.register_waker(cx.waker());
        drop(inner);
        drop(displaced);
        Poll::Pending
      }
      StandaloneState::Armed(key) => {
        let key = *key;
        let (res, displaced) = {
          let mut inner = this.driver.borrow_mut();
          let (res, displaced) = match inner.slab.get_checked_mut(key) {
            Some(slot) => match slot.take_result() {
              Some(pair) => (Some(pair), None),
              None => (None, slot.register_waker(cx.waker())),
            },
            None => (None, None),
          };
          if res.is_some() {
            inner.slab.free(key);
          }
          (res, displaced)
        };
        // The driver borrow ended above, so a waker destructor that re-enters
        // the loop no longer meets a live borrow.
        drop(displaced);
        let Some((res, _cqe_flag)) = res else {
          return Poll::Pending;
        };
        this.state = StandaloneState::Done;
        Poll::Ready(cancel::standalone_deadline_res(res))
      }
      StandaloneState::Done => Poll::Pending,
    }
  }
}

impl Drop for StandaloneTimeoutWait<'_> {
  fn drop(&mut self) {
    let StandaloneState::Armed(key) = self.state else {
      return;
    };
    let mut inner = self.driver.borrow_mut();
    let slot_state = inner.slab.get_checked(key).map(InFlightSlot::state);
    match slot_state {
      // The key is no longer live, or another owner already reclaimed the slot:
      // nothing in the kernel names this wait any more.
      None | Some(SlotState::Orphan | SlotState::OrphanNotif) => {}
      // The deadline already fired but the result was never harvested: the
      // entry ended on its own, so no removal is needed and the result, which
      // named no resource, is discarded with the dropped future.
      Some(SlotState::Completed | SlotState::Free) => {
        let _ = inner
          .slab
          .get_checked(key)
          .and_then(InFlightSlot::take_result);
        inner.slab.free(key);
      }
      Some(SlotState::Submitted | SlotState::Waiting | SlotState::PendingNotif) => {
        // The removal is queued before the flush below, so one enter carries
        // the armed entry and its removal in ring order. A pure deadline is
        // single-stage, so no notification state exists here.
        inner.timeout_remove_li.push(key.encode());
        queue_timeout_remove_li(&mut inner);
        // The kernel reads the deadline out of the slot context when it accepts
        // the entry, so the overlay is committed before the orphan takes over
        // the slot.
        inner.flush_sq_before_abandon();
        // The context stays owned by the slot while the kernel still reads it.
        let keep_ctx = inner.ring.sq_pending() > 0;
        let mut displaced = None;
        if let Some(slot) = inner.slab.get_checked_mut(key) {
          let (can_free, taken) = if keep_ctx {
            slot.abandon_keep_ctx()
          } else {
            slot.abandon(())
          };
          displaced = taken;
          // A slot the kernel still owns is freed when its completion arrives;
          // the deadline names no resource, so nothing else waits beside it.
          if can_free {
            inner.slab.free(key);
          }
        }
        // The slot waker is user code and may re-enter the driver, so it drops
        // only after the borrow ends.
        drop(inner);
        drop(displaced);
      }
    }
  }
}
