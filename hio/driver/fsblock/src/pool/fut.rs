use super::{state::FsPool, *};

/// Future of one submitted operation.
#[must_use = "dropping the future cancels the operation"]
pub struct FsFuture<R: 'static> {
  /// Pool the slot belongs to.
  pub(super) pool: Rc<FsPool>,
  /// Slot reserved for this operation.
  pub(super) key: SlotKey,
  /// Payload the caller keeps alive until the operation completes.
  pub(super) owner: Option<R>,
  /// Set once the outcome was handed out.
  pub(super) done: bool,
}

impl<R: 'static> Unpin for FsFuture<R> {}

impl<R: 'static> Future for FsFuture<R> {
  type Output = (FsOutcome, R);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.done {
      return Poll::Pending;
    }
    let idx = this.key.idx as usize;
    let (ready, displaced) = {
      let mut state = this.pool.state.borrow_mut();
      let completed = state
        .slab
        .get_checked(this.key)
        .is_some_and(|slot| slot.take_result().is_some());
      if completed {
        let outcome = state
          .outcome_li
          .get_mut(idx)
          .and_then(Option::take)
          .unwrap_or_else(|| {
            FsOutcome::Err(io::Error::other("completed slot missing outcome").into())
          });
        if let Some(ring) = state.slot_ring_li.get_mut(idx) {
          *ring = None;
        }
        state.slab.free(this.key);
        (Some(outcome), None)
      } else {
        let displaced = state
          .slab
          .get_checked_mut(this.key)
          .and_then(|slot| slot.register_waker(cx.waker()));
        (None, displaced)
      }
    };
    // The driver borrow ended with the block above, so a waker destructor that
    // re-enters the pool no longer meets a live borrow.
    drop(displaced);
    match ready {
      Some(outcome) => {
        let Some(owner) = this.owner.take() else {
          return Poll::Pending;
        };
        this.done = true;
        Poll::Ready((outcome, owner))
      }
      None => Poll::Pending,
    }
  }
}

impl<R: 'static> Drop for FsFuture<R> {
  fn drop(&mut self) {
    if self.done {
      return;
    }
    let mut state = self.pool.state.borrow_mut();
    let idx = self.key.idx as usize;
    let slot_state = state.slab.get_checked(self.key).map(|slot| slot.state());
    let ring_id = state.slot_ring_li.get(idx).copied().flatten();
    let mut displaced = None;
    let mut staged_job = None;
    match slot_state {
      // The slot was already released, so only the payload is left to drop.
      None => {}
      Some(SlotState::Completed) => {
        if let Some(outcome) = state.outcome_li.get_mut(idx) {
          *outcome = None;
        }
        if let Some(ring) = state.slot_ring_li.get_mut(idx) {
          *ring = None;
        }
        if let Some(entry) = state.orphan_li.get_mut(idx) {
          *entry = None;
        }
        state.slab.free(self.key);
      }
      Some(_) => match ring_id {
        Some(ring_id) => {
          // The worker may already hold the job. The flag makes it skip the
          // call when it has not started yet.
          self.pool.shared.cancel_li[ring_id as usize].store(true, Ordering::Release);
          // The slot is still in flight, so the worker owns it: mark it
          // orphaned and park the payload beside it, where the completion
          // drain drops it on this core.
          if let Some(slot) = state.slab.get_checked_mut(self.key) {
            displaced = slot.abandon_keep_ctx().1;
          }
          if let Some(owner) = self.owner.take() {
            if state.orphan_li.len() <= idx {
              state.orphan_li.resize_with(idx + 1, || None);
            }
            state.orphan_li[idx] = Some(Box::new(owner));
          }
        }
        None => {
          // Still staged: no worker can reach the slot, so it is unlinked from
          // the staging queue and freed at once. The operation is dropped after
          // the borrow ends because its captured destructors are user code.
          displaced = state.slab.free_take_waker(self.key).1;
          staged_job = state.staging.unlink(idx);
          if let Some(entry) = state.orphan_li.get_mut(idx) {
            *entry = None;
          }
          self
            .pool
            .shared
            .skipped_cancel_cnt
            .fetch_add(1, Ordering::Relaxed);
        }
      },
    }
    // The payload drops only after the borrow is gone, so a re-entrant
    // destructor can enter the pool again.
    drop(state);
    // The staged operation and slot waker are user code as well, so they drop
    // after the borrow too.
    drop(staged_job);
    drop(displaced);
  }
}
