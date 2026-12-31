//! Slot polling, side-result pickup, and cancellation helpers for [`MockInner`].

use std::{
  io,
  task::{Poll, Waker},
};

use hio_slab::{SlotKey, SlotState};

use super::{MockInner, OpDone, PendingStale, SideResult};
use crate::error::err;

impl MockInner {
  /// Polls one slot, registering `waker` while the operation is in flight.
  ///
  /// The second item is the waker displaced by this registration: the caller
  /// must drop it after releasing its driver borrow, because a waker destructor
  /// is user code and may re-enter the driver through the same cell.
  pub(super) fn poll_out(
    &mut self,
    key: SlotKey,
    waker: &Waker,
  ) -> (Poll<SideResult>, Option<Waker>) {
    match self.slab.get_checked_mut(key) {
      Some(slot) => match slot.state() {
        SlotState::Submitted | SlotState::Waiting | SlotState::PendingNotif => {
          return (Poll::Pending, slot.register_waker(waker));
        }
        SlotState::Completed => {
          let _ = slot.take_result();
        }
        SlotState::Orphan | SlotState::OrphanNotif => return (Poll::Pending, None),
        SlotState::Free => {
          return (
            Poll::Ready(Err(err(
              io::ErrorKind::Other,
              "polled slot vanished before completion",
            ))),
            None,
          );
        }
      },
      None => {
        return (
          Poll::Ready(Err(err(
            io::ErrorKind::Other,
            "polled slot vanished before completion",
          ))),
          None,
        );
      }
    }
    if self.slab.free(key) {
      self.maybe_stale(key);
    }
    (Poll::Ready(self.take_side(key)), None)
  }

  /// Removes the payload stored for `key`.
  pub(super) fn take_side(&mut self, key: SlotKey) -> SideResult {
    self.side_res_map.remove(&key).unwrap_or_else(|| {
      Err(err(
        io::ErrorKind::Other,
        "completed slot without side result",
      ))
    })
  }

  /// Abandons the future of `key`, handing `buf` to the slot when still live.
  ///
  /// A payload the slot cannot take is handed back so its destructor runs after
  /// the driver borrow ends, because dropping a buffer may release arbitrary
  /// user state. The slot waker leaves with it for the same reason.
  pub(super) fn abandon<B: 'static>(
    &mut self,
    key: SlotKey,
    buf: B,
    wake_li: &mut Vec<Waker>,
  ) -> (Option<B>, Option<Waker>) {
    self.chaos.stat.cancel_cnt += 1;
    if let Some(pos) = self.staged_sq.iter().position(|op| op.key == key) {
      self.staged_sq.remove(pos);
      // A polled staged operation is `Waiting`, so its waker leaves with the
      // release instead of dropping under the borrow.
      let (released, displaced) = self.slab.free_take_waker(key);
      if released {
        self.maybe_stale(key);
      }
      return (Some(buf), displaced);
    }

    // A blocked operation must not sit in flight forever once its future is
    // gone; the next step completes it with `Interrupted` and releases the slot.
    if let Some(&idx) = self.op_pos_map.get(&key) {
      self.in_flight_li[idx].canceled = true;
    }
    let state = self.slab.get_checked_mut(key).map(|slot| slot.state());
    match state {
      // These states store the payload for the completion to release.
      Some(SlotState::Submitted | SlotState::Waiting | SlotState::PendingNotif) => {
        let displaced = self
          .slab
          .get_checked_mut(key)
          .and_then(|slot| slot.abandon(buf).1);
        (None, displaced)
      }
      // The operation already finished, so its slot and side result can return
      // to the free list while the payload is handed back to drop outside the
      // borrow.
      Some(SlotState::Completed | SlotState::Free) => {
        // The result owns any new handle until its future takes delivery.
        match self.side_res_map.remove(&key) {
          Some(Ok(OpDone::File(id))) => {
            let _ = self.fs.file_close(id);
          }
          Some(Ok(OpDone::Accept(id, _))) => {
            self.close_ep(id);
            *wake_li = self.take_read_waker_li();
          }
          _ => {}
        }
        let (released, displaced) = self.slab.free_take_waker(key);
        if released {
          self.maybe_stale(key);
        }
        (Some(buf), displaced)
      }
      // A slot owned by another orphan keeps its own payload; the local token
      // is handed back and the slot is left untouched.
      Some(SlotState::Orphan | SlotState::OrphanNotif) => (Some(buf), None),
      // A vanished slot owns no completion, so any side result it left is
      // released here.
      None => {
        self.side_res_map.remove(&key);
        (Some(buf), None)
      }
    }
  }

  /// Schedules a late completion for a recycled generation.
  pub(super) fn maybe_stale(&mut self, key: SlotKey) {
    let pct = self.chaos.cfg.stale_cqe_pct;
    if !self.chaos.roll_pct(pct) {
      return;
    }
    let due_ns = self.clock.now_ns().saturating_add(self.chaos.stale_delay());
    self.stale_li.push(PendingStale { key, due_ns });
    self.chaos.stat.stale_cqe_injected_cnt += 1;
  }
}
