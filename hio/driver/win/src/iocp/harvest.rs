//! Batch completion harvesting and auxiliary drain.

use super::{
  table::{apply_slot_completion, take_scratch},
  *,
};

/// Work the loop finishes after it releases the cell borrow.
pub(super) struct Harvest {
  /// Completions applied in this batch.
  pub(super) done: usize,
  /// Futures to wake once no slot borrow is held.
  pub(super) waker_li: Vec<Waker>,
  /// Payloads of abandoned futures, dropped on the loop thread.
  pub(super) dropped_li: Vec<Box<dyn Any>>,
}

impl WinDriver {
  /// Raises every collected waker and drops every collected payload.
  pub(super) fn finish_harvest(&self, harvest: Harvest) -> usize {
    let Harvest {
      done,
      mut waker_li,
      mut dropped_li,
    } = harvest;
    // Payloads of abandoned futures belong to this thread, so they are released
    // here rather than in the harvest that borrowed the table. Clearing instead
    // of dropping keeps the queue capacity for the next batch.
    dropped_li.clear();
    // Every future is woken outside the cell borrow, and draining keeps the
    // queue capacity for the next batch.
    for waker in waker_li.drain(..) {
      waker.wake();
    }
    let mut inner = self.inner.borrow_mut();
    // A waker may have entered the driver and installed its own scratch queue,
    // so a queue only returns to an empty slot.
    if inner.dropped_buf.is_empty() {
      inner.dropped_buf = dropped_li;
    }
    if inner.waker_buf.is_empty() {
      inner.waker_buf = waker_li;
    }
    done
  }

  /// Applies one batch of completion records to their slots.
  ///
  /// The cell borrow starts and ends inside this call, so no waker or payload
  /// destructor can re-enter the driver while a slot is borrowed.
  pub(super) fn harvest_entry_li(&self, entry_li: &[OVERLAPPED_ENTRY]) -> Harvest {
    #[cfg(feature = "fs")]
    let mut ioring_fired = false;
    let mut cell = self.inner.borrow_mut();
    let waker_li = take_scratch(&mut cell.waker_buf);
    let dropped_li = take_scratch(&mut cell.dropped_buf);
    let mut harvest = Harvest {
      done: 0,
      waker_li,
      dropped_li,
    };
    // Reborrow the contents once so the slot table and the orphan table are
    // seen as disjoint fields instead of two borrows of the whole cell.
    let inner = &mut *cell;
    // Consecutive records of a burst often target slots of one page, so the last
    // resolved page is remembered for the rest of this batch. The mapping cannot
    // change inside one harvest, because a page only leaves the cache when
    // `reclaim_idle` runs, and the slot lookup below still checks the address the
    // kernel reported.
    let mut last_page_base = 0usize;
    let mut last_page_idx = 0u32;
    for entry in entry_li {
      if entry.lpCompletionKey == WAKE_KEY && entry.lpOverlapped.is_null() {
        inner.wake_event_cnt += 1;
        continue;
      }
      #[cfg(feature = "fs")]
      if entry.lpCompletionKey == IORING_KEY && entry.lpOverlapped.is_null() {
        // The ring signalled its completion queue; drain it once after the
        // loop so one batch of records never re-enters the ring per sentinel.
        ioring_fired = true;
        continue;
      }
      #[cfg(feature = "watch")]
      if entry.lpCompletionKey == WAIT_PACKET_KEY {
        // The overlapped pointer carries the token address, not a slot, so it
        // is resolved by the wait table instead of the page cache below. A
        // record for a vanished slot wakes nobody, so it does not complete the
        // turn.
        if inner
          .wait_table
          .on_completion(
            entry.lpOverlapped.addr(),
            &mut harvest.waker_li,
            &mut harvest.dropped_li,
          )
          .is_some()
        {
          harvest.done += 1;
        }
        continue;
      }
      #[cfg(feature = "watch")]
      if entry.lpCompletionKey == MOUNT_NOTIFY_KEY && entry.lpOverlapped.is_null() {
        // A volume interface changed; every open mount watch now owes a fresh
        // snapshot diff.
        inner.mount.on_notify(&mut harvest.waker_li);
        harvest.done += 1;
        continue;
      }
      let ov_ptr = entry.lpOverlapped;
      if ov_ptr.is_null() {
        continue;
      }
      // A completion from foreign code carries only an address, so it is
      // matched against the page cache and the slot's own address before any
      // dereference. An unaligned or unknown address is ignored.
      let ov_addr = ov_ptr.addr();
      if ov_addr & (SLOT_ALIGN - 1) != 0 {
        continue;
      }
      let page_base = ov_addr & !(PAGE_SIZE - 1);
      let local_idx = ((ov_addr & (PAGE_SIZE - 1)) / SLOT_SIZE) as u32;
      let page_idx = if page_base == last_page_base && page_base != 0 {
        last_page_idx
      } else {
        let Some(page_idx) = inner.page_addr.get(page_base) else {
          continue;
        };
        last_page_base = page_base;
        last_page_idx = page_idx;
        page_idx
      };
      let Some(slot_idx) = page_idx
        .checked_mul(SLOT_PER_PAGE as u32)
        .and_then(|base| base.checked_add(local_idx))
      else {
        continue;
      };
      let Some((key, slot_nn)) = inner.slab.lookup_idx_addr(slot_idx, ov_addr) else {
        continue;
      };
      // The status is read through the slot's own raw context projection, so
      // the address never turns back into a pointer and no reference to the
      // whole slot is formed before the completion step. Routing that address
      // through the slot pointer restores the alignment the cast needs.
      let ctx_addr = InFlightSlot::raw_ctx_ptr(slot_nn).addr();
      let ctx_ov = slot_nn
        .as_ptr()
        .with_addr(ctx_addr)
        .cast::<OVERLAPPED>()
        .cast_const();
      // SAFETY: `lookup_idx_addr` proved `slot_nn` addresses a live slot that
      // owns the overlay the kernel wrote this status into, and `raw_ctx_ptr`
      // projects that context at offset zero without forming a reference.
      let status = unsafe { (*ctx_ov).Internal } as NTSTATUS;
      let err_code = ntstatus_to_win32(status);
      apply_slot_completion(
        &mut inner.slab,
        &mut inner.orphan,
        key,
        err_code,
        entry.dwNumberOfBytesTransferred,
        &mut harvest,
      );
    }
    #[cfg(feature = "fs")]
    if ioring_fired && let Some(ring) = inner.ioring.as_mut() {
      // The batch already harvested above stays applied either way; the failure
      // is kept for the next turn instead of being dropped silently, because a
      // ring whose re-arm failed would otherwise lose its completions.
      let drain_res = ring.drain_and_rearm(|cqe| {
        if cqe.UserData == IORING_CANCEL_USER_DATA {
          return;
        }
        let key = SlotKey::decode(cqe.UserData as u64);
        let err_code = hresult_to_win32(cqe.ResultCode);
        let byte_cnt = cqe.Information.min(u32::MAX as usize) as u32;
        apply_slot_completion(
          &mut inner.slab,
          &mut inner.orphan,
          key,
          err_code,
          byte_cnt,
          &mut harvest,
        );
      });
      if let Err(err) = drain_res {
        inner.ioring_err.get_or_insert(err);
      }
    }
    harvest
  }

  /// Runs every live auxiliary drain and reports how much it handled.
  ///
  /// The weak registry is upgraded and pruned into a reusable scratch buffer
  /// while the cell is borrowed, and every callback runs after the borrow ends,
  /// so a hook may enter the driver again without re-registering handles.
  pub(super) fn drain_aux(&self) -> usize {
    // The common loop registers no hook at all, so this path allocates nothing.
    let mut live_li = {
      let mut inner = self.inner.borrow_mut();
      if inner.aux_drain.is_empty() {
        return 0;
      }
      inner.aux_drain.take_live()
    };
    let drained = live_li.iter().map(|hook| hook.drain()).sum();
    // Dropping the strong handles outside the cell borrow lets a hook re-enter
    // the driver, and the emptied scratch buffer returns for the next turn.
    live_li.clear();
    self.inner.borrow_mut().aux_drain.give_back(live_li);
    drained
  }

  /// Moves raised console-control deliveries into the handles that await them.
  ///
  /// The loop cell and the process-wide registry lock are released before any
  /// waker runs, so a waker may re-enter the driver.
  #[cfg(feature = "signal")]
  pub(super) fn drain_signal(&self) -> usize {
    // No handle of this loop subscribes to a console signal on the common path,
    // so the scratch list is neither taken nor restored.
    if !self.inner.borrow().signal.is_active() {
      return 0;
    }
    let (fired, mut waker_li) = {
      let mut inner = self.inner.borrow_mut();
      let mut waker_li = take_scratch(&mut inner.waker_buf);
      let fired = inner.signal.drain(&mut waker_li);
      (fired, waker_li)
    };
    // The cell borrow ended with the block above, so a waker may re-enter the
    // driver. Draining keeps the queue capacity for the next batch.
    for waker in waker_li.drain(..) {
      waker.wake();
    }
    let mut inner = self.inner.borrow_mut();
    if inner.waker_buf.is_empty() {
      inner.waker_buf = waker_li;
    }
    fired
  }
}
