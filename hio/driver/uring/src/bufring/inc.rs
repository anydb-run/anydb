//! Incremental consumption, zero-copy views, recycling and `-ENOBUFS` refill.

use std::{mem::replace, rc::Rc, slice::from_raw_parts};

#[cfg(all(feature = "udp", feature = "tcp"))]
use hio_trait::{IoBufMut, SetLen};

use super::{PbufRing, PbufState, VIEW_BYTE_MAX};
use crate::net::{PlainBufStore, UringManagedBuf};

impl PbufRing {
  /// Hands out the block the kernel selected for one receive completion.
  ///
  /// An incremental ring keeps the block across partial completions and only
  /// retires it on the last one; a plain ring moves the whole block out. Both
  /// the single-shot and multishot receive paths call this, so the
  /// incremental lifecycle has one implementation.
  #[inline]
  pub(crate) fn take_selected(
    self: &Rc<Self>,
    bid: u16,
    len: usize,
    buf_more: bool,
  ) -> Option<UringManagedBuf> {
    if self.inc_mode {
      let buf = self.consume_inc(bid, len);
      if !buf_more {
        self.retire_bid(bid);
      }
      buf
    } else {
      self.take_buf(bid, len)
    }
  }

  /// Consumes the `len` bytes the kernel just appended to block `bid`.
  ///
  /// Any intra-block payload up to [`VIEW_BYTE_MAX`] is handed out as a
  /// zero-copy window into the ring block (see [`PbufRing::view_consumed`]);
  /// when the view counter or length guard refuses a view, [`Self::copy_consumed`]
  /// borrows from the backing pool instead of keeping the ring block pinned.
  /// An incremental ring returns the block on its last completion through
  /// [`PbufRing::retire_bid`].
  pub(crate) fn consume_inc(self: &Rc<Self>, bid: u16, len: usize) -> Option<UringManagedBuf> {
    if len <= VIEW_BYTE_MAX
      && let Some(out) = self.view_consumed(bid, len)
    {
      return Some(out);
    }
    self.copy_consumed(bid, len)
  }

  /// Copies the `len` bytes the kernel just appended to block `bid`.
  ///
  /// An incremental ring keeps the block after a partial completion, so when a
  /// view cannot be handed out the fallback borrows from the backing pool
  /// while the block returns to the ring on its last completion.
  pub(crate) fn copy_consumed(self: &Rc<Self>, bid: u16, len: usize) -> Option<UringManagedBuf> {
    let inner = self.pool_inner.upgrade()?;
    let mut state = self.state.borrow_mut();
    let PbufState {
      slot_li, inc_li, ..
    } = &mut *state;
    let off = inc_li.get(usize::from(bid))?.consumed as usize;
    let store = slot_li.get(usize::from(bid))?.as_ref()?;
    let (base, cap) = store.base_ptr_cap();
    let max_len = cap.min(self.buf_len as usize);
    let end = off.checked_add(len)?;
    if end > max_len {
      return None;
    }
    // SAFETY: the kernel wrote `len` bytes at `off` within the offered
    // `max_len` block, and reading through `base` avoids creating a unique
    // mutable reference over ranges earlier views may still read.
    let src = unsafe { from_raw_parts(base.add(off), len) };
    let out = inner.rent_copy(src);
    inc_li[usize::from(bid)].consumed = end as u32;
    Some(out)
  }

  /// Hands the fresh range of block `bid` out as a zero-copy view.
  ///
  /// The block stays owned by the ring while the kernel consumes it
  /// incrementally, so the view only borrows the mapping and its drop merely
  /// reports the reader gone (see [`PbufRing::release_view`]). The caller must
  /// consume the bytes before the entry harvests the block's last completion,
  /// which is when the block may be re-published to the kernel.
  ///
  /// A block of at least `u16::MAX + 1` bytes fits that many one-byte
  /// completions, so the view count can reach its limit while the block is
  /// still live. Reporting `None` there makes [`PbufRing::consume_inc`] fall
  /// back to [`PbufRing::copy_consumed`]: one more view would exceed the count
  /// and let an early release recycle the block behind a live window.
  pub(crate) fn view_consumed(self: &Rc<Self>, bid: u16, len: usize) -> Option<UringManagedBuf> {
    let inner = self.pool_inner.upgrade()?;
    let mut state = self.state.borrow_mut();
    let PbufState {
      slot_li, inc_li, ..
    } = &mut *state;
    let inc = inc_li.get_mut(usize::from(bid))?;
    let off = inc.consumed as usize;
    let end = off.checked_add(len)?;
    let ptr = {
      let store = slot_li.get(usize::from(bid))?.as_ref()?;
      let (base, cap) = store.base_ptr_cap();
      let max_len = cap.min(self.buf_len as usize);
      if end > max_len {
        return None;
      }
      // SAFETY: `end <= max_len <= cap`, so `base.add(off)` stays within the
      // offered block allocation without creating an overlapping mutable
      // borrow over earlier live views.
      unsafe { base.add(off) }
    };
    inc.view_cnt = inc.view_cnt.checked_add(1)?;
    // The kernel appends the next completion past this range, so the cursor
    // advances even though the block itself stays published.
    inc.consumed = end as u32;
    drop(state);
    Some(inner.rent_view(Rc::clone(self), bid, ptr, len))
  }

  /// Settles a completion no caller can hand out.
  ///
  /// An incremental completion that still owns the block only advances the
  /// kernel cursor, because the kernel appends the next completion behind the
  /// bytes it just wrote. Every other completion ends the kernel ownership and
  /// retires the block, deferring the recycle while a zero-copy view reads it.
  pub(crate) fn discard_completion(&self, bid: u16, len: usize, buf_more: bool) {
    if self.inc_mode && buf_more {
      self.advance_consumed(bid, len);
    } else {
      self.retire_bid(bid);
    }
  }

  /// Settles a completion whose selected block reaches no caller.
  #[inline]
  pub(crate) fn discard_selected(&self, bid: u16, len: usize, buf_more: bool) {
    self.discard_completion(bid, len, buf_more);
  }

  /// Advances the consumed cursor of `bid` by `len`, clamped to the block capacity.
  fn advance_consumed(&self, bid: u16, len: usize) {
    let mut state = self.state.borrow_mut();
    let PbufState {
      slot_li, inc_li, ..
    } = &mut *state;
    let Some(inc) = inc_li.get_mut(usize::from(bid)) else {
      return;
    };
    let max_len = slot_li
      .get(usize::from(bid))
      .and_then(|slot| slot.as_ref())
      .map_or(self.buf_len as usize, |store| {
        store.base_ptr_cap().1.min(self.buf_len as usize)
      });
    inc.consumed = (inc.consumed as usize).saturating_add(len).min(max_len) as u32;
  }

  /// Ends the kernel ownership of block `bid`, waiting for zero-copy views.
  ///
  /// A block with outstanding views cannot be re-published yet; the last
  /// [`PbufRing::release_view`] completes the recycle instead. Called with no
  /// views out, this is a plain recycle.
  pub(crate) fn retire_bid(&self, bid: u16) {
    {
      let mut state = self.state.borrow_mut();
      // A non-incremental ring carries no incremental metadata and no views,
      // so the block can be recycled immediately.
      if let Some(inc) = state.inc_li.get_mut(usize::from(bid))
        && inc.view_cnt > 0
      {
        inc.retire = true;
        return;
      }
    }
    self.recycle_bid(bid);
  }

  /// Reports one view of block `bid` gone and recycles it when it was last.
  pub(crate) fn release_view(&self, bid: u16) {
    let retire = {
      let mut state = self.state.borrow_mut();
      let Some(inc) = state.inc_li.get_mut(usize::from(bid)) else {
        return;
      };
      inc.view_cnt = inc.view_cnt.saturating_sub(1);
      if inc.view_cnt > 0 {
        return;
      }
      replace(&mut inc.retire, false)
    };
    if retire {
      self.recycle_bid(bid);
    }
  }

  /// Returns the block selected as `bid` by an orphaned receive to the ring.
  pub(crate) fn recycle_bid(&self, bid: u16) {
    let store = {
      let mut state = self.state.borrow_mut();
      if let Some(inc) = state.inc_li.get_mut(usize::from(bid)) {
        inc.consumed = 0;
      }
      state
        .slot_li
        .get_mut(usize::from(bid))
        .and_then(Option::take)
    };
    let Some(store) = store else {
      return;
    };
    self
      .published_cnt
      .set(self.published_cnt.get().saturating_sub(1));
    self.recycle_store(bid, store);
  }

  /// Returns one block to the ring or to the backing pool.
  pub(crate) fn recycle_store(&self, bid: u16, mut store: PlainBufStore) {
    // SAFETY: hiding every visible byte is valid for any block.
    unsafe { store.set_len(0) };
    let mut state = self.state.borrow_mut();
    if let Some(inc) = state.inc_li.get_mut(usize::from(bid)) {
      inc.consumed = 0;
    }
    if self.ring_active.get() && self.published_cnt.get() < self.target_cap {
      self.push_entry_locked(&mut state, bid, store);
    } else {
      state.spare_bid_li.push(bid);
      drop(state);
      // Dropping the block returns it to the pool, whose idle hook may then
      // release an arena that the burst had mapped.
      drop(store);
    }
  }

  /// Publishes one spare block so a receive rejected with `-ENOBUFS` can retry.
  ///
  /// Reports whether a block was published; `false` tells the caller to fall
  /// back to a plain receive instead of surfacing the kernel error.
  pub(crate) fn refill_on_enobuf(&self) -> bool {
    self.enobuf_cnt.set(self.enobuf_cnt.get().wrapping_add(1));
    let bid = {
      let mut state = self.state.borrow_mut();
      let Some(bid) = state.spare_bid_li.pop() else {
        return false;
      };
      bid
    };
    let Some(pool) = self.pool_inner.upgrade() else {
      self.state.borrow_mut().spare_bid_li.push(bid);
      return false;
    };
    let Some(store) = pool.alloc_plain_store() else {
      self.state.borrow_mut().spare_bid_li.push(bid);
      return false;
    };
    self.push_entry(bid, store);
    // The caller retries the receive right after this refill, so the new entry
    // has to be visible before that submission.
    self.flush_tail();
    true
  }

  /// Copies `byte_li` into a pooled block of the backing pool and hands it out.
  ///
  /// The multishot `recvmsg` payload sits behind the kernel datagram header, so
  /// the completion parse reads the header in place and copies only the payload
  /// into a pooled block, whose drop returns it to the pool without ever
  /// allocating per datagram. The ring depth already bounds the blocks one
  /// socket holds at once, so the pool capacity limit is deliberately bypassed:
  /// a burst must not drop a datagram while queued copies are still unread. The
  /// only failure is the owning pool being gone, which retires the entry.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  pub(crate) fn rent_pooled(self: &Rc<Self>, byte_li: &[u8]) -> Option<UringManagedBuf> {
    let inner = self.pool_inner.upgrade()?;
    let mut buf = inner.rent_uncapped();
    // SAFETY: the rental hands out one full block and the parsed payload of one
    // datagram never exceeds the block the kernel filled.
    unsafe {
      byte_li
        .as_ptr()
        .copy_to(buf.as_uninit().as_mut_ptr().cast(), byte_li.len());
      buf.set_len(byte_li.len());
    }
    Some(buf)
  }
}
