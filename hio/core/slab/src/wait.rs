//! Per-wait registration set shared by the directory watch backends.
//!
//! One shared watch handle may be awaited by several tasks at once. Each wait
//! keeps a stable [`WaitId`] across re-polls, so a cancellation removes exactly
//! the registration it wrote even after an event drained every waker and another
//! wait reused the inline slot or a slab key.

use alloc::vec::Vec;
use core::{mem, task::Waker};

use crate::{GenSlab, ReadyKey};

/// Identity of one parked wait registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitId {
  /// This wait holds no registration.
  None,
  /// This wait owns the inline slot tagged with the given registration id.
  One(u64),
  /// This wait owns a slab entry keyed by its generation-guarded key.
  Key(ReadyKey),
}

/// Wakers parked on one shared watch handle.
///
/// The first parker occupies the inline slot, so a lone waiting task never
/// touches the heap. A competing parker lazily materializes `many`; every
/// cancellation removes only the registration it names.
pub struct WaitSet {
  /// Inline registration of the first parker, tagged with its unique id.
  one: Option<(u64, Waker)>,
  /// Competing registrations, allocated on first contention and kept so its
  /// generations keep advancing past released keys.
  many: Option<GenSlab<Waker>>,
  /// Lowest slot a competing-slot scan must still visit.
  ///
  /// A handed-off wait advances it past the slot it took, so taking a whole
  /// batch walks every slot once instead of rescanning the emptied prefix. A
  /// new registration that lands below it rewinds the bound, and a whole-table
  /// drain resets it to zero.
  scan_lo: usize,
  /// Next registration id, never zero.
  next_id: u64,
}

impl WaitSet {
  /// Creates a set with no parked wait.
  #[inline]
  pub const fn new() -> Self {
    Self {
      one: None,
      many: None,
      scan_lo: 0,
      next_id: 1,
    }
  }

  /// Borrows the waker named by `id`, if it is still that registration.
  #[inline]
  fn slot_mut(&mut self, id: WaitId) -> Option<&mut Waker> {
    match id {
      WaitId::None => None,
      WaitId::One(tag) => self
        .one
        .as_mut()
        .and_then(|(cur, waker)| (*cur == tag).then_some(waker)),
      WaitId::Key(key) => self.many.as_mut()?.get_mut(key),
    }
  }

  /// Parks `waker` under `id`, refreshing that registration, and returns the id
  /// that now names it together with any replaced waker to drop outside the
  /// owner borrow.
  pub fn park(&mut self, id: WaitId, waker: &Waker) -> (WaitId, Option<Waker>) {
    if let Some(cur) = self.slot_mut(id) {
      if cur.will_wake(waker) {
        return (id, None);
      }
      return (id, Some(mem::replace(cur, waker.clone())));
    }
    let tag = self.next_id;
    self.next_id = tag.wrapping_add(1).max(1);
    if self.one.is_none() {
      self.one = Some((tag, waker.clone()));
      (WaitId::One(tag), None)
    } else {
      let key = self
        .many
        .get_or_insert_with(GenSlab::new)
        .insert(waker.clone());
      // The free list can hand back a slot below the scan bound, so a scan
      // restarted from the old bound would miss this registration.
      self.scan_lo = self.scan_lo.min(key.idx as usize);
      (WaitId::Key(key), None)
    }
  }

  /// Removes the registration named by `id`, returning its waker for a drop
  /// outside the owner borrow.
  pub fn remove(&mut self, id: WaitId) -> Option<Waker> {
    match id {
      WaitId::None => None,
      WaitId::One(tag) => {
        if self.one.as_ref().is_some_and(|(cur, _)| *cur == tag) {
          self.one.take().map(|(_, waker)| waker)
        } else {
          None
        }
      }
      WaitId::Key(key) => self.many.as_mut()?.remove(key),
    }
  }

  /// Removes one parked registration, preferring the inline slot.
  ///
  /// The returned [`WaitId`] names the registration so the caller can record it
  /// until that wait resumes or transfers its turn onward. Consecutive calls
  /// resume the competing-slot scan where the previous one stopped, so handing
  /// off a whole batch visits each slot at most once.
  pub fn take_one(&mut self) -> Option<(WaitId, Waker)> {
    if let Some((tag, waker)) = self.one.take() {
      return Some((WaitId::One(tag), waker));
    }
    let many = self.many.as_mut()?;
    // An emptied table ends here without touching a slot.
    if many.is_empty() {
      return None;
    }
    let key = many.first_live_from(self.scan_lo)?;
    let waker = many.remove(key)?;
    // Everything below the taken slot is vacant, so the next scan starts past
    // it and never revisits the prefix this batch already emptied.
    self.scan_lo = key.idx as usize + 1;
    Some((WaitId::Key(key), waker))
  }

  /// Moves every parked waker to `out_li`.
  ///
  /// The slab stays allocated so its generation floor advances past the drained
  /// keys and a stale wait identity cannot alias a later registration.
  pub fn drain(&mut self, out_li: &mut Vec<Waker>) {
    if let Some((_, waker)) = self.one.take() {
      out_li.push(waker);
    }
    // Every key becomes stale, so the next batch scans from the first slot.
    self.scan_lo = 0;
    if let Some(many) = self.many.as_mut() {
      out_li.extend(many.drain().map(|(_, waker)| waker));
    }
  }

  /// Whether no wait is parked.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.one.is_none() && self.many.as_ref().is_none_or(|many| many.is_empty())
  }

  /// Lowest contested slot index the next scan will inspect.
  #[inline]
  pub fn scan_lo(&self) -> usize {
    self.scan_lo
  }
}

impl Default for WaitSet {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
