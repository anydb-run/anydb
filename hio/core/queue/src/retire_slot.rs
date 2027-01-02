//! Replaceable pointer slot with retire-then-free lifetime management.
//!
//! A value is published as a boxed pointer. Replacing or taking it does not free
//! the old box: a reader that loaded the pointer just before the swap may still
//! be using it. Every replaced box is pushed onto a lock-free retire list and
//! only unboxed by [`RetireSlot::close`] or the slot's own `Drop`, once the owner
//! confirms no reader can still reach it.

use alloc::{boxed::Box, vec::Vec};
use core::{
  mem::size_of,
  ptr,
  sync::atomic::{AtomicPtr, AtomicUsize, Ordering},
};

/// One retired box waiting for the slot to release it.
struct Retired<T> {
  /// Box removed from `current`.
  value: *mut T,
  /// Next retired box.
  next: *mut Retired<T>,
}

/// Slot owning one current box plus every box it has retired.
///
/// `load` returns a pointer valid until the slot is closed or dropped, so a
/// reader may dereference it without a reference count. A caller that closes the
/// slot must first guarantee that no new reader can load it and wait for the
/// readers already inside; this type cannot observe that protocol itself.
pub struct RetireSlot<T> {
  /// Current box, or null while empty.
  current: AtomicPtr<T>,
  /// Head of the retire list, released with the slot.
  retired: AtomicPtr<Retired<T>>,
  /// Number of retired boxes still pinned by the retire list.
  retired_len: AtomicUsize,
}

const _: () = assert!(size_of::<RetireSlot<u64>>() == 3 * size_of::<usize>());

// SAFETY: every pointer the slot owns came from `Box::into_raw`; sending the
// slot to another thread therefore only requires `T: Send`, and sharing it
// requires the reader side to be thread safe as well.
unsafe impl<T: Send> Send for RetireSlot<T> {}
// SAFETY: the current box is only ever read through a pointer the caller keeps
// alive, so a shared slot needs the value itself to be `Sync`.
unsafe impl<T: Send + Sync> Sync for RetireSlot<T> {}

impl<T> RetireSlot<T> {
  /// Builds a slot that holds no box.
  pub const fn empty() -> Self {
    Self {
      current: AtomicPtr::new(ptr::null_mut()),
      retired: AtomicPtr::new(ptr::null_mut()),
      retired_len: AtomicUsize::new(0),
    }
  }

  /// Builds a slot owning `value`.
  pub fn new(value: Box<T>) -> Self {
    Self {
      current: AtomicPtr::new(Box::into_raw(value)),
      retired: AtomicPtr::new(ptr::null_mut()),
      retired_len: AtomicUsize::new(0),
    }
  }

  /// Loads the current box, or null while empty.
  ///
  /// The returned pointer stays valid until the slot is closed or dropped.
  #[inline]
  pub fn load(&self) -> *mut T {
    self.current.load(Ordering::Acquire)
  }

  /// Publishes `value`, retires the replaced box, and returns the new pointer.
  pub fn replace(&self, value: Box<T>) -> *mut T {
    let fresh = Box::into_raw(value);
    let old = self.current.swap(fresh, Ordering::AcqRel);
    if !old.is_null() {
      self.retire(old);
    }
    fresh
  }

  /// Removes the current box and retires it, returning the old pointer.
  ///
  /// The pointer stays valid until the slot is closed or dropped.
  pub fn swap_out(&self) -> *mut T {
    let old = self.current.swap(ptr::null_mut(), Ordering::AcqRel);
    if !old.is_null() {
      self.retire(old);
    }
    old
  }

  /// Removes the current box and every retired box into the returned list.
  ///
  /// The caller must guarantee that no other thread can load, replace or take
  /// the slot concurrently, because their pointers would otherwise escape the
  /// returned list.
  pub fn close(&self) -> Vec<Box<T>> {
    let current = self.current.swap(ptr::null_mut(), Ordering::AcqRel);
    let mut out = Vec::new();
    if !current.is_null() {
      // SAFETY: the swap gave this call the only handle to the current box.
      out.push(unsafe { Box::from_raw(current) });
    }
    let mut node = self.retired.swap(ptr::null_mut(), Ordering::AcqRel);
    let mut drained = 0;
    while !node.is_null() {
      // SAFETY: every retired node comes from `Box::into_raw` in `retire`.
      let boxed = unsafe { Box::from_raw(node) };
      node = boxed.next;
      // SAFETY: the retired node owned exactly one box.
      out.push(unsafe { Box::from_raw(boxed.value) });
      drained += 1;
    }
    if drained != 0 {
      self.retired_len.fetch_sub(drained, Ordering::AcqRel);
    }
    out
  }

  /// Number of replaced boxes the slot still keeps alive for readers.
  #[inline]
  pub fn retired_len(&self) -> usize {
    self.retired_len.load(Ordering::Acquire)
  }

  /// Releases every retired box and returns how many were freed.
  ///
  /// The caller must guarantee that no reader still holds a pointer loaded
  /// before this call, exactly like [`Self::close`].
  pub fn trim_retired(&self) -> usize {
    let mut node = self.retired.swap(ptr::null_mut(), Ordering::AcqRel);
    let mut freed = 0;
    while !node.is_null() {
      // SAFETY: the swap handed this call exclusive ownership of every node.
      let boxed = unsafe { Box::from_raw(node) };
      node = boxed.next;
      let value = boxed.value;
      // SAFETY: the retired node owned exactly one box.
      drop(unsafe { Box::from_raw(value) });
      freed += 1;
    }
    if freed != 0 {
      self.retired_len.fetch_sub(freed, Ordering::AcqRel);
    }
    freed
  }

  /// Pushes `value` onto the retire list.
  fn retire(&self, value: *mut T) {
    let node = Box::into_raw(Box::new(Retired {
      value,
      next: ptr::null_mut(),
    }));
    // Reserve the count before publishing the node so a concurrent `trim_retired`
    // or `close` that unlinks it immediately can never underflow `retired_len`.
    self.retired_len.fetch_add(1, Ordering::AcqRel);
    let mut head = self.retired.load(Ordering::Relaxed);
    loop {
      // SAFETY: `node` is a fresh shell this call owns until the
      // compare-exchange publishes it.
      unsafe { (*node).next = head };
      match self
        .retired
        .compare_exchange_weak(head, node, Ordering::Release, Ordering::Relaxed)
      {
        Ok(_) => return,
        Err(cur) => head = cur,
      }
    }
  }
}

impl<T> Drop for RetireSlot<T> {
  fn drop(&mut self) {
    let current = *self.current.get_mut();
    if !current.is_null() {
      // SAFETY: the slot owns the current box and no other thread reaches it.
      drop(unsafe { Box::from_raw(current) });
    }
    let mut node = *self.retired.get_mut();
    while !node.is_null() {
      // SAFETY: every retired node comes from `Box::into_raw` in `retire`.
      let boxed = unsafe { Box::from_raw(node) };
      node = boxed.next;
      // SAFETY: the retired node owned exactly one box.
      drop(unsafe { Box::from_raw(boxed.value) });
    }
  }
}
