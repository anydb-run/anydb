//! Intrusive doubly linked node chain with a re-entrancy safe drain cursor.
//!
//! Linking and unlinking only touch raw fields through `&raw const` /
//! `&raw mut` projections, so no intermediate reference to a node is formed and
//! a target pointer keeps the provenance of the whole allocation.

use core::{
  cell::{RefCell, UnsafeCell},
  marker::{PhantomData, PhantomPinned},
  pin::Pin,
  ptr::NonNull,
};

/// A node embedded in a `LinkTarget`.
///
/// The payload sits behind `UnsafeCell` and is only reached through raw field
/// projection, so the list never forms a reference to a link field.
#[repr(C)]
pub struct LinkNode {
  inner: UnsafeCell<LinkInner>,
}

/// Previous and next pointer of one link node.
#[repr(C)]
struct LinkInner {
  prev: Option<NonNull<LinkNode>>,
  next: Option<NonNull<LinkNode>>,
  _pin: PhantomPinned,
}

impl LinkNode {
  /// Creates an unlinked node.
  #[inline]
  pub const fn new() -> Self {
    Self {
      inner: UnsafeCell::new(LinkInner {
        prev: None,
        next: None,
        _pin: PhantomPinned,
      }),
    }
  }
}

impl Default for LinkNode {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// A type that embeds a `LinkNode` at a fixed byte offset.
///
/// # Safety
///
/// `NODE_OFFSET` must be the byte offset of a `LinkNode` field inside `Self`,
/// that field must stay at this offset for the whole life of the value, and a
/// value must not move while it is linked.
pub unsafe trait LinkTarget: Sized {
  /// Byte offset of the embedded `LinkNode` inside `Self`.
  const NODE_OFFSET: usize;
}

/// Returns the raw link payload of `node`.
#[inline]
unsafe fn inner_of(node: NonNull<LinkNode>) -> *mut LinkInner {
  // SAFETY: `node` addresses a live `LinkNode`, and projecting `.inner` through
  // a raw pointer creates no reference.
  unsafe { UnsafeCell::raw_get(&raw const (*node.as_ptr()).inner) }
}

/// Reads the previous pointer of `node`.
#[inline]
unsafe fn prev_of(node: NonNull<LinkNode>) -> Option<NonNull<LinkNode>> {
  // SAFETY: `node` is a live link node and `Option<NonNull>` is `Copy`.
  unsafe { (&raw const (*inner_of(node)).prev).read() }
}

/// Reads the next pointer of `node`.
#[inline]
unsafe fn next_of(node: NonNull<LinkNode>) -> Option<NonNull<LinkNode>> {
  // SAFETY: `node` is a live link node and `Option<NonNull>` is `Copy`.
  unsafe { (&raw const (*inner_of(node)).next).read() }
}

/// Writes the previous pointer of `node`.
#[inline]
unsafe fn set_prev(node: NonNull<LinkNode>, prev: Option<NonNull<LinkNode>>) {
  // SAFETY: `node` is a live link node; `write` replaces a `Copy` value.
  unsafe { (&raw mut (*inner_of(node)).prev).write(prev) };
}

/// Writes the next pointer of `node`.
#[inline]
unsafe fn set_next(node: NonNull<LinkNode>, next: Option<NonNull<LinkNode>>) {
  // SAFETY: `node` is a live link node; `write` replaces a `Copy` value.
  unsafe { (&raw mut (*inner_of(node)).next).write(next) };
}

/// Clears both pointers of `node`, restoring the unlinked state.
#[inline]
unsafe fn clear_link(node: NonNull<LinkNode>) {
  // SAFETY: `node` is a live link node owned by the caller.
  unsafe { set_prev(node, None) };
  // SAFETY: `node` is the same live link node.
  unsafe { set_next(node, None) };
}

/// Shifts a target pointer to its embedded link node.
///
/// # Safety
///
/// `target` must point to a live `T` value whose embedded `LinkNode` sits at
/// `NODE_OFFSET`.
#[inline]
unsafe fn node_of<T: LinkTarget>(target: NonNull<T>) -> NonNull<LinkNode> {
  // SAFETY: `NODE_OFFSET` names the embedded `LinkNode`, so the shifted pointer
  // stays inside the `T` allocation and keeps its provenance.
  unsafe { target.byte_add(T::NODE_OFFSET).cast::<LinkNode>() }
}

/// Shifts a link node back to its enclosing target.
#[inline]
unsafe fn target_of<T: LinkTarget>(node: NonNull<LinkNode>) -> NonNull<T> {
  // SAFETY: `node` was produced by `node_of` from a `T` pointer, so subtracting
  // the same offset returns the enclosing target with full provenance.
  unsafe { node.byte_sub(T::NODE_OFFSET).cast::<T>() }
}

/// Doubly linked chain of `T` nodes.
///
/// The chain never owns its elements; it only rewires the embedded `LinkNode`
/// of every element, so removing an element does not drop it.
pub struct IntrusiveList<T: LinkTarget> {
  head: Option<NonNull<LinkNode>>,
  tail: Option<NonNull<LinkNode>>,
  _marker: PhantomData<*mut T>,
}

impl<T: LinkTarget> IntrusiveList<T> {
  /// Creates an empty chain.
  #[inline]
  pub const fn new() -> Self {
    Self {
      head: None,
      tail: None,
      _marker: PhantomData,
    }
  }

  /// Returns whether the chain holds no node.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.head.is_none()
  }

  /// Returns the front target without unlinking it.
  #[inline]
  pub fn peek_front(&self) -> Option<NonNull<T>> {
    let head = self.head?;
    // SAFETY: `head` is a linked node, so shifting back by `NODE_OFFSET`
    // returns its enclosing target inside the same allocation.
    Some(unsafe { target_of::<T>(head) })
  }

  /// Links `node` as the new head.
  #[inline]
  unsafe fn link_head(&mut self, node: NonNull<LinkNode>) {
    // SAFETY: `node` is a live unlinked node owned by the caller.
    unsafe {
      debug_assert!(prev_of(node).is_none(), "node is already linked");
      debug_assert!(next_of(node).is_none(), "node is already linked");
      debug_assert!(self.head != Some(node), "node is already linked");
    }
    match self.head {
      Some(head) => {
        // SAFETY: `head` and `node` are live nodes; `node` becomes the head.
        unsafe {
          set_prev(head, Some(node));
          set_next(node, Some(head));
        }
      }
      None => self.tail = Some(node),
    }
    self.head = Some(node);
  }

  /// Links `node` as the new tail.
  #[inline]
  unsafe fn link_tail(&mut self, node: NonNull<LinkNode>) {
    // SAFETY: `node` is a live unlinked node owned by the caller.
    unsafe {
      debug_assert!(prev_of(node).is_none(), "node is already linked");
      debug_assert!(next_of(node).is_none(), "node is already linked");
      debug_assert!(self.tail != Some(node), "node is already linked");
    }
    match self.tail {
      Some(tail) => {
        // SAFETY: `tail` and `node` are live nodes; `node` becomes the tail.
        unsafe {
          set_next(tail, Some(node));
          set_prev(node, Some(tail));
        }
      }
      None => self.head = Some(node),
    }
    self.tail = Some(node);
  }

  /// Unlinks `node` from the chain and clears its own pointer.
  #[inline]
  unsafe fn unlink_raw(&mut self, node: NonNull<LinkNode>) {
    // SAFETY: `node` is a live node of this chain.
    let prev = unsafe { prev_of(node) };
    // SAFETY: `node` is a live node of this chain.
    let next = unsafe { next_of(node) };
    match prev {
      // SAFETY: `prev` is live, so its `next` must now skip `node`.
      Some(prev) => unsafe { set_next(prev, next) },
      None => self.head = next,
    }
    match next {
      // SAFETY: `next` is live, so its `prev` must now skip `node`.
      Some(next) => unsafe { set_prev(next, prev) },
      None => self.tail = prev,
    }
    // SAFETY: `node` is detached, so clearing its own pointer is sound.
    unsafe { clear_link(node) };
  }

  /// Appends `target` after the current tail.
  ///
  /// # Safety
  ///
  /// `target` must stay pinned and be unlinked from every other chain while it
  /// is linked here.
  #[inline]
  pub unsafe fn push_back(&mut self, target: NonNull<T>) {
    // SAFETY: the caller keeps `target` pinned and unlinked.
    let node = unsafe { node_of(target) };
    // SAFETY: `node` belongs to `target`, which the caller keeps pinned.
    unsafe { self.link_tail(node) };
  }

  /// Inserts `target` before the current head.
  ///
  /// # Safety
  ///
  /// `target` must stay pinned and be unlinked from every other chain while it
  /// is linked here.
  #[inline]
  pub unsafe fn push_front(&mut self, target: NonNull<T>) {
    // SAFETY: the caller keeps `target` pinned and unlinked.
    let node = unsafe { node_of(target) };
    // SAFETY: `node` belongs to `target`, which the caller keeps pinned.
    unsafe { self.link_head(node) };
  }

  /// Unlinks and returns the front target.
  #[inline]
  pub fn pop_front(&mut self) -> Option<NonNull<T>> {
    let head = self.head?;
    // SAFETY: `head` belongs to this chain, so unlinking it only rewires live
    // raw pointers.
    unsafe { self.unlink_raw(head) };
    // SAFETY: `head` was linked, so it came from a `node_of` shift.
    Some(unsafe { target_of::<T>(head) })
  }

  /// Unlinks and returns the back target.
  #[inline]
  pub fn pop_back(&mut self) -> Option<NonNull<T>> {
    let tail = self.tail?;
    // SAFETY: `tail` belongs to this chain, so unlinking it only rewires live
    // raw pointers.
    unsafe { self.unlink_raw(tail) };
    // SAFETY: `tail` was linked, so it came from a `node_of` shift.
    Some(unsafe { target_of::<T>(tail) })
  }

  /// Unlinks `target` in constant time.
  ///
  /// Returns `false` when the node is unlinked and the chain head does not name
  /// it, which makes the call idempotent.
  ///
  /// # Safety
  ///
  /// `target` must stay pinned, and its embedded node must either be linked in
  /// `self` or be owned by the caller with unlinked pointer.
  #[inline]
  pub unsafe fn remove(&mut self, target: NonNull<T>) -> bool {
    // SAFETY: the caller keeps `target` pinned and owns its embedded node.
    let node = unsafe { node_of(target) };
    // SAFETY: `node` is embedded in the pinned `target`.
    let prev = unsafe { prev_of(node) };
    // SAFETY: same live node, and `Option<NonNull>` is `Copy`.
    let next = unsafe { next_of(node) };
    if prev.is_none() && next.is_none() && self.head != Some(node) {
      return false;
    }
    // SAFETY: `node` is linked here, or the caller owns it unlinked.
    unsafe { self.unlink_raw(node) };
    true
  }

  /// Takes the whole chain in constant time, leaving `self` empty.
  #[inline]
  pub fn detach_all(&mut self) -> Self {
    Self {
      head: self.head.take(),
      tail: self.tail.take(),
      _marker: PhantomData,
    }
  }

  /// Links `sentinel` as the tail of the chain.
  ///
  /// Entries ahead of the sentinel drain in FIFO order from `head` until
  /// `head == sentinel`, while a later `push_back` lands behind the sentinel
  /// and stays queued after the drain. The sentinel is not embedded in a `T`,
  /// so `is_empty()` reports `false` while it is linked even when no user item
  /// remains.
  ///
  /// # Safety
  ///
  /// `sentinel` must stay pinned, be unlinked, and outlive every drain guard
  /// that uses it, and only one sentinel may be active at a time. While the
  /// sentinel is linked, the caller must not invoke `detach_all`, `peek_*`,
  /// `pop_*`, or `push_front` on this chain; keep them off it until
  /// `remove_sentinel` unlinks the sentinel.
  #[inline]
  unsafe fn push_sentinel(&mut self, sentinel: NonNull<LinkNode>) {
    // SAFETY: the caller keeps `sentinel` pinned and unlinked, so it can serve
    // as the drain cursor of this chain.
    unsafe { self.link_tail(sentinel) };
  }

  /// Unlinks and returns the front node queued ahead of `sentinel`.
  ///
  /// Entries drain in FIFO order from `head` until `head == sentinel`, so the
  /// sentinel itself stays linked and a later drop can remove it cleanly. Nodes
  /// queued after the sentinel are left untouched, which keeps a re-entrant
  /// `push_back` out of the current drain.
  ///
  /// # Safety
  ///
  /// `sentinel` must be linked in `self` by `push_sentinel`, and this call must
  /// not run while another pointer rewires the same chain.
  #[inline]
  unsafe fn pop_before_sentinel(&mut self, sentinel: NonNull<LinkNode>) -> Option<NonNull<T>> {
    let head = self.head?;
    if head == sentinel {
      return None;
    }
    // SAFETY: `head` belongs to this chain ahead of `sentinel`, so unlinking it
    // only rewires live raw pointers and keeps the sentinel linked.
    unsafe { self.unlink_raw(head) };
    // SAFETY: `head` was linked, so it came from a `node_of` shift.
    Some(unsafe { target_of::<T>(head) })
  }

  /// Unlinks `sentinel`, leaving every node queued before and after it linked.
  ///
  /// Nodes ahead of the sentinel stay reachable from the head, which is what an
  /// early drain end leaves behind.
  ///
  /// # Safety
  ///
  /// `sentinel` must be currently linked in `self` by `push_sentinel` (it must
  /// not have been stripped by `detach_all`) and must not be used again until
  /// it is pushed once more.
  #[inline]
  unsafe fn remove_sentinel(&mut self, sentinel: NonNull<LinkNode>) {
    // SAFETY: `sentinel` is linked in this chain, and unlinking it keeps the
    // nodes after it reachable from the head or tail.
    unsafe { self.unlink_raw(sentinel) };
  }
}

impl<T: LinkTarget> Default for IntrusiveList<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Re-entrancy safe drain cursor for an `IntrusiveList` behind a `RefCell`.
///
/// The guard links a pinned sentinel at the tail when it is created. Entries
/// ahead of the sentinel drain in FIFO order from `head` until
/// `head == sentinel`, so `pop_next` only yields nodes queued before the
/// sentinel and a callback may `push_back` a new node behind it without keeping
/// the drain alive forever. A re-entrant `push_front` is forbidden while the
/// guard is active, because it would insert a node ahead of the sentinel and
/// keep the drain going.
pub struct DrainGuard<'a, T: LinkTarget> {
  list: &'a RefCell<IntrusiveList<T>>,
  sentinel: NonNull<LinkNode>,
  _pin: PhantomData<Pin<&'a mut LinkNode>>,
}

impl<'a, T: LinkTarget> DrainGuard<'a, T> {
  /// Creates a drain cursor by linking `sentinel` at the tail of `list`.
  ///
  /// # Safety
  ///
  /// `sentinel` must stay pinned for `'a` and start unlinked. The caller must
  /// not forget the returned guard, because dropping it unlinks the sentinel.
  /// `list` must not be borrowed while the guard drops, and neither the caller
  /// nor a callback may invoke `detach_all`, `peek_*`, `pop_*`, or a re-entrant
  /// `push_front` while draining; `list.borrow().is_empty()` stays `false`
  /// while the sentinel is linked. A re-entrant callback may only call
  /// `push_back` or `remove`.
  #[inline]
  pub unsafe fn new(list: &'a RefCell<IntrusiveList<T>>, sentinel: Pin<&'a mut LinkNode>) -> Self {
    // SAFETY: `sentinel` is pinned for `'a`, so its address stays fixed.
    let node = NonNull::from(unsafe { sentinel.get_unchecked_mut() });
    {
      let mut inner = list.borrow_mut();
      // SAFETY: the caller guarantees an unlinked sentinel and the drain.
      unsafe { inner.push_sentinel(node) };
    }
    Self {
      list,
      sentinel: node,
      _pin: PhantomData,
    }
  }

  /// Unlinks and returns the front target queued before the sentinel.
  ///
  /// Successive calls yield the entries ahead of the sentinel in FIFO order.
  /// The `RefCell` borrow is released before the value is returned, so the
  /// caller may push or remove nodes while draining.
  #[inline]
  pub fn pop_next(&mut self) -> Option<NonNull<T>> {
    let mut inner = self.list.borrow_mut();
    // SAFETY: the sentinel stays linked for the whole guard lifetime.
    let next = unsafe { inner.pop_before_sentinel(self.sentinel) };
    drop(inner);
    next
  }
}

impl<T: LinkTarget> Drop for DrainGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    let mut inner = self.list.borrow_mut();
    // SAFETY: the guard owns the sentinel link, so dropping removes it once.
    unsafe { inner.remove_sentinel(self.sentinel) };
  }
}
