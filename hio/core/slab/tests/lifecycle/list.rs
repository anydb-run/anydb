//! Behavior of the intrusive chain under strict provenance and Tree Borrows.
//!
//! Every item lives in a stack-pinned array, so `NODE_OFFSET` is non-zero and
//! the `byte_add` / `byte_sub` shift is proven by Miri instead of assumed.

use core::{
  array::from_fn,
  cell::{Cell, RefCell},
  mem::{offset_of, size_of},
  pin::pin,
  ptr::NonNull,
};
use std::panic::{AssertUnwindSafe, catch_unwind};

use hio_slab::{DrainGuard, IntrusiveList, LinkNode, LinkTarget};
use hio_trait::assert_size;

/// Number of stack slots every fixture provides.
const ITEM_N: usize = 32;

#[cfg(target_pointer_width = "64")]
assert_size!(LinkNode, 16);

const _: () = assert!(size_of::<LinkNode>() == 2 * size_of::<usize>());
const _: () = assert!(size_of::<IntrusiveList<Item>>() == 2 * size_of::<usize>());
const _: () = assert!(offset_of!(Item, node) > 0);

/// A stack element whose embedded node sits after a non-zero `tag` field.
#[repr(C)]
struct Item {
  tag: u32,
  node: LinkNode,
  val: Cell<u64>,
}

impl Item {
  fn new(tag: u32) -> Self {
    Self {
      tag,
      node: LinkNode::new(),
      val: Cell::new(0),
    }
  }
}

// SAFETY: `node` is the `LinkNode` field of `Item`, at the offset the trait
// constant reports, and the stack array holding it never moves after pinning.
unsafe impl LinkTarget for Item {
  const NODE_OFFSET: usize = offset_of!(Item, node);
}

/// Returns the address of slot `idx` inside a pin-fixed array.
fn item_at(base: NonNull<Item>, idx: usize) -> NonNull<Item> {
  debug_assert!(idx < ITEM_N);
  // SAFETY: `base` carries provenance over `ITEM_N` contiguous elements and
  // `idx` stays below that bound.
  unsafe { base.byte_add(idx * size_of::<Item>()) }
}

/// Runs `body` with slot 0 of a stack-pinned item array.
fn with_item_li(body: impl FnOnce(NonNull<Item>)) {
  let item_li: [Item; ITEM_N] = from_fn(|idx| Item::new(idx as u32));
  let item_pin = pin!(item_li);
  // SAFETY: `pin!` fixed the array address for the rest of `body`.
  let pad = unsafe { item_pin.get_unchecked_mut() };
  body(NonNull::from(pad).cast::<Item>());
}

/// Reads the tag of `item` through a raw field projection.
fn tag_of(item: NonNull<Item>) -> u32 {
  // SAFETY: `item` addresses a live `Item`.
  unsafe { (&raw const (*item.as_ptr()).tag).read() }
}

/// Reads the payload of `item` through its interior-mutable field.
fn val_of(item: NonNull<Item>) -> u64 {
  // SAFETY: `item` addresses a live `Item` and `.val` is shared-mutable.
  unsafe { (*item.as_ptr()).val.get() }
}

/// Writes the payload of `item` through its interior-mutable field.
fn val_set(item: NonNull<Item>, val: u64) {
  // SAFETY: `item` addresses a live `Item` and `.val` is shared-mutable.
  unsafe { (*item.as_ptr()).val.set(val) };
}

/// Links `item` at the back; the caller keeps it pinned and single-linked.
fn link_back<T: LinkTarget>(list: &mut IntrusiveList<T>, item: NonNull<T>) {
  // SAFETY: `item` lives in a pin-fixed stack slot and is linked at most once.
  unsafe { list.push_back(item) };
}

/// Links `item` at the front; the caller keeps it pinned and single-linked.
fn link_front<T: LinkTarget>(list: &mut IntrusiveList<T>, item: NonNull<T>) {
  // SAFETY: `item` lives in a pin-fixed stack slot and is linked at most once.
  unsafe { list.push_front(item) };
}

/// Unlinks `item`; the caller keeps it pinned while the chain may hold it.
fn unlink<T: LinkTarget>(list: &mut IntrusiveList<T>, item: NonNull<T>) -> bool {
  // SAFETY: `item` is either linked in `list` or owned by the caller with an
  // unlinked node, and it never moves.
  unsafe { list.remove(item) }
}

/// Advances the deterministic pseudo-random removal order.
fn lcg_next(state: u64) -> u64 {
  state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407)
}

/// Builds a shuffled removal order over `ITEM_N` slots.
fn order_shuffle() -> [usize; ITEM_N] {
  let mut order = from_fn(|idx| idx);
  let mut state = 0x9e37_79b9_7f4a_7c15_u64;
  for slot in (1..ITEM_N).rev() {
    state = lcg_next(state);
    let pick = (state >> 33) as usize % (slot + 1);
    order.swap(slot, pick);
  }
  order
}

#[test]
fn push_pop_round_trip() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::default();
    assert!(list.is_empty());
    link_back(&mut list, item_at(base, 0));
    link_back(&mut list, item_at(base, 1));
    link_front(&mut list, item_at(base, 2));
    assert!(!list.is_empty());
    assert_eq!(list.peek_front(), Some(item_at(base, 2)));
    assert_eq!(list.pop_front(), Some(item_at(base, 2)));
    assert_eq!(list.pop_front(), Some(item_at(base, 0)));
    assert_eq!(list.pop_back(), Some(item_at(base, 1)));
    assert_eq!(list.pop_front(), None);
    assert_eq!(list.pop_back(), None);
    assert!(list.is_empty());
  });
}

/// Linking one node twice must be caught before the chain starts pointing at
/// itself; only a debug build carries the assertion, so the case is gated with
/// the assertion it exercises.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "node is already linked")]
fn push_back_twice_trips_the_link_assert() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    let item = item_at(base, 0);
    link_back(&mut list, item);
    // A sole node keeps its own links empty, so the two node-level checks pass
    // and only the chain-level identity check can reject the repeat.
    link_back(&mut list, item);
  });
}

#[test]
fn remove_middle_random_order() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    for idx in 0..ITEM_N {
      link_back(&mut list, item_at(base, idx));
    }
    for &idx in &order_shuffle() {
      let item = item_at(base, idx);
      assert!(unlink(&mut list, item), "first remove reports linked");
      assert!(!unlink(&mut list, item), "second remove is idempotent");
    }
    assert!(list.is_empty());
    assert_eq!(list.pop_front(), None);
  });
}

#[test]
fn remove_head_tail_middle() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    for idx in 0..8 {
      link_back(&mut list, item_at(base, idx));
    }
    assert!(unlink(&mut list, item_at(base, 0)), "head unlinks");
    assert!(unlink(&mut list, item_at(base, 7)), "tail unlinks");
    assert!(unlink(&mut list, item_at(base, 3)), "middle unlinks");
    assert!(!unlink(&mut list, item_at(base, 3)), "unlinked is inert");
    for want in [1_u32, 2, 4, 5, 6] {
      let item = list.pop_front().expect("slot is queued");
      assert_eq!(tag_of(item), want);
    }
    assert!(list.is_empty());
  });
}

#[test]
fn remove_idempotent_unlinked() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    link_back(&mut list, item_at(base, 0));
    assert!(
      !unlink(&mut list, item_at(base, 2)),
      "never linked is inert"
    );
    assert!(unlink(&mut list, item_at(base, 0)));
    assert!(!unlink(&mut list, item_at(base, 0)));
    assert!(list.is_empty());
    assert_eq!(list.pop_back(), None);
  });
}

#[test]
fn payload_through_ptr() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    link_back(&mut list, item_at(base, 0));
    link_back(&mut list, item_at(base, 1));
    let first = list.pop_front().expect("slot is queued");
    assert_eq!(tag_of(first), 0);
    val_set(first, 41);
    assert_eq!(val_of(first), 41);

    link_back(&mut list, item_at(base, 2));
    let tail = list.pop_back().expect("slot is queued");
    val_set(tail, 7);
    assert_eq!(val_of(tail), 7);
    assert_eq!(tag_of(tail), 2);
    assert_eq!(list.peek_front().map(tag_of), Some(1));
  });
}

#[test]
fn detach_all_split() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    assert!(list.detach_all().is_empty());
    for idx in 0..8 {
      link_back(&mut list, item_at(base, idx));
    }
    let mut split = list.detach_all();
    assert!(list.is_empty());
    assert_eq!(split.pop_front().map(tag_of), Some(0));
    assert_eq!(split.pop_back().map(tag_of), Some(7));
    for want in [1_u32, 2, 3, 4, 5, 6] {
      assert_eq!(split.pop_front().map(tag_of), Some(want));
    }
    assert!(split.is_empty());
  });
}

#[test]
fn drain_reentrant_push() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    for idx in 0..4 {
      link_back(&mut list.borrow_mut(), item_at(base, idx));
    }
    let mut sentinel = pin!(LinkNode::new());
    // SAFETY: `sentinel` is pinned for the test and no other drain guard exists.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    // The sentinel sits at the tail, so the drain walks the chain front to back.
    let mut got_li = [0_u32; 4];
    let mut seen = 0;
    while let Some(item) = drain.pop_next() {
      got_li[seen] = tag_of(item);
      seen += 1;
      if seen == 1 {
        // The new node lands after the sentinel and stays queued for later.
        link_back(&mut list.borrow_mut(), item_at(base, 4));
      }
    }
    assert_eq!(seen, 4);
    assert_eq!(got_li, [0, 1, 2, 3]);
    drop(drain);
    assert_eq!(list.borrow_mut().pop_back().map(tag_of), Some(4));
    assert!(list.borrow_mut().is_empty());
  });
}

#[test]
fn drain_reentrant_remove() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    for idx in 0..8 {
      link_back(&mut list.borrow_mut(), item_at(base, idx));
    }
    let mut sentinel = pin!(LinkNode::new());
    // SAFETY: `sentinel` is pinned for the test and no other drain guard exists.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    let mut got_li = [0_u32; 7];
    let mut seen = 0;
    while let Some(item) = drain.pop_next() {
      got_li[seen] = tag_of(item);
      seen += 1;
      if seen == 1 {
        // Removing a not-yet-popped node ahead of the sentinel is safe here.
        assert!(unlink(&mut list.borrow_mut(), item_at(base, 5)));
      }
    }
    assert_eq!(seen, 7);
    assert_eq!(got_li, [0, 1, 2, 3, 4, 6, 7]);
    drop(drain);
    assert!(list.borrow_mut().is_empty());
  });
}

#[test]
fn drain_early_break() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    for idx in 0..4 {
      link_back(&mut list.borrow_mut(), item_at(base, idx));
    }
    let mut sentinel = pin!(LinkNode::new());
    // SAFETY: `sentinel` is pinned for the test and no other drain guard exists.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    assert_eq!(drain.pop_next().map(tag_of), Some(0));
    drop(drain);
    for want in [1_u32, 2, 3] {
      assert_eq!(list.borrow_mut().pop_front().map(tag_of), Some(want));
    }
    assert!(list.borrow_mut().is_empty());

    // Draining an empty chain yields nothing and the sentinel unlinks on drop.
    let mut empty_sentinel = pin!(LinkNode::new());
    // SAFETY: `empty_sentinel` is pinned for the rest of the test and the chain
    // holds no live node.
    let mut empty_drain = unsafe { DrainGuard::new(&list, empty_sentinel.as_mut()) };
    assert_eq!(empty_drain.pop_next(), None);
    drop(empty_drain);
    assert!(list.borrow_mut().is_empty());
  });
}

#[test]
fn drain_panic_unwind() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    for idx in 0..4 {
      link_back(&mut list.borrow_mut(), item_at(base, idx));
    }
    let caught = catch_unwind(AssertUnwindSafe(|| {
      let mut sentinel = pin!(LinkNode::new());
      // SAFETY: `sentinel` is pinned inside this scope, and the guard drops
      // during the unwind below.
      let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
      let first = drain.pop_next().expect("slot is queued");
      assert_eq!(tag_of(first), 0);
      // This node lands after the sentinel and must survive the guard drop.
      link_back(&mut list.borrow_mut(), item_at(base, 4));
      panic!("callback failure");
    }));
    assert!(caught.is_err());

    let mut list_ref = list.borrow_mut();
    for want in [1_u32, 2, 3] {
      assert_eq!(list_ref.pop_front().map(tag_of), Some(want));
    }
    assert_eq!(list_ref.pop_back().map(tag_of), Some(4));
    assert!(list_ref.is_empty());
  });
}

#[test]
fn drain_reentrant_push_on_last_and_remove() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    link_back(&mut list.borrow_mut(), item_at(base, 0));
    let mut sentinel = pin!(LinkNode::new());
    // SAFETY: `sentinel` is pinned for this pass and no other guard exists.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    let last = drain.pop_next().expect("slot is queued");
    assert_eq!(tag_of(last), 0);
    // The pushed node lands behind the sentinel, so this pass ends.
    link_back(&mut list.borrow_mut(), item_at(base, 1));
    assert_eq!(drain.pop_next(), None);
    drop(drain);

    // SAFETY: the previous drop unlinked the sentinel and it stays pinned.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    // A callback may remove the queued node before the next pop.
    assert!(unlink(&mut list.borrow_mut(), item_at(base, 1)));
    assert_eq!(drain.pop_next(), None);
    drop(drain);
    assert!(list.borrow_mut().is_empty());
  });
}

#[test]
fn drain_reuse_sentinel() {
  with_item_li(|base| {
    let list = RefCell::new(IntrusiveList::<Item>::new());
    link_back(&mut list.borrow_mut(), item_at(base, 0));
    link_back(&mut list.borrow_mut(), item_at(base, 1));
    let mut sentinel = pin!(LinkNode::new());
    // SAFETY: `sentinel` is pinned for both passes and no other guard exists.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    assert_eq!(drain.pop_next().map(tag_of), Some(0));
    drop(drain);
    assert_eq!(list.borrow_mut().pop_front().map(tag_of), Some(1));

    link_back(&mut list.borrow_mut(), item_at(base, 2));
    // SAFETY: the previous drop unlinked the same pinned sentinel.
    let mut drain = unsafe { DrainGuard::new(&list, sentinel.as_mut()) };
    assert_eq!(drain.pop_next().map(tag_of), Some(2));
    assert_eq!(drain.pop_next(), None);
    drop(drain);
    assert!(list.borrow_mut().is_empty());
  });
}

#[test]
fn remove_after_pop_front_back() {
  with_item_li(|base| {
    let mut list = IntrusiveList::<Item>::new();
    link_back(&mut list, item_at(base, 0));
    link_back(&mut list, item_at(base, 1));
    link_back(&mut list, item_at(base, 2));
    let front = list.pop_front().expect("slot is queued");
    let back = list.pop_back().expect("slot is queued");
    assert!(!unlink(&mut list, front), "popped front is inert");
    assert!(!unlink(&mut list, back), "popped back is inert");
    assert_eq!(list.pop_front().map(tag_of), Some(1));
    assert!(list.is_empty());
  });
}
