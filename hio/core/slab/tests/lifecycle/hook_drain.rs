//! Weak hook list scratch drain: registration, dead pruning and idle capacity reclaim.

use std::{cell::Cell, rc::Rc};

use hio_slab::WeakHookList;

trait Hook {
  fn hit(&self) -> u8;
}

struct Owner(u8);

impl Hook for Owner {
  fn hit(&self) -> u8 {
    self.0
  }
}

#[test]
fn drain_runs_live_hooks_and_keeps_them_registered() {
  let mut list = WeakHookList::<dyn Hook>::new();
  assert!(list.is_empty());
  let first = Rc::new(Owner(3)) as Rc<dyn Hook>;
  let dead = Rc::new(Owner(5)) as Rc<dyn Hook>;
  let second = Rc::new(Owner(8)) as Rc<dyn Hook>;
  list.register_rc(&first);
  list.register_rc(&dead);
  list.register(Rc::downgrade(&second));
  drop(dead);

  let mut seen = Vec::new();
  list.drain_with(|hook| seen.push(hook.hit()));
  assert_eq!(seen, [3, 8]);
  assert_eq!(list.upgrade_all().len(), 2, "the dead hook is pruned");

  list.drain_with(|hook| seen.push(hook.hit()));
  assert_eq!(seen, [3, 8, 3, 8]);
}

#[test]
fn reclaim_idle_releases_allocations_of_an_empty_list() {
  let mut list = WeakHookList::<Owner>::new();
  let owner_li: Vec<Rc<Owner>> = (0..64u8).map(|idx| Rc::new(Owner(idx))).collect();
  for owner in &owner_li {
    list.register_rc(owner);
  }
  // Every registered hook is still live, so the capacity matches the live set.
  assert!(!list.has_idle_capacity());

  drop(owner_li);
  list.reclaim_idle();
  assert!(list.is_empty());
  assert!(!list.has_idle_capacity());
}

#[test]
fn clear_drops_every_hook() {
  let mut list = WeakHookList::<Owner>::new();
  let owner = Rc::new(Owner(1));
  list.register_rc(&owner);
  list.clear();
  assert!(list.is_empty());
  drop(owner);
  assert!(!list.has_idle_capacity());
}

/// Thread-local allocator probe measuring allocations on the calling thread.
mod alloc_probe {
  use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    thread_local,
  };

  thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  }

  struct Counting;

  // SAFETY: every method forwards to `System` with the caller's layout unchanged.
  unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      }
      // SAFETY: the caller upholds the `GlobalAlloc` contract.
      unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      // SAFETY: the caller upholds the `GlobalAlloc` contract.
      unsafe { System.dealloc(ptr, layout) }
    }
  }

  #[global_allocator]
  static ALLOC: Counting = Counting;

  /// Runs `f` and returns the allocations the calling thread made inside it.
  pub fn probe(f: impl FnOnce()) -> usize {
    ALLOC_CNT.with(|cnt| cnt.set(0));
    COUNTING.with(|flag| flag.set(true));
    f();
    COUNTING.with(|flag| flag.set(false));
    ALLOC_CNT.with(Cell::get)
  }
}

#[test]
fn steady_dispatch_retains_snapshot_capacity_for_live_hooks() {
  for cnt in [8usize, 9, 64] {
    let mut list = WeakHookList::<dyn Fn()>::new();
    let hits: Vec<Rc<Cell<usize>>> = (0..cnt).map(|_| Rc::new(Cell::new(0))).collect();
    let owners: Vec<Rc<dyn Fn()>> = hits
      .iter()
      .map(|hit| {
        let hit = Rc::clone(hit);
        Rc::new(move || hit.set(hit.get() + 1)) as Rc<dyn Fn()>
      })
      .collect();
    for owner in &owners {
      list.register_rc(owner);
    }
    // Warm up the registry and the snapshot buffer before measuring.
    list.drain_with(|hook| hook());
    list.reclaim_idle();

    let allocs = alloc_probe::probe(|| {
      for _ in 0..10_000 {
        list.drain_with(|hook| hook());
        list.reclaim_idle();
      }
    });
    assert_eq!(
      allocs, 0,
      "{cnt} live hooks must dispatch without snapshot allocation or growth"
    );
    for hit in &hits {
      assert_eq!(
        hit.get(),
        10_001,
        "every callback runs once per dispatch round"
      );
    }

    drop(owners);
    list.reclaim_idle();
    assert!(
      !list.has_idle_capacity(),
      "an emptied registry keeps at most IDLE_CAP entries"
    );
  }
}
