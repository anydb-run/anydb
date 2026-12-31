//! Weak hook registry: upgrade, pruning and stale removal.

use std::rc::Rc;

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
fn upgrade_all_drops_stale_hooks_and_returns_live_ones() {
  let mut li = WeakHookList::<dyn Hook>::new();
  assert!(li.is_empty());
  let live = Rc::new(Owner(7)) as Rc<dyn Hook>;
  let dead = Rc::new(Owner(9)) as Rc<dyn Hook>;
  li.register(Rc::downgrade(&live));
  li.register(Rc::downgrade(&dead));
  drop(dead);
  let live_li = li.upgrade_all();
  assert_eq!(live_li.len(), 1);
  assert_eq!(live_li[0].hit(), 7);
  drop(live_li);
  assert_eq!(
    li.upgrade_all().len(),
    1,
    "the upgrade prunes the stale entry in place"
  );
}

#[test]
fn clear_and_reclaim_release_idle_capacity() {
  let mut li = WeakHookList::<Owner>::new();
  let owner = Rc::new(Owner(1));
  li.register(Rc::downgrade(&owner));
  li.reclaim_idle_with(0);
  let mut out = Vec::new();
  li.upgrade_into(&mut out);
  assert_eq!(out.len(), 1, "a live hook survives a reclaim");
  out.clear();
  drop(owner);
  li.reclaim_idle_with(0);
  assert!(li.is_empty());
  li.register(Rc::downgrade(&Rc::new(Owner(2))));
  li.clear();
  assert!(li.is_empty());
}

#[test]
fn upgrade_into_reuses_scratch_and_keeps_live_hooks_registered() {
  let mut li = WeakHookList::<dyn Hook>::new();
  let live_a = Rc::new(Owner(3)) as Rc<dyn Hook>;
  let dead = Rc::new(Owner(5)) as Rc<dyn Hook>;
  let live_b = Rc::new(Owner(8)) as Rc<dyn Hook>;
  li.register(Rc::downgrade(&live_a));
  li.register(Rc::downgrade(&dead));
  li.register(Rc::downgrade(&live_b));
  drop(dead);

  let mut out = Vec::with_capacity(8);
  let ptr_before = out.as_ptr();
  let cap_before = out.capacity();

  li.upgrade_into(&mut out);
  assert_eq!(out.len(), 2);
  assert_eq!(out[0].hit(), 3);
  assert_eq!(out[1].hit(), 8);
  assert_eq!(out.as_ptr(), ptr_before);
  assert_eq!(out.capacity(), cap_before);
  assert!(
    !li.has_idle_capacity_with(1),
    "capacity matches the live hooks"
  );

  drop(live_a);
  // `out` still holds strong `Rc` handles from the previous upgrade pass, so
  // both owners stay alive until `out` clears them.
  out.clear();
  let upgraded = li.upgrade_all();
  assert_eq!(upgraded.len(), 1);
  assert_eq!(upgraded[0].hit(), 8);
  drop(upgraded);

  li.upgrade_into(&mut out);
  assert_eq!(out.len(), 1);
  assert_eq!(out[0].hit(), 8);
  assert_eq!(out.as_ptr(), ptr_before);
}

#[test]
fn has_idle_capacity_tracks_the_live_hook_set() {
  let mut li = WeakHookList::<Owner>::new();
  let mut owners: Vec<Rc<Owner>> = (0..64u8).map(|idx| Rc::new(Owner(idx))).collect();
  for owner in &owners {
    li.register_rc(owner);
  }
  // The registry serves 64 live hooks, so the large capacity is still needed.
  assert!(!li.has_idle_capacity_with(1));
  owners.truncate(1);
  assert!(
    li.has_idle_capacity_with(1),
    "capacity far beyond the live set is idle"
  );
  li.reclaim_idle_with(1);
  assert!(!li.has_idle_capacity_with(1));
}
