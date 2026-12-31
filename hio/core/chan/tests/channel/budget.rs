use std::thread;

use hio_chan::ByteBudget;

#[test]
fn byte_budget_enforces_cap_and_saturating_release() {
  let zero_clamped = ByteBudget::new(0);
  assert_eq!(zero_clamped.cap(), 1);
  assert_eq!(zero_clamped.used(), 0);
  assert!(zero_clamped.try_reserve(0));
  assert!(zero_clamped.try_reserve(1));
  assert!(!zero_clamped.try_reserve(1));
  zero_clamped.release(8);
  assert_eq!(zero_clamped.used(), 0);

  let budget = ByteBudget::new(64);
  assert_eq!(budget.cap(), 64);
  assert!(!budget.try_reserve(65));
  assert!(budget.try_reserve(24));
  assert!(budget.try_reserve(40));
  assert_eq!(budget.used(), 64);
  assert!(!budget.try_reserve(1));
  budget.release(0);
  assert_eq!(budget.used(), 64);
  budget.release(24);
  assert_eq!(budget.used(), 40);
  assert!(budget.try_reserve(24));
  budget.release(64);
  assert_eq!(budget.used(), 0);
}

#[test]
fn byte_budget_concurrent_cas_never_overshoots_or_leaks() {
  let budget = ByteBudget::new(128);
  thread::scope(|scope| {
    for tid in 0..4_usize {
      let handle = budget.clone();
      scope.spawn(move || {
        for iter in 0..20_000_usize {
          let bytes = 7 + ((tid + iter) % 29);
          if handle.try_reserve(bytes) {
            assert!(handle.used() <= handle.cap());
            handle.release(bytes);
          }
        }
      });
    }
  });
  assert_eq!(budget.used(), 0);
}
