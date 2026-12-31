use std::{
  cell::Cell,
  panic::{AssertUnwindSafe, catch_unwind},
};

use s3fifo::S3Fifo;

struct Value<'a> {
  drops: &'a Cell<usize>,
  fail: bool,
}

impl Drop for Value<'_> {
  fn drop(&mut self) {
    self.drops.set(self.drops.get() + 1);
    if self.fail {
      panic!("injected drop failure for the second key");
    }
  }
}

#[test]
fn capacity_two_replacement_unwind_keeps_eviction_reachable() {
  let counts = [const { Cell::new(0) }; 5];
  let value = |id: usize| Value {
    drops: &counts[id],
    fail: id == 1,
  };
  let mut cache = S3Fifo::new(2);
  assert!(cache.insert(1, value(0), 1));
  assert!(cache.insert(2, value(1), 1));
  let result = catch_unwind(AssertUnwindSafe(|| cache.insert(1, value(2), 2)));
  assert!(result.is_err());
  assert_eq!(counts[1].get(), 1);
  assert_eq!(counts[2].get(), 1);
  assert_eq!(cache.len(), 1);
  assert_eq!(cache.used_byte(), 1);
  assert!(cache.peek(&1).is_some());
  assert!(cache.peek(&2).is_none());

  // The restored weight must force key 1 out before key 3 fills the cache.
  assert!(cache.insert(3, value(3), 2));
  assert!(cache.remove(&1).is_none());
  assert!(cache.peek(&3).is_some());
  assert_eq!(cache.used_byte(), 2);
  cache.set_max_byte(1);
  assert!(cache.get(&3).is_none());
  assert_eq!(cache.used_byte(), 0);
  assert!(cache.is_empty());
  assert!(cache.insert(1, value(4), 1));
  assert!(cache.get(&1).is_some());
  cache.clear();
  drop(cache);
  assert!(counts.iter().all(|n| n.get() == 1));
}
