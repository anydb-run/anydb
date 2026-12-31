use std::collections::BTreeMap;

use wsieve::{Error, WSieve};

struct XorShift64(u64);

impl XorShift64 {
  fn next(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }
}

#[test]
fn reject_invalid_limits() {
  assert_eq!(
    WSieve::<u64, u64>::try_new(0, 10).unwrap_err(),
    Error::ZeroLimit
  );
  assert_eq!(
    WSieve::<u64, u64>::try_new(10, 0).unwrap_err(),
    Error::ZeroLimit
  );
  assert_eq!(
    WSieve::<u64, u64>::try_new(0, 0).unwrap_err(),
    Error::ZeroLimit
  );
  assert_eq!(
    WSieve::<u64, u64>::try_new(u32::MAX as usize + 1, 10).unwrap_err(),
    Error::CapacityOverflow
  );
  // Maximum addressable entry limit succeeds without preallocating u32::MAX slots.
  let ok = WSieve::<u64, u64>::try_new(u32::MAX as usize, usize::MAX).unwrap();
  assert_eq!(ok.max_entry(), u32::MAX as usize);
  assert_eq!(ok.max_weight(), usize::MAX);
}

#[test]
fn reject_oversized_without_mutation() {
  let mut cache = WSieve::try_new(4, 100).unwrap();
  cache.insert(String::from("a"), 1u32, 40).unwrap();
  cache.insert(String::from("b"), 2u32, 40).unwrap();

  // New insert exceeding max_weight leaves cache untouched.
  assert_eq!(
    cache.insert(String::from("c"), 3u32, 101),
    Err(Error::WeightExceedsMax)
  );
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.weight(), 80);
  assert_eq!(cache.peek("a"), Some(&1));
  assert_eq!(cache.peek("b"), Some(&2));
  assert!(!cache.contains("c"));

  // Updating an existing key with weight > max_weight leaves existing entry intact.
  assert_eq!(
    cache.insert(String::from("a"), 99u32, 101),
    Err(Error::WeightExceedsMax)
  );
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.weight(), 80);
  assert_eq!(cache.peek("a"), Some(&1));
  assert_eq!(cache.peek("b"), Some(&2));

  // Callback variant also rejects cleanly without invoking on_evict.
  let mut called = false;
  assert_eq!(
    cache.insert_on_evict(String::from("b"), 88u32, 150, |_, _, _| {
      called = true;
    }),
    Err(Error::WeightExceedsMax)
  );
  assert!(!called);
  assert_eq!(cache.peek("b"), Some(&2));
  assert_eq!(cache.weight(), 80);
}

#[test]
fn update_weight_accounting_and_eviction() {
  let mut cache = WSieve::try_new(4, 100).unwrap();
  cache.insert("a", 1, 30).unwrap();
  cache.insert("b", 2, 30).unwrap();
  cache.insert("c", 3, 30).unwrap();
  assert_eq!(cache.weight(), 90);

  // Growing "b" from 30 to 70 requires total 130 > 100, so "a" must be evicted.
  let out = cache.insert("b", 20, 70).unwrap();
  assert_eq!(out.replaced, Some(("b", 2, 30)));
  assert_eq!(out.evicted_li, vec![("a", 1, 30)]);
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.weight(), 100);
  assert_eq!(cache.peek("b"), Some(&20));
  assert_eq!(cache.peek("c"), Some(&3));
  assert!(!cache.contains("a"));

  // Shrinking "b" from 70 to 10 never triggers eviction.
  let out = cache.insert("b", 200, 10).unwrap();
  assert_eq!(out.replaced, Some(("b", 20, 70)));
  assert!(out.evicted_li.is_empty());
  assert_eq!(cache.weight(), 40);
  assert_eq!(cache.len(), 2);
}

#[test]
fn scan_resistance_second_chance() {
  let mut cache = WSieve::try_new(4, 4).unwrap();
  for k in 0..4u32 {
    cache.insert(k, k * 10, 1).unwrap();
  }
  // Access hot keys 0 and 1.
  assert_eq!(cache.get(&0), Some(&0));
  assert_eq!(cache.get(&1), Some(&10));

  // Sequential scan of 2 cold items evicts cold 2 and 3 while keeping hot 0 and 1.
  let out1 = cache.insert(100, 1000, 1).unwrap();
  assert_eq!(out1.evicted_li, vec![(2, 20, 1)]);
  let out2 = cache.insert(101, 1010, 1).unwrap();
  assert_eq!(out2.evicted_li, vec![(3, 30, 1)]);

  assert!(cache.contains(&0));
  assert!(cache.contains(&1));
  assert!(cache.contains(&100));
  assert!(cache.contains(&101));
}

#[test]
fn zero_weight_entries_bounded_by_max_entry() {
  let mut cache = WSieve::try_new(3, 10).unwrap();
  for k in 0..10u32 {
    let out = cache.insert(k, k, 0).unwrap();
    if k < 3 {
      assert!(out.evicted_li.is_empty());
    } else {
      assert_eq!(out.evicted_li.len(), 1);
    }
    assert!(cache.len() <= cache.max_entry());
    assert_eq!(cache.weight(), 0);
  }
  assert_eq!(cache.len(), 3);
}

#[test]
fn free_list_reuse_and_clear_cycles() {
  let mut cache = WSieve::try_new(8, 100).unwrap();
  for round in 0..20u32 {
    for k in 0..8u32 {
      cache.insert(round * 100 + k, k, 10).unwrap();
    }
    assert_eq!(cache.len(), 8);
    assert_eq!(cache.weight(), 80);

    for k in (0..8u32).step_by(2) {
      let removed = cache.remove(&(round * 100 + k));
      assert_eq!(removed, Some((round * 100 + k, k, 10)));
    }
    assert_eq!(cache.len(), 4);
    assert_eq!(cache.weight(), 40);

    cache.shrink_to_fit();
    assert_eq!(cache.iter().count(), 4);

    for k in 0..4u32 {
      cache.insert(round * 100 + 50 + k, k + 50, 15).unwrap();
    }
    assert_eq!(cache.len(), 8);
    assert_eq!(cache.weight(), 100);

    if round % 3 == 0 {
      cache.clear();
      assert!(cache.is_empty());
      assert_eq!(cache.weight(), 0);
      assert_eq!(cache.iter().count(), 0);
      cache.shrink_to_fit();
    }
  }
}

#[test]
fn fuzz_dual_limit_invariants_against_model() {
  let max_entry = 64usize;
  let max_weight = 512usize;
  let mut cache = WSieve::<u32, u32>::try_new(max_entry, max_weight).unwrap();
  let mut model = BTreeMap::<u32, (u32, usize)>::new();
  let mut rng = XorShift64(0xCAFE_BABE_1234_5678);

  for step in 0..50_000u32 {
    let op = rng.next() % 100;
    let key = (rng.next() % 180) as u32;

    match op {
      0..=44 => {
        // Insert or update with valid or oversized weight.
        let weight = if step % 97 == 0 {
          max_weight + 1 + (rng.next() as usize % 32)
        } else {
          rng.next() as usize % 128
        };
        let val = step;
        let res = cache.insert(key, val, weight);
        if weight > max_weight {
          assert_eq!(res, Err(Error::WeightExceedsMax));
        } else {
          let out = res.unwrap();
          if let Some((old_k, old_v, old_w)) = out.replaced {
            assert_eq!(old_k, key);
            assert_eq!(model.remove(&old_k), Some((old_v, old_w)));
          }
          for (ek, ev, ew) in out.evicted_li {
            assert_eq!(model.remove(&ek), Some((ev, ew)));
          }
          assert!(model.insert(key, (val, weight)).is_none());
        }
      }
      45..=74 => {
        // Hit via get / get_mut.
        if op % 2 == 0 {
          assert_eq!(cache.get(&key), model.get(&key).map(|(v, _)| v));
        } else if let Some(v) = cache.get_mut(&key) {
          let nv = v.wrapping_add(1);
          *v = nv;
          model.get_mut(&key).unwrap().0 = nv;
        } else {
          assert!(!model.contains_key(&key));
        }
      }
      75..=84 => {
        let removed = cache.remove(&key);
        let expected = model.remove(&key).map(|(v, w)| (key, v, w));
        assert_eq!(removed, expected);
      }
      85..=89 => {
        assert_eq!(cache.peek(&key), model.get(&key).map(|(v, _)| v));
      }
      90..=92 => {
        if let Some((ek, ev, ew)) = cache.evict_one() {
          assert_eq!(model.remove(&ek), Some((ev, ew)));
        } else {
          assert!(model.is_empty());
        }
      }
      93..=95 => {
        let target = rng.next() as usize % max_weight;
        let evicted_li = cache.trim_to_weight(target);
        for (ek, ev, ew) in evicted_li {
          assert_eq!(model.remove(&ek), Some((ev, ew)));
        }
        assert!(cache.weight() <= target);
      }
      96..=97 => {
        let target = rng.next() as usize % max_entry;
        let evicted_li = cache.trim_to_len(target);
        for (ek, ev, ew) in evicted_li {
          assert_eq!(model.remove(&ek), Some((ev, ew)));
        }
        assert!(cache.len() <= target);
      }
      98 => {
        cache.shrink_to_fit();
      }
      _ => {
        cache.clear();
        model.clear();
      }
    }

    let model_weight: usize = model.values().map(|(_, w)| *w).sum();
    assert_eq!(cache.len(), model.len());
    assert_eq!(cache.weight(), model_weight);
    assert!(cache.len() <= max_entry);
    assert!(cache.weight() <= max_weight);

    if step % 1_000 == 0 {
      let mut seen = 0usize;
      for (k, v, w) in cache.iter() {
        assert_eq!(model.get(k), Some(&(*v, w)));
        seen += 1;
      }
      assert_eq!(seen, model.len());
    }
  }
}

#[test]
fn hashed_probe_touch_and_remove_where_keep_second_chance() {
  let mut cache = WSieve::<(u32, String), u64>::try_new(3, 3).unwrap();
  cache.insert((1, String::from("alpha")), 10, 1).unwrap();
  cache.insert((2, String::from("beta")), 20, 1).unwrap();
  cache.insert((3, String::from("gamma")), 30, 1).unwrap();
  assert_eq!(cache.slot_cnt(), 3);

  // `probe_hashed` reads without marking visited; `touch_hashed` refreshes visited.
  let h_beta = WSieve::<(u32, String), u64>::hash_key(&(2, String::from("beta")));
  let h_alpha = WSieve::<(u32, String), u64>::hash_key(&(1, String::from("alpha")));
  assert_eq!(
    cache.probe_hashed(h_beta, |k| k.0 == 2 && k.1 == "beta", |&v| v),
    Some(20)
  );
  assert_eq!(
    cache.touch_hashed_mut(
      h_alpha,
      |k| k.0 == 1 && k.1 == "alpha",
      |v| {
        *v = 11;
        *v
      }
    ),
    Some(11)
  );

  // Inserting a 4th item skips visited (1, "alpha") and evicts unvisited (2, "beta") first.
  let out = cache.insert((4, String::from("delta")), 40, 1).unwrap();
  assert_eq!(out.evicted_li, vec![((2, String::from("beta")), 20, 1)]);
  assert_eq!(
    cache.touch_hashed(h_alpha, |k| k.0 == 1 && k.1 == "alpha", |&v| v),
    Some(11)
  );

  let removed = cache.remove_where(|(id, _), _| *id != 1);
  assert_eq!(removed.len(), 2);
  assert_eq!(cache.len(), 1);
  assert_eq!(cache.weight(), 1);
  assert_eq!(
    cache.probe_hashed(h_alpha, |k| k.0 == 1 && k.1 == "alpha", |&v| v),
    Some(11)
  );
}

#[test]
fn const_and_clamped_constructors_bound_entries() {
  let mut fixed = WSieve::<u64, u64>::with_const_cap::<2>();
  assert_eq!(fixed.max_entry(), 2);
  assert_eq!(fixed.max_weight(), usize::MAX);
  let mut evicted = Vec::new();
  fixed
    .insert_on_evict(1, 10, 0, |k, v, _| evicted.push((k, v)))
    .unwrap();
  fixed
    .insert_on_evict(2, 20, 0, |k, v, _| evicted.push((k, v)))
    .unwrap();
  fixed
    .insert_on_evict(3, 30, 0, |k, v, _| evicted.push((k, v)))
    .unwrap();
  assert_eq!(evicted, vec![(1, 10)]);
  assert_eq!(fixed.len(), 2);

  let mut clamped = WSieve::<u64, u64>::with_capacity_clamped(0);
  assert_eq!(clamped.max_entry(), 1);
  assert_eq!(clamped.max_weight(), usize::MAX);
  clamped.insert(1, 10, 0).unwrap();
  let out = clamped.insert(2, 20, 0).unwrap();
  assert_eq!(out.evicted_li, vec![(1, 10, 0)]);
  assert_eq!(clamped.len(), 1);
}

#[test]
fn peek_mut_updates_value_without_marking_visited() {
  let mut cache = WSieve::<u64, u64>::with_const_cap::<2>();
  cache.insert(1, 10, 0).unwrap();
  cache.insert(2, 20, 0).unwrap();
  *cache.peek_mut(&1).unwrap() = 11;
  assert_eq!(cache.peek(&1), Some(&11));
  // Because `peek_mut` leaves `visited` false, key 1 is still evicted first.
  let out = cache.insert(3, 30, 0).unwrap();
  assert_eq!(out.evicted_li, vec![(1, 11, 0)]);
}
