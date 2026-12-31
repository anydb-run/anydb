use std::collections::{BTreeMap, BTreeSet};

use aok::{OK, Void};
use fastrand::Rng;
use ihash::{Entry, HashMap, HashMapExt, HashSet, HashSetExt};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn check_map_ops(map: &mut HashMap<u64, u64>, seed: u64) {
  let mut rng = Rng::with_seed(seed);
  let mut oracle = BTreeMap::new();

  for step in 0_u64..10_000 {
    let key = rng.u64(0..512);
    let val = step.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    match rng.u8(0..6) {
      0 => {
        assert_eq!(map.insert(key, val), oracle.insert(key, val));
      }
      1 => match map.entry(key) {
        Entry::Occupied(mut occ) => {
          let oracle_val = oracle.get_mut(&key).unwrap();
          assert_eq!(occ.get(), oracle_val);
          *occ.get_mut() = val;
          *oracle_val = val;
        }
        Entry::Vacant(vac) => {
          assert!(!oracle.contains_key(&key));
          vac.insert(val);
          oracle.insert(key, val);
        }
      },
      2 => {
        if let Entry::Occupied(occ) = map.entry(key) {
          let removed = occ.remove();
          assert_eq!(Some(removed), oracle.remove(&key));
        } else {
          assert!(!oracle.contains_key(&key));
        }
      }
      3 => {
        assert_eq!(map.remove(&key), oracle.remove(&key));
      }
      4 => {
        assert_eq!(map.contains_key(&key), oracle.contains_key(&key));
        assert_eq!(map.get(&key), oracle.get(&key));
      }
      _ => {
        if step % 2000 == 1999 {
          map.clear();
          oracle.clear();
        } else {
          assert_eq!(map.insert(key, val), oracle.insert(key, val));
        }
      }
    }
    assert_eq!(map.len(), oracle.len());
    assert_eq!(map.is_empty(), oracle.is_empty());
  }
}

#[test]
fn hashmap_matches_oracle_10k() -> Void {
  let mut map: HashMap<u64, u64> = HashMap::new();
  check_map_ops(&mut map, 0xA5A5_1234);

  let mut sized: HashMap<u64, u64> = HashMap::with_capacity(64);
  check_map_ops(&mut sized, 0x5A5A_4321);
  OK
}

#[test]
fn hashset_matches_oracle_10k() -> Void {
  let mut rng = Rng::with_seed(0xC0DE_CAFE);
  let mut set: HashSet<u64> = HashSet::new();
  let mut oracle = BTreeSet::new();

  for step in 0_u64..10_000 {
    let key = rng.u64(0..512);
    match rng.u8(0..4) {
      0 | 1 => assert_eq!(set.insert(key), oracle.insert(key)),
      2 => assert_eq!(set.remove(&key), oracle.remove(&key)),
      _ => {
        assert_eq!(set.contains(&key), oracle.contains(&key));
        if step % 2500 == 2499 {
          set.clear();
          oracle.clear();
        }
      }
    }
    assert_eq!(set.len(), oracle.len());
    assert_eq!(set.is_empty(), oracle.is_empty());
  }
  OK
}

#[cfg(feature = "cpu")]
#[test]
fn cpu_collections_match_oracle_10k() -> Void {
  use ihash::cpu::{HashMap as CpuHashMap, HashSet as CpuHashSet};

  let mut rng = Rng::with_seed(0xBEEF_0001);
  let mut map: CpuHashMap<u64, u64> = CpuHashMap::with_capacity(32);
  let mut oracle_map = BTreeMap::new();
  let mut set: CpuHashSet<u64> = CpuHashSet::new();
  let mut oracle_set = BTreeSet::new();

  for step in 0_u64..10_000 {
    let key = rng.u64(0..256);
    match rng.u8(0..3) {
      0 => {
        assert_eq!(map.insert(key, step), oracle_map.insert(key, step));
        assert_eq!(set.insert(key), oracle_set.insert(key));
      }
      1 => {
        assert_eq!(map.remove(&key), oracle_map.remove(&key));
        assert_eq!(set.remove(&key), oracle_set.remove(&key));
      }
      _ => {
        assert_eq!(map.get(&key), oracle_map.get(&key));
        assert_eq!(set.contains(&key), oracle_set.contains(&key));
      }
    }
    assert_eq!(map.len(), oracle_map.len());
    assert_eq!(set.len(), oracle_set.len());
  }
  OK
}
