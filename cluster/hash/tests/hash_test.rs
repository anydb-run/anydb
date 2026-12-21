use core::mem::size_of;

use anydb_cluster_hash::{
  HashErr, MementoHash, NodeId, NodeRing, ShardId, bucket_in, jump_hash,
};
use ihash::{HashMap, HashMapExt};

#[test]
fn error_size_within_limit() {
  assert!(size_of::<HashErr>() <= 96);
}

#[test]
fn jump_and_bucket_in_validation() {
  assert_eq!(jump_hash(42, 0).unwrap_err(), HashErr::InvalidBinCount);
  assert_eq!(bucket_in(b"abc", 0).unwrap_err(), HashErr::InvalidBinCount);
  assert_eq!(jump_hash(99, 1).unwrap(), 0);
  let b = bucket_in(b"tenant:1:table:2", 64).unwrap();
  assert!(b < 64);
  assert_eq!(b, bucket_in(b"tenant:1:table:2", 64).unwrap());
}

#[test]
fn memento_add_remove_and_lifo_restore() {
  assert_eq!(MementoHash::new(0).unwrap_err(), HashErr::EmptyRing);

  let mut m = MementoHash::new(4).unwrap();
  assert_eq!(m.active_len(), 4);
  assert_eq!(m.capacity_len(), 4);

  // Removing tail bucket when memory is empty shrinks b_array_size directly.
  m.remove_bucket(3).unwrap();
  assert_eq!(m.active_len(), 3);
  assert_eq!(m.capacity_len(), 3);
  assert_eq!(m.remove_bucket(3).unwrap_err(), HashErr::BucketNotFound(3));

  // Interior removals follow LIFO restore order.
  m.remove_bucket(1).unwrap();
  m.remove_bucket(0).unwrap();
  assert_eq!(m.active_len(), 1);
  assert!(!m.is_active(0));
  assert!(!m.is_active(1));
  assert!(m.is_active(2));
  assert_eq!(
    m.remove_bucket(2).unwrap_err(),
    HashErr::CannotRemoveLastBucket
  );

  assert_eq!(m.add_bucket().unwrap(), 0);
  assert_eq!(m.add_bucket().unwrap(), 1);
  assert_eq!(m.add_bucket().unwrap(), 3);
  assert_eq!(m.active_len(), 4);
  assert_eq!(m.capacity_len(), 4);
}

#[test]
fn memento_monotonicity_and_minimal_migration() {
  let init_n = 100u32;
  let total_key = 20_000usize;
  let mut m = MementoHash::new(init_n).unwrap();
  let key_li: Vec<String> = (0..total_key).map(|i| format!("key:{i:06}")).collect();
  let before: Vec<u32> = key_li.iter().map(|k| m.bucket(k.as_bytes())).collect();

  // Remove interior node 42: only keys owned by 42 may move.
  m.remove_bucket(42).unwrap();
  let after_rm: Vec<u32> = key_li.iter().map(|k| m.bucket(k.as_bytes())).collect();
  let mut moved_rm = 0usize;
  for (i, (&old, &new)) in before.iter().zip(after_rm.iter()).enumerate() {
    assert_ne!(new, 42, "key {i} mapped to removed bucket");
    if old != 42 {
      assert_eq!(old, new, "surviving key {i} moved from {old} to {new}");
    } else {
      moved_rm += 1;
    }
  }
  let frac_rm = moved_rm as f64 / total_key as f64;
  assert!(
    (0.005..=0.020).contains(&frac_rm),
    "unexpected removal migration fraction {frac_rm}"
  );

  // Add node back: only keys moving to restored node 42 may change.
  let restored = m.add_bucket().unwrap();
  assert_eq!(restored, 42);
  let after_add: Vec<u32> = key_li.iter().map(|k| m.bucket(k.as_bytes())).collect();
  let mut moved_add = 0usize;
  for (i, (&old, &new)) in after_rm.iter().zip(after_add.iter()).enumerate() {
    if new != 42 {
      assert_eq!(old, new, "existing key {i} moved from {old} to {new}");
    } else {
      moved_add += 1;
    }
  }
  assert_eq!(moved_add, moved_rm);
  assert_eq!(before, after_add);
}

#[test]
fn memento_balance_after_churn() {
  let mut m = MementoHash::new(120).unwrap();
  for b in [5, 11, 23, 37, 41, 59, 60, 73, 88, 95, 102, 110, 114, 118, 2, 19, 44, 67, 81, 99] {
    m.remove_bucket(b).unwrap();
  }
  assert_eq!(m.active_len(), 100);

  let total = 50_000usize;
  let mut count_map: HashMap<u32, usize> = HashMap::new();
  for i in 0..total {
    let key = format!("tenant:{i}");
    let b = m.bucket(key.as_bytes());
    assert!(m.is_active(b));
    *count_map.entry(b).or_insert(0) += 1;
  }
  assert_eq!(count_map.len(), 100);
  let max_load = count_map.values().copied().max().unwrap_or(0) as f64;
  let avg_load = total as f64 / 100.0;
  let ratio = max_load / avg_load;
  assert!(ratio < 1.25, "load imbalance ratio {ratio} >= 1.25");
}

#[test]
fn node_ring_churn_and_errors() {
  assert_eq!(NodeRing::new(&[]).unwrap_err(), HashErr::EmptyRing);
  assert_eq!(
    NodeRing::new(&[NodeId(1), NodeId(1)]).unwrap_err(),
    HashErr::DuplicateNode(NodeId(1))
  );

  let mut ring = NodeRing::new(&[NodeId(30), NodeId(10), NodeId(20)]).unwrap();
  assert_eq!(ring.active_node_li(), vec![NodeId(10), NodeId(20), NodeId(30)]);
  assert_eq!(
    ring.add_node(NodeId(10)).unwrap_err(),
    HashErr::DuplicateNode(NodeId(10))
  );
  assert_eq!(
    ring.remove_node(NodeId(99)).unwrap_err(),
    HashErr::NodeNotFound(NodeId(99))
  );

  let before_map: Vec<NodeId> = (0..1_000)
    .map(|i| ring.route_shard(ShardId(i)))
    .collect();
  ring.remove_node(NodeId(20)).unwrap();
  assert!(!ring.contains(NodeId(20)));
  assert_eq!(ring.node_count(), 2);

  for (i, &old_owner) in before_map.iter().enumerate() {
    let new_owner = ring.route_shard(ShardId(i as u64));
    assert_ne!(new_owner, NodeId(20));
    if old_owner != NodeId(20) {
      assert_eq!(old_owner, new_owner);
    }
  }

  let k_owner = ring.route_key(b"orders/42");
  assert!(k_owner == NodeId(10) || k_owner == NodeId(30));

  ring.add_node(NodeId(40)).unwrap();
  assert_eq!(ring.node_count(), 3);
  assert!(ring.contains(NodeId(40)));
}
