use core::mem::size_of;

use aok::{OK, Void};
use ihash::{HashMap, HashMapExt, seed};
use memento_hash::{
  Error, MementoEntry, MementoHash, MementoSnapshot, NodeId, NodeRing, NodeRingSnapshot, ShardId,
  bucket_in, jump_hash,
};

const _: () = assert!(size_of::<Error>() <= 96);

#[test]
fn icode_roundtrip_node_and_shard() -> Void {
  let node = NodeId(0x0123_4567_89AB_CDEF);
  let node_raw = icode::encode(&node);
  let node_back: NodeId = icode::decode(&node_raw)?;
  assert_eq!(node, node_back);

  let shard = ShardId(42);
  let shard_raw = icode::encode(&shard);
  let shard_back: ShardId = icode::decode(&shard_raw)?;
  assert_eq!(shard, shard_back);
  OK
}

#[test]
fn jump_and_bucket_in_validation() -> Void {
  assert_eq!(jump_hash(42, 0).unwrap_err(), Error::InvalidBinCount);
  assert_eq!(bucket_in(b"abc", 0).unwrap_err(), Error::InvalidBinCount);
  assert_eq!(jump_hash(99, 1)?, 0);
  let b = bucket_in(b"tenant:1:table:2", 64)?;
  assert!(b < 64);
  assert_eq!(b, bucket_in(b"tenant:1:table:2", 64)?);
  OK
}

#[test]
fn memento_add_remove_and_lifo_restore() -> Void {
  assert_eq!(MementoHash::new(0).unwrap_err(), Error::EmptyRing);

  let mut m = MementoHash::new(4)?;
  assert_eq!(m.active_len(), 4);
  assert_eq!(m.capacity_len(), 4);

  m.remove_bucket(3)?;
  assert_eq!(m.active_len(), 3);
  assert_eq!(m.capacity_len(), 3);
  assert_eq!(m.remove_bucket(3).unwrap_err(), Error::BucketNotFound(3));

  m.remove_bucket(1)?;
  m.remove_bucket(0)?;
  assert_eq!(m.active_len(), 1);
  assert!(!m.is_active(0));
  assert!(!m.is_active(1));
  assert!(m.is_active(2));
  assert_eq!(
    m.remove_bucket(2).unwrap_err(),
    Error::CannotRemoveLastBucket
  );

  assert_eq!(m.add_bucket()?, 0);
  assert_eq!(m.add_bucket()?, 1);
  assert_eq!(m.add_bucket()?, 3);
  assert_eq!(m.active_len(), 4);
  assert_eq!(m.capacity_len(), 4);
  OK
}

#[test]
fn memento_monotonicity_and_minimal_migration() -> Void {
  let init_n = 100u32;
  let total_key = 20_000usize;
  let mut m = MementoHash::new(init_n)?;
  let key_li: Vec<String> = (0..total_key).map(|i| format!("key:{i:06}")).collect();
  let before: Vec<u32> = key_li.iter().map(|k| m.bucket(k.as_bytes())).collect();

  m.remove_bucket(42)?;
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

  let restored = m.add_bucket()?;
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
  OK
}

#[test]
fn memento_balance_after_churn() -> Void {
  let mut m = MementoHash::new(120)?;
  for b in [
    5, 11, 23, 37, 41, 59, 60, 73, 88, 95, 102, 110, 114, 118, 2, 19, 44, 67, 81, 99,
  ] {
    m.remove_bucket(b)?;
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
  OK
}

#[test]
fn node_ring_churn_and_errors() -> Void {
  assert_eq!(NodeRing::new(&[]).unwrap_err(), Error::EmptyRing);
  assert_eq!(
    NodeRing::new(&[NodeId(1), NodeId(1)]).unwrap_err(),
    Error::DuplicateNode(NodeId(1))
  );

  let mut ring = NodeRing::new(&[NodeId(30), NodeId(10), NodeId(20)])?;
  assert_eq!(
    ring.active_node_li(),
    vec![NodeId(10), NodeId(20), NodeId(30)]
  );
  assert_eq!(
    ring.add_node(NodeId(10)).unwrap_err(),
    Error::DuplicateNode(NodeId(10))
  );
  assert_eq!(
    ring.remove_node(NodeId(99)).unwrap_err(),
    Error::NodeNotFound(NodeId(99))
  );

  let before_map: Vec<NodeId> = (0..1_000).map(|i| ring.route_shard(ShardId(i))).collect();
  ring.remove_node(NodeId(20))?;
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

  ring.add_node(NodeId(40))?;
  assert_eq!(ring.node_count(), 3);
  assert!(ring.contains(NodeId(40)));
  OK
}

#[test]
fn memento_large_map_fallback_and_ring_shrink() -> Void {
  let mut big = MementoHash::new(10_000)?;
  for b in [10, 500, 4096, 8500, 9998] {
    big.remove_bucket(b)?;
  }
  assert_eq!(big.active_len(), 9_995);
  for i in 0..2_000u64 {
    let slot = big.bucket_u64(i.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    assert!(big.is_active(slot));
  }
  assert_eq!(big.add_bucket()?, 9998);
  assert_eq!(big.active_len(), 9_996);

  let mut ring = NodeRing::new(&[NodeId(1), NodeId(2), NodeId(3)])?;
  // Record baseline ownership for shards 0..256 (ShardId(99) is index 99).
  let before: Vec<NodeId> = (0..256u64).map(|i| ring.route_shard(ShardId(i))).collect();
  assert_eq!(ring.remove_node(NodeId(3))?, 2);
  assert_eq!(ring.node_count(), 2);
  let after_rm: Vec<NodeId> = (0..256u64).map(|i| ring.route_shard(ShardId(i))).collect();
  for (i, &owner) in after_rm.iter().enumerate() {
    assert!(ring.slot_of(owner).is_some(), "shard {i} owner has no slot");
    assert_ne!(owner, NodeId(3), "shard {i} routed to removed node");
    if before[i] != NodeId(3) {
      assert_eq!(owner, before[i], "shard {i} moved off a surviving node");
    }
  }
  assert_eq!(ring.add_node(NodeId(4))?, 2);
  let after_add: Vec<NodeId> = (0..256u64).map(|i| ring.route_shard(ShardId(i))).collect();
  let mut moved_to_new = 0usize;
  for (i, &owner) in after_add.iter().enumerate() {
    assert!(ring.slot_of(owner).is_some(), "shard {i} owner has no slot");
    assert_ne!(owner, NodeId(3), "shard {i} routed to removed node");
    if owner != NodeId(4) {
      assert_eq!(owner, after_rm[i], "shard {i} moved off a surviving node");
    }
    if before[i] == NodeId(3) {
      // Removed slot reuse: shards held by NodeId(3) move to NodeId(4).
      assert_eq!(owner, NodeId(4), "shard {i} did not follow slot reuse");
    } else {
      assert_eq!(owner, before[i], "shard {i} changed from stable owner");
    }
    if owner == NodeId(4) {
      moved_to_new += 1;
    }
  }
  // ShardId(99) is checked explicitly and matches index 99 above.
  let shard99 = ring.route_shard(ShardId(99));
  assert_eq!(shard99, after_add[99]);
  assert_ne!(shard99, NodeId(3));
  assert!(ring.slot_of(shard99).is_some());
  assert!(moved_to_new > 0, "no shard moved to the new node");
  OK
}

#[test]
fn snapshot_preserves_incremental_slots_counterexample_2_3_plus_1() -> Void {
  let mut inc = NodeRing::new(&[NodeId(2), NodeId(3)])?;
  assert_eq!(inc.add_node(NodeId(1))?, 2);
  assert_eq!(
    inc.slot_table(),
    vec![Some(NodeId(2)), Some(NodeId(3)), Some(NodeId(1))]
  );
  assert_eq!(inc.slot_of(NodeId(2)), Some(0));
  assert_eq!(inc.slot_of(NodeId(3)), Some(1));
  assert_eq!(inc.slot_of(NodeId(1)), Some(2));

  // Sorted rebuild produces different slots and different key ownership.
  let rebuilt = NodeRing::new(&[NodeId(1), NodeId(2), NodeId(3)])?;
  assert_eq!(
    rebuilt.slot_table(),
    vec![Some(NodeId(1)), Some(NodeId(2)), Some(NodeId(3))]
  );
  assert_ne!(inc.slot_table(), rebuilt.slot_table());
  let mut rebuilt_diff = 0usize;
  for i in 0..10_000u64 {
    if inc.route_shard(ShardId(i)) != rebuilt.route_shard(ShardId(i)) {
      rebuilt_diff += 1;
    }
  }
  assert!(rebuilt_diff > 0);

  // Snapshot roundtrip through icode preserves exact slots and 10,000-key routing.
  let snap = inc.snapshot();
  let raw = icode::encode(&snap);
  let decoded: NodeRingSnapshot = icode::decode(&raw)?;
  let restored = NodeRing::from_snapshot(&decoded)?;
  assert_eq!(restored.slot_table(), inc.slot_table());
  for i in 0..10_000u64 {
    assert_eq!(
      restored.route_shard(ShardId(i)),
      inc.route_shard(ShardId(i))
    );
  }
  OK
}

#[test]
fn snapshot_preserves_lifo_replacement_chain_and_future_ops() -> Void {
  let mut ring = NodeRing::new(&[NodeId(2), NodeId(3), NodeId(4), NodeId(5)])?;
  ring.add_node(NodeId(1))?;
  ring.remove_node(NodeId(3))?;
  ring.remove_node(NodeId(4))?;
  ring.add_node(NodeId(6))?;
  ring.remove_node(NodeId(2))?;

  let snap = ring.snapshot();
  let raw = icode::encode(&snap);
  let decoded: NodeRingSnapshot = icode::decode(&raw)?;
  let mut restored = NodeRing::from_snapshot(&decoded)?;
  assert_eq!(restored.slot_table(), ring.slot_table());
  assert_eq!(restored.snapshot(), snap);

  for i in 0..10_000u64 {
    assert_eq!(
      restored.route_shard(ShardId(i)),
      ring.route_shard(ShardId(i))
    );
  }

  // Subsequent LIFO add/remove operations must behave identically.
  assert_eq!(restored.add_node(NodeId(7))?, ring.add_node(NodeId(7))?);
  assert_eq!(restored.add_node(NodeId(8))?, ring.add_node(NodeId(8))?);
  assert_eq!(
    restored.remove_node(NodeId(5))?,
    ring.remove_node(NodeId(5))?
  );
  assert_eq!(restored.slot_table(), ring.slot_table());
  for i in 0..10_000u64 {
    assert_eq!(
      restored.route_shard(ShardId(i)),
      ring.route_shard(ShardId(i))
    );
  }
  OK
}

#[test]
fn snapshot_validation_rejects_corrupt_states() {
  // Empty b_array_size.
  let empty = MementoSnapshot {
    b_array_size: 0,
    last_removed: 0,
    removed_li: Vec::new(),
  };
  assert_eq!(
    MementoHash::from_snapshot(&empty).unwrap_err(),
    Error::EmptyRing
  );

  // Wrong sentinel on empty chain.
  let bad_sentinel = MementoSnapshot {
    b_array_size: 3,
    last_removed: 1,
    removed_li: Vec::new(),
  };
  assert_eq!(
    MementoHash::from_snapshot(&bad_sentinel).unwrap_err(),
    Error::InvalidReplacementChain(1)
  );

  // Cyclic chain.
  let cyclic = MementoSnapshot {
    b_array_size: 4,
    last_removed: 1,
    removed_li: vec![
      MementoEntry {
        bucket: 1,
        replacer: 2,
        prev_removed: 2,
      },
      MementoEntry {
        bucket: 2,
        replacer: 3,
        prev_removed: 1,
      },
    ],
  };
  assert_eq!(
    MementoHash::from_snapshot(&cyclic).unwrap_err(),
    Error::InvalidReplacementChain(1)
  );

  // Orphan entry not reachable from last_removed.
  let orphan = MementoSnapshot {
    b_array_size: 4,
    last_removed: 1,
    removed_li: vec![
      MementoEntry {
        bucket: 1,
        replacer: 2,
        prev_removed: 4,
      },
      MementoEntry {
        bucket: 2,
        replacer: 3,
        prev_removed: 4,
      },
    ],
  };
  assert_eq!(
    MementoHash::from_snapshot(&orphan).unwrap_err(),
    Error::InvalidReplacementChain(4)
  );

  // Wrong replacer value.
  let bad_replacer = MementoSnapshot {
    b_array_size: 3,
    last_removed: 0,
    removed_li: vec![MementoEntry {
      bucket: 0,
      replacer: 1,
      prev_removed: 3,
    }],
  };
  assert_eq!(
    MementoHash::from_snapshot(&bad_replacer).unwrap_err(),
    Error::InvalidReplacementChain(0)
  );

  // Mismatched active slot list length (too short).
  let valid_eng = MementoHash::new(2).unwrap().snapshot();
  let bad_len = NodeRingSnapshot {
    engine: valid_eng.clone(),
    slot_li: vec![NodeId(1)],
  };
  assert_eq!(
    NodeRing::from_snapshot(&bad_len).unwrap_err(),
    Error::InvalidSnapshotSlot(1)
  );

  // Too-long active slot list on a 2-slot active ring.
  let too_long = NodeRingSnapshot {
    engine: valid_eng.clone(),
    slot_li: vec![NodeId(1), NodeId(2), NodeId(3)],
  };
  assert_eq!(
    NodeRing::from_snapshot(&too_long).unwrap_err(),
    Error::InvalidSnapshotSlot(3)
  );

  // Duplicate active node.
  let dup_node = NodeRingSnapshot {
    engine: valid_eng,
    slot_li: vec![NodeId(1), NodeId(1)],
  };
  assert_eq!(
    NodeRing::from_snapshot(&dup_node).unwrap_err(),
    Error::DuplicateNode(NodeId(1))
  );

  // Removed bucket leaves only 2 active slots, so 3-node slot_li fails.
  let mut m = MementoHash::new(3).unwrap();
  m.remove_bucket(1).unwrap();
  let rm_extra = NodeRingSnapshot {
    engine: m.snapshot(),
    slot_li: vec![NodeId(1), NodeId(2), NodeId(3)],
  };
  assert_eq!(
    NodeRing::from_snapshot(&rm_extra).unwrap_err(),
    Error::InvalidSnapshotSlot(3)
  );
}

#[test]
fn df1_47_compact_snapshot_size_and_icode_default_compat() -> Void {
  use icode::{Decode, Encode};

  // 1. 10,000 active nodes with 0 removed buckets eliminates BoolEnc tag overhead (`compact <= legacy`),
  //    and 5,000 alternating removed buckets saves the uncompressible 10,000-bit Option bitmap (>= 1000B).
  let nodes: Vec<NodeId> = (1..=10_000_u64).map(NodeId).collect();
  let mut ring = NodeRing::new(&nodes)?;
  let compact_snap = ring.snapshot();
  assert_eq!(compact_snap.slot_li.len(), 10_000);

  #[derive(Encode, Decode)]
  struct LegacyNodeRingSnapshot {
    engine: MementoSnapshot,
    slot_li: Vec<Option<NodeId>>,
  }
  let legacy_snap = LegacyNodeRingSnapshot {
    engine: compact_snap.engine.clone(),
    slot_li: compact_snap.slot_li.iter().copied().map(Some).collect(),
  };
  let compact_bytes = icode::encode(&compact_snap);
  let legacy_bytes = icode::encode(&legacy_snap);
  assert!(
    compact_bytes.len() <= legacy_bytes.len(),
    "expected compact <= legacy on 0-removed ring, got compact={} vs legacy={}",
    compact_bytes.len(),
    legacy_bytes.len()
  );

  // Remove 5,000 alternating nodes (even bucket indices): holes occupy 0 slots in snapshot.slot_li.
  for id in (1..=9_999_u64).step_by(2) {
    ring.remove_node(NodeId(id))?;
  }
  let churned_snap = ring.snapshot();
  assert_eq!(churned_snap.slot_li.len(), 5_000);
  let compact_churned = icode::encode(&churned_snap);
  let legacy_churned = icode::encode(&LegacyNodeRingSnapshot {
    engine: churned_snap.engine.clone(),
    slot_li: ring.slot_table(),
  });
  assert!(
    compact_churned.len() + 1_000 <= legacy_churned.len(),
    "expected >= 1000B BoolEnc savings with 5000 alternating holes, got compact={} vs legacy={}",
    compact_churned.len(),
    legacy_churned.len()
  );
  let restored = NodeRing::from_snapshot(&churned_snap)?;
  assert_eq!(restored.slot_table(), ring.slot_table());

  // 2. Old reads new & new reads old across MementoEntry / MementoSnapshot / NodeRingSnapshot.
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct MementoEntryVNext {
    bucket: u32,
    replacer: u32,
    prev_removed: u32,
    weight: u16,
  }
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct MementoSnapshotVNext {
    b_array_size: u32,
    last_removed: u32,
    removed_li: Vec<MementoEntryVNext>,
    epoch: u64,
  }
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct NodeRingSnapshotVNext {
    engine: MementoSnapshotVNext,
    slot_li: Vec<NodeId>,
    generation: u64,
  }

  let future_ring = NodeRingSnapshotVNext {
    engine: MementoSnapshotVNext {
      b_array_size: 4,
      last_removed: 1,
      removed_li: vec![MementoEntryVNext {
        bucket: 1,
        replacer: 3,
        prev_removed: 4,
        weight: 77,
      }],
      epoch: 12,
    },
    slot_li: vec![NodeId(1), NodeId(2), NodeId(3)],
    generation: 55,
  };
  let dec_ring: NodeRingSnapshot = icode::decode(&icode::encode(&future_ring))?;
  assert_eq!(dec_ring.engine.b_array_size, 4);
  assert_eq!(
    dec_ring.engine.removed_li,
    vec![MementoEntry {
      bucket: 1,
      replacer: 3,
      prev_removed: 4,
    }]
  );
  assert_eq!(dec_ring.slot_li, vec![NodeId(1), NodeId(2), NodeId(3)]);

  #[derive(Encode, Decode)]
  struct MementoSnapshotVPrev {
    b_array_size: u32,
    last_removed: u32,
  }
  let old_snap: MementoSnapshot = icode::decode(&icode::encode(&MementoSnapshotVPrev {
    b_array_size: 8,
    last_removed: 8,
  }))?;
  assert_eq!(old_snap.b_array_size, 8);
  assert!(old_snap.removed_li.is_empty());
  OK
}

#[test]
fn bucket_entry_points_match_ihash_and_fast_range_resolves_actively() -> Void {
  let mut churned = MementoHash::new(64)?;
  churned.remove_bucket(7)?;
  churned.remove_bucket(19)?;
  churned.remove_bucket(41)?;

  let payload: Vec<u8> = (0..512).map(|i| ((i * 37 + 13) & 0xFF) as u8).collect();
  for len in [0usize, 1, 7, 8, 15, 16, 17, 64, 128, 257, 512] {
    let key = &payload[..len];
    let h0 = ihash::hash64(key);
    assert_eq!(h0, seed::hash64(key, 0));
    assert_eq!(bucket_in(key, 64)?, jump_hash(h0, 64)?);
    let b = churned.bucket(key);
    assert_eq!(b, churned.bucket_u64(h0));
    assert!(b < 64);
    assert!(churned.is_active(b));

    let h1 = seed::hash64(key, 1);
    let h2 = seed::hash64(key, 0x9E37_79B9_7F4A_7C15);
    assert_ne!(h0, h1);
    assert_ne!(h1, h2);
  }
  OK
}

fn reference_resolve_snapshot(snap: &MementoSnapshot, key_u64: u64) -> Result<u32, Error> {
  let mut rep_map: HashMap<u32, u32> = HashMap::with_capacity(snap.removed_li.len());
  for entry in &snap.removed_li {
    rep_map.insert(entry.bucket, entry.replacer);
  }
  let mut b = jump_hash(key_u64, snap.b_array_size)?;
  while let Some(&replacer) = rep_map.get(&b) {
    let h = seed::hash64(&key_u64.to_le_bytes(), u64::from(b).wrapping_add(1));
    b = ((u128::from(h) * u128::from(replacer)) >> 64) as u32;
    while let Some(&next_r) = rep_map.get(&b) {
      if next_r < replacer {
        break;
      }
      b = next_r;
    }
  }
  Ok(b)
}

#[test]
fn flat_replacer_and_map_modes_match_snapshot_chain_across_8192_boundary() -> Void {
  // Construct flat_replacer mode at the 8192 limit with multi-hop interior removals.
  let mut flat_engine = MementoHash::new(8192)?;
  for b in [100u32, 8191, 8190, 4096, 101, 102, 2048, 8189] {
    flat_engine.remove_bucket(b)?;
  }
  assert_eq!(flat_engine.capacity_len(), 8192);
  let flat_snap = flat_engine.snapshot();
  let flat_restored = MementoHash::from_snapshot(&flat_snap)?;

  let mut removed_hits = 0usize;
  for i in 0..20_000u64 {
    let k = seed::hash64(&i.to_le_bytes(), 0x4242);
    let initial = jump_hash(k, 8192)?;
    if !flat_engine.is_active(initial) {
      removed_hits += 1;
    }
    let expected = reference_resolve_snapshot(&flat_snap, k)?;
    assert_eq!(flat_engine.bucket_u64(k), expected);
    assert_eq!(flat_restored.bucket_u64(k), expected);
    assert!(flat_engine.is_active(expected));
  }
  assert!(removed_hits > 0);

  // Restore all removed buckets, then cross > 8192 into HashMap fallback mode.
  for _ in 0..8 {
    flat_engine.add_bucket()?;
  }
  assert_eq!(flat_engine.active_len(), 8192);
  assert_eq!(flat_engine.add_bucket()?, 8192);
  assert_eq!(flat_engine.capacity_len(), 8193);

  let mut map_engine = flat_engine;
  for b in [100u32, 8192, 8191, 4096, 101, 102, 2048] {
    map_engine.remove_bucket(b)?;
  }
  assert_eq!(map_engine.capacity_len(), 8193);
  let map_snap = map_engine.snapshot();
  let map_restored = MementoHash::from_snapshot(&map_snap)?;

  let mut map_removed_hits = 0usize;
  for i in 0..20_000u64 {
    let k = seed::hash64(&i.to_le_bytes(), 0x4242);
    let initial = jump_hash(k, 8193)?;
    if !map_engine.is_active(initial) {
      map_removed_hits += 1;
    }
    let expected = reference_resolve_snapshot(&map_snap, k)?;
    assert_eq!(map_engine.bucket_u64(k), expected);
    assert_eq!(map_restored.bucket_u64(k), expected);
    assert!(map_engine.is_active(expected));
  }
  assert!(map_removed_hits > 0);
  OK
}

#[test]
fn cs1_43_node_ring_preserves_one_slot_per_node_and_compact_snapshot() -> Void {
  let nodes = [NodeId(10), NodeId(20), NodeId(30), NodeId(40)];
  let ring = NodeRing::new(&nodes)?;
  assert_eq!(ring.node_count(), nodes.len());
  let snap = ring.snapshot();
  assert_eq!(snap.engine.b_array_size, nodes.len() as u32);
  assert_eq!(snap.slot_li, nodes);

  let mut counts: HashMap<NodeId, usize> = HashMap::with_capacity(nodes.len());
  for shard in 0..10_000_u64 {
    *counts.entry(ring.route_shard(ShardId(shard))).or_insert(0) += 1;
  }
  assert_eq!(counts.len(), nodes.len());
  for &n in &nodes {
    let c = counts[&n];
    assert!(
      (2_000..=3_000).contains(&c),
      "uniform 1-slot ring must balance shards across {n}, got {c}"
    );
  }
  OK
}
