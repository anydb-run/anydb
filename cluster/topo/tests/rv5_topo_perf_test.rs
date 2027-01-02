//! Tests for `RV5_03` & `CS3_05`: `TopoView` non-member override fast path, zero-clone `Rc<[MemberInfo]>`,
//! linear batch ring transitions, and incremental prefix index equivalence under alternating R/W.

use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_topo::{
  ApplyOutcome, MAX_RETIRED_SHARD_EPOCHS, MAX_SHARD_HINTS, OverrideReason, OwnerOverride,
  TopoDelta, TopoErr, TopoOp, TopoSnapshot, TopoView, single_endpoint_set,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer};

fn member_op(id: u64, inc: u64, state: MemberState, ready: NodeRoleMask) -> TopoOp {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000 + (id as u16 % 1000));
  TopoOp::UpsertMember {
    id: NodeId(id),
    incarnation: inc,
    locality: Locality::default(),
    endpoint_li: single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).unwrap(),
    state,
    roles: NodeRoleMask::DATA,
    ready_roles: ready,
    last_seen_ms: DeadlineMs(100),
  }
}

#[test]
fn rv5_03_shard_overrides_skip_member_rebuild_and_clear_updates_max_epoch() {
  let mut view = TopoView::new(16_384);
  let mut ops = Vec::with_capacity(1000);
  for id in 1..=1000_u64 {
    ops.push(member_op(id, 1, MemberState::Active, NodeRoleMask::DATA));
  }
  assert!(matches!(
    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(1),
        op_li: ops,
      })
      .unwrap(),
    ApplyOutcome::Applied(_)
  ));

  let before = view.cluster_topo();
  assert_eq!(before.member_li.len(), 1000);
  let t0 = Instant::now();

  let mut cur_ver = view.ver();
  for idx in 1..=10_000_u64 {
    let shard = ShardId(idx % 32);
    let epoch = Epoch(idx);
    let delta = view
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: NodeId((idx % 1000) + 1),
          epoch,
          expire_ms: Some(DeadlineMs(1_000_000)),
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap();
    cur_ver = delta.ver;
    let snap = view.cluster_topo();
    assert_eq!(snap.ver, cur_ver);
    assert!(
      Rc::ptr_eq(&before.member_li, &snap.member_li),
      "pure shard override at step {idx} must reuse shared Rc<[MemberInfo]> without cloning members"
    );
  }
  let elapsed = t0.elapsed();
  assert!(
    elapsed.as_millis() < 500,
    "10k shard overrides + cluster_topo() on 1000 members took {elapsed:?} (expected O(1) per step)"
  );

  let after = view.cluster_topo();
  assert_eq!(after.ver, cur_ver);
  assert_eq!(after.member_li.len(), 1000);
  assert!(Rc::ptr_eq(&after, &view.cluster_topo()));
  assert!(
    Rc::ptr_eq(&before.member_li, &after.member_li),
    "pure shard overrides must reuse shared Rc<[MemberInfo]> without cloning members"
  );
  drop(before);
  assert_eq!(
    Rc::strong_count(&after.member_li),
    2,
    "TopoView must retain only one shared Rc<[MemberInfo]> (members_sorted + cached_topo)"
  );

  // ClearShardOverride must preserve shard_max_epoch even after compact_tombstones.
  let clear_delta = view.clear_shard_override(ShardId(7), cur_ver).unwrap();
  let max_ep = view.shard_max_epoch(ShardId(7)).unwrap();
  view.compact_tombstones(clear_delta.ver);
  assert_eq!(view.shard_max_epoch(ShardId(7)), Some(max_ep));
  let stale = view.set_shard_override_at_ver(
    ShardId(7),
    OwnerOverride {
      owner: NodeId(2),
      epoch: max_ep,
      expire_ms: Some(DeadlineMs(2_000_000)),
      reason: OverrideReason::Failover,
    },
    clear_delta.ver,
  );
  assert!(matches!(stale, Err(TopoErr::StaleEpoch { .. })));
}

#[test]
fn rv5_03_batch_1000_member_toggles_converge_linearly() {
  let mut view = TopoView::new(128);
  let mut init_ops = Vec::with_capacity(1000);
  for id in 1..=1000_u64 {
    let ready = if id <= 500 {
      NodeRoleMask::DATA
    } else {
      NodeRoleMask::EMPTY
    };
    init_ops.push(member_op(id, 1, MemberState::Active, ready));
  }
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: init_ops,
    })
    .unwrap();

  // Single batch toggles 1..=1000 multiple times (including net zero-change flips).
  let mut batch_ops = Vec::with_capacity(2000);
  for id in 1..=500_u64 {
    batch_ops.push(member_op(id, 2, MemberState::Draining, NodeRoleMask::EMPTY));
    batch_ops.push(member_op(id, 3, MemberState::Active, NodeRoleMask::DATA));
  }
  for id in 501..=1000_u64 {
    batch_ops.push(member_op(id, 2, MemberState::Active, NodeRoleMask::DATA));
  }
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: batch_ops,
    })
    .unwrap();

  assert_eq!(view.active_data_member_li().len(), 1000);
  let ring = view.ring().expect("ring must exist");
  assert_eq!(ring.node_count(), 1000);
}

fn oracle_match_prefix(
  oracle: &BTreeMap<Vec<u8>, (ShardId, OwnerOverride)>,
  key: &[u8],
  now_ms: DeadlineMs,
) -> Option<(ShardId, NodeId, Epoch)> {
  oracle
    .iter()
    .filter(|(prefix, (_, entry))| !entry.is_expired(now_ms) && key.starts_with(prefix))
    .max_by_key(|(prefix, _)| prefix.len())
    .map(|(_, (shard, entry))| (*shard, entry.owner, entry.epoch))
}

fn assert_prefix_equivalence(
  view: &TopoView,
  oracle: &BTreeMap<Vec<u8>, (ShardId, OwnerOverride)>,
  probe_li: &[&[u8]],
  ts_li: &[DeadlineMs],
) {
  for &ts in ts_li {
    for &key in probe_li {
      assert_eq!(
        view.match_prefix_override(key, ts),
        oracle_match_prefix(oracle, key, ts),
        "prefix mismatch for key={key:?} at ts={ts:?}"
      );
    }
  }
}

#[test]
fn cs3_05_incremental_prefix_index_equivalence_and_alternating_rw() {
  let mut view = TopoView::new(256);
  let mut oracle: BTreeMap<Vec<u8>, (ShardId, OwnerOverride)> = BTreeMap::new();
  let probe_li: [&[u8]; 16] = [
    b"",
    b"a",
    b"ab",
    b"abc",
    b"abcd",
    b"abd",
    b"abde",
    b"ac",
    b"b",
    b"bc",
    b"tenant/1/hot/k",
    b"tenant/10/k",
    b"tenant/2/k",
    b"\x00\xff\x01",
    b"\x00\xfe",
    b"unrelated",
  ];
  let ts_li = [
    DeadlineMs(0),
    DeadlineMs(100),
    DeadlineMs(500),
    DeadlineMs(1000),
  ];

  let mut epoch_seq = 1_u64;
  let set_both = |v: &mut TopoView,
                  o: &mut BTreeMap<Vec<u8>, (ShardId, OwnerOverride)>,
                  seq: &mut u64,
                  prefix: &[u8],
                  shard: u64,
                  owner: u64,
                  expire_ms: Option<u64>| {
    let ep = Epoch(*seq);
    *seq += 1;
    let entry = OwnerOverride {
      owner: NodeId(owner),
      epoch: ep,
      expire_ms: expire_ms.map(DeadlineMs),
      reason: OverrideReason::HotSplit,
    };
    let ver = v.ver();
    v.set_prefix_override_at_ver(prefix.to_vec(), ShardId(shard), entry, ver)
      .unwrap();
    o.insert(prefix.to_vec(), (ShardId(shard), entry));
  };
  let clear_both =
    |v: &mut TopoView, o: &mut BTreeMap<Vec<u8>, (ShardId, OwnerOverride)>, prefix: &[u8]| {
      let ver = v.ver();
      v.clear_prefix_override(prefix.to_vec(), ver).unwrap();
      o.remove(prefix);
    };

  // Exercise edge splits at 0, middle, end, binary bytes, and overlapping expiry windows.
  for (p, shard, owner, exp) in [
    (b"abc".as_slice(), 1_u64, 1_u64, None),
    (b"abd".as_slice(), 2, 2, Some(500)),
    (b"a".as_slice(), 3, 3, None),
    (b"ab".as_slice(), 4, 4, Some(100)),
    (b"ac".as_slice(), 5, 5, None),
    (b"tenant/1/".as_slice(), 6, 1, None),
    (b"tenant/1/hot/".as_slice(), 7, 2, Some(500)),
    (b"tenant/10/".as_slice(), 8, 3, None),
    (b"\x00\xff".as_slice(), 9, 4, None),
    (b"\x00\xfe".as_slice(), 10, 5, Some(100)),
  ] {
    set_both(&mut view, &mut oracle, &mut epoch_seq, p, shard, owner, exp);
    assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);
  }

  // Replace existing prefix with higher epoch and shard move, then collapse 1-child & 0-child nodes.
  set_both(&mut view, &mut oracle, &mut epoch_seq, b"abd", 12, 6, None);
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);

  clear_both(&mut view, &mut oracle, b"ab");
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);
  clear_both(&mut view, &mut oracle, b"abc");
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);
  clear_both(&mut view, &mut oracle, b"ac");
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);

  // `gc_expired` removes expired subset incrementally while retaining longer/shorter live entries.
  let evicted = view.gc_expired(DeadlineMs(500));
  assert_eq!(evicted, 2);
  oracle.retain(|_, (_, entry)| !entry.is_expired(DeadlineMs(500)));
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);

  // Snapshot round-trip + out-of-order multi-op delta replay preserves incremental trie parity.
  let snap = TopoSnapshot::decode(&view.snapshot().encode()).unwrap();
  let mut replica = TopoView::new(256);
  assert!(replica.install_snapshot(&snap).unwrap());
  assert_prefix_equivalence(&replica, &oracle, &probe_li, &ts_li);

  let d_v1 = TopoDelta {
    ver: TopoVer(view.ver().0 + 1),
    op_li: vec![
      TopoOp::SetPrefixOverride {
        prefix: b"b".to_vec(),
        target_shard: ShardId(20),
        entry: OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(epoch_seq),
          expire_ms: None,
          reason: OverrideReason::HotSplit,
        },
      },
      TopoOp::ClearPrefixOverride {
        prefix: b"a".to_vec(),
      },
    ],
  };
  epoch_seq += 1;
  let d_v2 = TopoDelta {
    ver: TopoVer(d_v1.ver.0 + 1),
    op_li: vec![TopoOp::SetPrefixOverride {
      prefix: b"abde".to_vec(),
      target_shard: ShardId(21),
      entry: OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(epoch_seq),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    }],
  };
  assert!(matches!(
    replica.apply_ordered(d_v2.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    replica.apply_ordered(d_v1.clone()).unwrap(),
    ApplyOutcome::Applied(li) if li.len() == 2
  ));
  for d in [d_v1, d_v2] {
    view.apply_ordered(d).unwrap();
  }
  oracle.remove(b"a".as_slice());
  oracle.insert(
    b"b".to_vec(),
    (
      ShardId(20),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(epoch_seq - 1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    ),
  );
  oracle.insert(
    b"abde".to_vec(),
    (
      ShardId(21),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(epoch_seq),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    ),
  );
  assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);
  assert_prefix_equivalence(&replica, &oracle, &probe_li, &ts_li);

  // Drain all remaining prefixes down to 0, then re-populate including a 512-byte nested chain.
  let remaining_li: Vec<Vec<u8>> = oracle.keys().cloned().collect();
  for p in remaining_li {
    clear_both(&mut view, &mut oracle, &p);
    assert_prefix_equivalence(&view, &oracle, &probe_li, &ts_li);
  }
  assert!(view.prefix_override_iter().next().is_none());

  let mut deep_key = Vec::with_capacity(512);
  for len in 1..=512_usize {
    deep_key.push(b'x');
    if len.is_multiple_of(8) {
      set_both(
        &mut view,
        &mut oracle,
        &mut epoch_seq,
        &deep_key,
        len as u64,
        1,
        None,
      );
    }
  }
  assert_eq!(
    view.match_prefix_override(&deep_key, DeadlineMs(0)),
    oracle_match_prefix(&oracle, &deep_key, DeadlineMs(0))
  );
  for len in (8..513_usize).step_by(8).rev() {
    clear_both(&mut view, &mut oracle, &deep_key[..len]);
  }
  assert!(view.prefix_override_iter().next().is_none());

  // Alternating read/write vs batch-write equivalence on 2,000 prefixes (zero full rebuilds).
  let mut alt_view = TopoView::new(8192);
  let mut batch_view = TopoView::new(8192);
  let mut init_op_li = Vec::with_capacity(2000);
  for idx in 0..2000_u64 {
    let prefix = format!("k/{idx:04}/sub/").into_bytes();
    init_op_li.push(TopoOp::SetPrefixOverride {
      prefix,
      target_shard: ShardId(idx % 64),
      entry: OwnerOverride {
        owner: NodeId((idx % 16) + 1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    });
  }
  let init_delta = TopoDelta {
    ver: TopoVer(1),
    op_li: init_op_li,
  };
  alt_view.apply_ordered(init_delta.clone()).unwrap();
  batch_view.apply_ordered(init_delta).unwrap();

  let mut batch_op_li = Vec::with_capacity(2000);
  let t0 = Instant::now();
  for idx in 0..2000_u64 {
    let key_idx = idx % 2000;
    let prefix = format!("k/{key_idx:04}/sub/").into_bytes();
    let probe = format!("k/{key_idx:04}/sub/item").into_bytes();
    let op = if idx % 3 == 0 {
      TopoOp::ClearPrefixOverride { prefix }
    } else {
      TopoOp::SetPrefixOverride {
        prefix,
        target_shard: ShardId((idx % 64) + 100),
        entry: OwnerOverride {
          owner: NodeId((idx % 16) + 1),
          epoch: Epoch(idx + 2),
          expire_ms: None,
          reason: OverrideReason::HotSplit,
        },
      }
    };
    batch_op_li.push(op.clone());
    let next_ver = TopoVer(alt_view.ver().0 + 1);
    alt_view
      .apply_ordered(TopoDelta {
        ver: next_ver,
        op_li: vec![op],
      })
      .unwrap();
    let _ = alt_view.match_prefix_override(&probe, DeadlineMs(0));
  }
  let alt_elapsed = t0.elapsed();
  assert!(
    alt_elapsed.as_millis() < 500,
    "2k alternating prefix read/write on 2k prefixes took {alt_elapsed:?} (expected incremental O(L))"
  );

  let batch_ver = TopoVer(batch_view.ver().0 + 1);
  batch_view
    .apply_ordered(TopoDelta {
      ver: batch_ver,
      op_li: batch_op_li,
    })
    .unwrap();

  for idx in 0..2000_u64 {
    let probe = format!("k/{idx:04}/sub/item").into_bytes();
    assert_eq!(
      alt_view.match_prefix_override(&probe, DeadlineMs(0)),
      batch_view.match_prefix_override(&probe, DeadlineMs(0))
    );
  }
}

#[test]
fn gv1_14_continuous_shard_migrations_bound_shard_max_epoch() {
  let mut view = TopoView::default();
  let mut cur_ver = view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: vec![
        member_op(1, 1, MemberState::Active, NodeRoleMask::DATA),
        member_op(2, 1, MemberState::Active, NodeRoleMask::DATA),
      ],
    })
    .map(|_| view.ver())
    .unwrap();

  let live_shard = ShardId(999_999);
  cur_ver = view
    .set_shard_override_at_ver(
      live_shard,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(50),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      cur_ver,
    )
    .unwrap()
    .ver;

  let total = (MAX_RETIRED_SHARD_EPOCHS as u64) + 500;
  for idx in 1..=total {
    let shard = ShardId(idx);
    cur_ver = view
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(idx),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap()
      .ver;
    cur_ver = view.clear_shard_override(shard, cur_ver).unwrap().ver;
    if idx % 128 == 0 {
      view.compact_tombstones(cur_ver);
    }
  }
  view.compact_tombstones(cur_ver);

  let snap = view.snapshot();
  assert!(
    snap.shard_max_epoch_li.len() <= MAX_RETIRED_SHARD_EPOCHS + 1,
    "expected bounded shard_max_epoch, got {}",
    snap.shard_max_epoch_li.len()
  );
  assert_eq!(view.shard_max_epoch(live_shard), Some(Epoch(50)));
  assert_eq!(view.shard_max_epoch(ShardId(1)), None);
  assert_eq!(view.shard_max_epoch(ShardId(total)), Some(Epoch(total)));

  let mut restored = TopoView::default();
  assert!(restored.install_snapshot(&snap).unwrap());
  assert!(restored.snapshot().shard_max_epoch_li.len() <= MAX_RETIRED_SHARD_EPOCHS + 1);
  assert_eq!(restored.shard_max_epoch(live_shard), Some(Epoch(50)));
}

#[test]
fn gv1_14_pending_chain_failure_is_atomic_without_view_clone() {
  let mut view = TopoView::default();
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: vec![member_op(1, 1, MemberState::Active, NodeRoleMask::DATA)],
    })
    .unwrap();

  let bad_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9002);
  let bad_role_op = TopoOp::UpsertMember {
    id: NodeId(2),
    incarnation: 1,
    locality: Locality::default(),
    endpoint_li: single_endpoint_set(bad_addr, NetClass::Private, PlaneMask::ALL).unwrap(),
    state: MemberState::Active,
    roles: NodeRoleMask::EMPTY,
    ready_roles: NodeRoleMask::DATA,
    last_seen_ms: DeadlineMs(100),
  };
  let gap_err = view
    .apply_ordered(TopoDelta {
      ver: TopoVer(3),
      op_li: vec![bad_role_op.clone()],
    })
    .unwrap_err();
  assert!(matches!(gap_err, TopoErr::InvalidRole(_)));
  assert_eq!(view.ver(), TopoVer(1));
  assert_eq!(view.pending_delta_len(), 0);

  let err = view
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: vec![
        TopoOp::SetShardOverride {
          shard: ShardId(42),
          entry: OwnerOverride {
            owner: NodeId(1),
            epoch: Epoch(7),
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
        },
        bad_role_op,
      ],
    })
    .unwrap_err();
  assert!(matches!(err, TopoErr::InvalidRole(_)));
  assert_eq!(view.ver(), TopoVer(1));
  assert_eq!(view.shard_max_epoch(ShardId(42)), None);
  assert_eq!(view.match_shard_override(ShardId(42), DeadlineMs(0)), None);
  assert_eq!(view.pending_delta_len(), 0);
}

#[test]
fn gv1_14_shard_hint_indexed_eviction_updates_min_across_overwrites() {
  let mut view = TopoView::default();
  for i in 0..(MAX_SHARD_HINTS as u64) {
    assert!(view.apply_override_hint(
      ShardId(i),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    ));
  }
  assert!(view.apply_override_hint(
    ShardId(0),
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(10),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  ));
  assert!(view.apply_override_hint(
    ShardId(MAX_SHARD_HINTS as u64 + 1),
    OwnerOverride {
      owner: NodeId(3),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  ));
  assert!(view.apply_override_hint(
    ShardId(MAX_SHARD_HINTS as u64 + 2),
    OwnerOverride {
      owner: NodeId(3),
      epoch: Epoch(5),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  ));
  assert_eq!(view.shard_hint_len(), MAX_SHARD_HINTS);
  assert_eq!(
    view.match_shard_hint(ShardId(0), DeadlineMs(0)),
    Some((NodeId(2), Epoch(10)))
  );
  assert_eq!(view.match_shard_hint(ShardId(1), DeadlineMs(0)), None);
  assert_eq!(view.match_shard_hint(ShardId(2), DeadlineMs(0)), None);
  assert_eq!(
    view.match_shard_hint(ShardId(MAX_SHARD_HINTS as u64 + 2), DeadlineMs(0)),
    Some((NodeId(3), Epoch(5)))
  );
}
