//! Regression tests for `GV1_10` bounded `LeaseStateMachine` storage and sorted snapshots.

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, LeaseStateMachine, ShardAuthEntry, ShardLeaseState, decode_snapshot,
  try_encode_snapshot,
};
use anydb_spi_cluster::{DriverErr, Slot as SpiSlot};
use anydb_spi_type::ShardId;
use ihash::{HashMap, HashMapExt};

#[test]
fn gv1_10_invalid_shard_commands_leave_snapshot_bytes_and_entries_unbounded_zero_growth() {
  let mut sm = LeaseStateMachine::new();
  let baseline_snap = sm.try_export_snapshot().unwrap();
  assert_eq!(baseline_snap.len(), 25);

  let mut slot = 0_u64;
  // Submit 100,000 invalid commands across 100,000 distinct non-existent shard IDs.
  for i in 1..=25_000_u64 {
    let base = i * 10;

    let err_bh = sm
      .apply_cmd(
        SpiSlot(slot),
        LeaseCmd::BeginHandoff {
          shard: base,
          owner: 1,
          expected_epoch: 1,
          expected_gen: 0,
          elapsed_ms: 0,
        },
        100,
      )
      .unwrap()
      .unwrap_err();
    assert!(matches!(err_bh, DriverErr::StaleEpoch { .. }));
    slot += 1;

    let err_pub = sm
      .apply_cmd(
        SpiSlot(slot),
        LeaseCmd::Publish {
          shard: base + 1,
          owner: 1,
          epoch: 0,
          ttl_ms: 5_000,
        },
        100,
      )
      .unwrap()
      .unwrap_err();
    assert!(matches!(err_pub, DriverErr::InvalidInput(_)));
    slot += 1;

    let err_ren = sm
      .apply_cmd(
        SpiSlot(slot),
        LeaseCmd::Renew {
          shard: base + 2,
          owner: 1,
          epoch: 0,
          prev_gen: 1,
          ttl_ms: 5_000,
        },
        100,
      )
      .unwrap()
      .unwrap_err();
    assert!(matches!(err_ren, DriverErr::NotFound(_)));
    slot += 1;

    let err_rev = sm
      .apply_cmd(
        SpiSlot(slot),
        LeaseCmd::Revoke {
          shard: base + 3,
          owner: 1,
          epoch: 0,
          seq: 1,
        },
        100,
      )
      .unwrap()
      .unwrap_err();
    assert!(matches!(err_rev, DriverErr::NotFound(_)));
    slot += 1;
  }

  assert_eq!(slot, 100_000);
  let after_snap = sm.try_export_snapshot().unwrap();
  assert_eq!(after_snap.len(), baseline_snap.len());
  assert_eq!(after_snap, baseline_snap);
  assert!(decode_snapshot(&after_snap).unwrap().is_empty());
}

#[test]
fn gv1_10_ordered_snapshot_export_and_empty_slot_rejection() {
  let mut sm = LeaseStateMachine::new();
  let shard_order = [500_u64, 10, 999, 1, 250];
  let mut slot = 0_u64;

  for &shard in &shard_order {
    let g = sm
      .apply_cmd(
        SpiSlot(slot),
        LeaseCmd::BeginHandoff {
          shard,
          owner: shard + 100,
          expected_epoch: 0,
          expected_gen: 0,
          elapsed_ms: 0,
        },
        100,
      )
      .unwrap()
      .unwrap()
      .unwrap();
    slot += 1;

    sm.apply_cmd(
      SpiSlot(slot),
      LeaseCmd::Publish {
        shard,
        owner: shard + 100,
        epoch: g.epoch.0,
        ttl_ms: 5_000,
      },
      200,
    )
    .unwrap()
    .unwrap()
    .unwrap();
    slot += 1;
  }

  let exported = sm.try_export_snapshot().unwrap();
  assert_eq!(&exported[..4], b"LSS1");
  assert_eq!(exported.len(), 71);
  assert!(exported.len() < 8 + shard_order.len() * 49);
  let decoded = decode_snapshot(&exported).unwrap();
  assert_eq!(exported, try_encode_snapshot(&decoded).unwrap());

  // Legacy snapshots containing un-fenced empty slots must not retain them on restore.
  let mut polluted = HashMap::new();
  polluted.insert(
    777,
    ShardAuthEntry {
      fenced_epoch: 0,
      state: ShardLeaseState::Empty,
    },
  );
  polluted.insert(
    888,
    ShardAuthEntry {
      fenced_epoch: 3,
      state: ShardLeaseState::Empty,
    },
  );
  let polluted_bytes = try_encode_snapshot(&polluted).unwrap();
  let mut restored = LeaseStateMachine::new();
  restored
    .apply_snapshot(SpiSlot(0), &polluted_bytes, 500)
    .unwrap();
  let clean_export = restored.try_export_snapshot().unwrap();
  let clean_decoded = decode_snapshot(&clean_export).unwrap();
  assert!(!clean_decoded.contains_key(&777));
  assert_eq!(clean_decoded.len(), 1);
  assert_eq!(restored.view(ShardId(777)), None);
  assert_eq!(restored.view(ShardId(888)).unwrap().fenced_epoch.0, 3);
}
