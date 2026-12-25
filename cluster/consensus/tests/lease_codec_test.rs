//! Unit tests for fixed-width zero-allocation `lease_sm::codec` framing and snapshot checks.

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, MAX_LEASE_CMD_BYTES, ShardAuthEntry, ShardLeaseState, decode_cmd, decode_snapshot,
  encode_cmd, encode_cmd_into, encode_snapshot, try_encode_snapshot, try_encode_snapshot_entries,
};
use ihash::{HashMap, HashMapExt};

#[test]
fn sf20_fixed_width_codec_zero_alloc_and_strict_bounds() {
  let cases = [
    (
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 2,
        expected_epoch: 3,
        expected_gen: 4,
        elapsed_ms: 5,
      },
      45_usize,
    ),
    (
      LeaseCmd::Publish {
        shard: 1,
        owner: 2,
        epoch: 3,
        ttl_ms: 4,
      },
      37_usize,
    ),
    (
      LeaseCmd::Renew {
        shard: 1,
        owner: 2,
        epoch: 3,
        prev_gen: 4,
        ttl_ms: 5,
      },
      45_usize,
    ),
    (
      LeaseCmd::Revoke {
        shard: 1,
        owner: 2,
        epoch: 3,
        seq: 4,
      },
      37_usize,
    ),
    (LeaseCmd::Barrier, 5_usize),
  ];

  let mut stack = [0_u8; MAX_LEASE_CMD_BYTES];
  for (cmd, expected_len) in cases {
    let n = encode_cmd_into(cmd, &mut stack);
    assert_eq!(n, expected_len);
    assert_eq!(&stack[..4], b"LSC1");
    assert_eq!(encode_cmd(cmd), &stack[..n]);
    assert_eq!(decode_cmd(&stack[..n]).unwrap(), cmd);

    assert!(decode_cmd(&stack[..n - 1]).is_err());
    let mut with_tail = stack[..n].to_vec();
    with_tail.push(0);
    assert!(decode_cmd(&with_tail).is_err());
  }

  let mut bad_tag = *b"LSC1\x09";
  assert!(decode_cmd(&bad_tag).is_err());
  bad_tag[0] = b'X';
  assert!(decode_cmd(&bad_tag).is_err());

  let mut map = HashMap::new();
  map.insert(
    10_u64,
    ShardAuthEntry {
      fenced_epoch: 4,
      state: ShardLeaseState::Empty,
    },
  );
  map.insert(
    3_u64,
    ShardAuthEntry {
      fenced_epoch: 2,
      state: ShardLeaseState::Pending { owner: 7, epoch: 2 },
    },
  );
  map.insert(
    7_u64,
    ShardAuthEntry {
      fenced_epoch: 5,
      state: ShardLeaseState::Serviceable {
        owner: 9,
        epoch: 5,
        seq: 3,
        ttl_ms: 1_500,
      },
    },
  );
  let snap = try_encode_snapshot(&map).unwrap();
  assert_eq!(snap, encode_snapshot(&map));
  assert_eq!(&snap[..4], b"LSS1");
  assert_eq!(&snap[4..8], &3_u32.to_le_bytes());
  assert_eq!(snap.len(), 8 + 3 * 49);
  assert_eq!(decode_snapshot(&snap).unwrap(), map);

  let mut snap_tail = snap.clone();
  snap_tail.push(0);
  assert!(decode_snapshot(&snap_tail).is_err());

  let mut snap_bad_cnt = snap.clone();
  snap_bad_cnt[4..8].copy_from_slice(&99_u32.to_le_bytes());
  assert!(decode_snapshot(&snap_bad_cnt).is_err());

  let mut snap_bad_slack = snap.clone();
  snap_bad_slack[8 + 41] = 1;
  assert!(decode_snapshot(&snap_bad_slack).is_err());

  let mut snap_bad_tag = snap;
  snap_bad_tag[8 + 16] = 3;
  assert!(decode_snapshot(&snap_bad_tag).is_err());
}

#[test]
fn cs3_02_try_encode_snapshot_entries_deterministic_and_rejects_short_buf() {
  assert!(decode_snapshot(&[]).is_err());
  assert!(decode_snapshot(b"LSS1\xff\xff\xff\xff").is_err());

  let a = ShardAuthEntry {
    fenced_epoch: 2,
    state: ShardLeaseState::Serviceable {
      owner: 8,
      epoch: 2,
      seq: 1,
      ttl_ms: 1_000,
    },
  };
  let b = ShardAuthEntry {
    fenced_epoch: 1,
    state: ShardLeaseState::Pending { owner: 5, epoch: 1 },
  };
  let mut map_a = HashMap::new();
  map_a.insert(20_u64, a);
  map_a.insert(5_u64, b);
  let mut map_b = HashMap::new();
  map_b.insert(5_u64, b);
  map_b.insert(20_u64, a);
  let raw_ab = try_encode_snapshot(&map_a).unwrap();
  let raw_ba = try_encode_snapshot(&map_b).unwrap();
  assert_eq!(raw_ab, raw_ba);
  assert_eq!(
    try_encode_snapshot_entries(&[(5_u64, b), (20_u64, a)]).unwrap(),
    raw_ab
  );
  let decoded = decode_snapshot(&raw_ab).unwrap();
  assert_eq!(decoded.get(&5), Some(&b));
  assert_eq!(decoded.get(&20), Some(&a));
}
