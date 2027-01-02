//! Unit tests for fixed-width zero-allocation `lease_sm::codec` framing and snapshot checks.

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, MAX_LEASE_CMD_BYTES, ShardAuthEntry, ShardLeaseState, decode_cmd, decode_snapshot,
  encode_cmd, encode_cmd_into, try_encode_snapshot, try_encode_snapshot_entries,
};
use anydb_spi_cluster::DriverErr;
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

    assert!(matches!(
      decode_cmd(&stack[..n - 1]),
      Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease cmd")
    ));
    let mut with_tail = stack[..n].to_vec();
    with_tail.push(0);
    assert!(matches!(
      decode_cmd(&with_tail),
      Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease cmd")
    ));
  }

  let mut bad_tag = *b"LSC1\x09";
  assert!(matches!(
    decode_cmd(&bad_tag),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease cmd tag")
  ));
  bad_tag[0] = b'X';
  assert!(matches!(
    decode_cmd(&bad_tag),
    Err(DriverErr::Internal(msg)) if msg.contains("magic")
  ));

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
  assert_eq!(&snap[..4], b"LSS1");
  assert_eq!(snap[24], 3);
  // AnyFrame v1 (24 B) + compact varint LSS1 payload (< 56 B total vs old 8 + 3*49 = 155 B).
  assert!(
    snap.len() < 56,
    "expected AnyFrame v1 + compact LSS1 < 56 B, got {} B",
    snap.len()
  );
  assert_eq!(decode_snapshot(&snap).unwrap(), map);

  let mut snap_tail = snap.clone();
  snap_tail.push(0);
  assert!(matches!(
    decode_snapshot(&snap_tail),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  let mut snap_bad_cnt = snap.clone();
  snap_bad_cnt[24] = 99;
  assert!(matches!(
    decode_snapshot(&snap_bad_cnt),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  // Entry 0 after 24B AnyFrame header + 1B count is shard=3: varint(3), varint(2), tag=1, owner=7, epoch=2.
  assert_eq!(&snap[25..30], &[3, 2, 1, 7, 2]);
  let mut snap_bad_pending = snap.clone();
  snap_bad_pending[29] = 9;
  assert!(matches!(
    decode_snapshot(&snap_bad_pending),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  // Entry 1 is shard=7: varint(7), varint(5), tag=STATE_SERVICEABLE(2).
  assert_eq!(snap[32], 2);
  let mut snap_bad_tag = snap.clone();
  snap_bad_tag[32] = 3;
  assert!(matches!(
    decode_snapshot(&snap_bad_tag),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  // Header CRC corruption and unknown incompat_flags must fail closed.
  let mut snap_bad_hdr = snap.clone();
  snap_bad_hdr[20] ^= 0x01;
  assert!(matches!(
    decode_snapshot(&snap_bad_hdr),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  // Non-canonical varint count (`[0x80, 0x00]`) must be rejected.
  assert!(matches!(
    decode_snapshot(b"LSS1\x80\x00"),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

  // Large u64::MAX boundary values round-trip cleanly.
  let mut max_map = HashMap::new();
  max_map.insert(
    u64::MAX,
    ShardAuthEntry {
      fenced_epoch: u64::MAX,
      state: ShardLeaseState::Serviceable {
        owner: u64::MAX - 1,
        epoch: u64::MAX,
        seq: u64::MAX - 2,
        ttl_ms: u64::MAX - 3,
      },
    },
  );
  let max_raw = try_encode_snapshot(&max_map).unwrap();
  assert_eq!(decode_snapshot(&max_raw).unwrap(), max_map);
}

#[test]
fn cs3_02_try_encode_snapshot_entries_deterministic_and_rejects_short_buf() {
  assert!(matches!(
    decode_snapshot(&[]),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));
  assert!(matches!(
    decode_snapshot(b"LSS1\xff\xff\xff\xff"),
    Err(DriverErr::Internal(msg)) if msg.contains("corrupt lease snapshot")
  ));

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
