//! Regression tests for `DF1_26`:
//! - Leading 2-byte magic at offset `0..2` on `IntentRecord` (40B), `TxnRecord` (44B, no
//!   `_reserved` dead field), `TxnTrackRecord` (34B), and `TxnCleanupFloor` (30B) `zerocopy` headers.
//! - Exact `127B` vs `128B` key varint prefix boundary (`1B` vs `2B`), truncation/trailing-byte
//!   rejection, and legacy pre-migration layout rejection across repeated rounds.

use std::error::Error;

use anydb_kv_txn::{
  AsyncCommitSpec, INTENT_INCOMPAT_ASYNC_COMMIT, INTENT_INCOMPAT_TXN_SOURCE, IntentOp,
  IntentRecord, MVCC_VAL_INCOMPAT_TXN_SOURCE, TXN_INCOMPAT_ASYNC_COMMIT, TxnCleanupFloor,
  TxnDecision, TxnRecord, TxnTrackRecord, decode_intent_record, decode_mvcc_val_with_source,
  decode_txn_cleanup_floor, decode_txn_record, decode_txn_track, encode_intent_record,
  encode_mvcc_put_owned, encode_mvcc_val_owned, encode_mvcc_val_with_source,
  encode_txn_cleanup_floor, encode_txn_record, encode_txn_track,
};
use anydb_spi_kv::WriteOp;
use hlc_clock::HlcTs;

type TestRes = Result<(), Box<dyn Error>>;

#[test]
fn df1_26_intent_header_magic_truncation_and_trailing_rejection() -> TestRes {
  let cases = [
    IntentRecord {
      txn_id: 0x0102_0304_0506_0708,
      start_ts: HlcTs::new(12_345, 7),
      primary_key: b"pk-lock".to_vec(),
      op: IntentOp::LockOnly,
      txn_source: 1,
      expire_ms: 99_999,
      async_commit: None,
    },
    IntentRecord {
      txn_id: 0xAABB_CCDD_EEFF_0011,
      start_ts: HlcTs::new(45_678, 99),
      primary_key: b"pk-put".to_vec(),
      op: IntentOp::Put(b"payload-bytes".to_vec()),
      txn_source: 2,
      expire_ms: 123_456,
      async_commit: None,
    },
    IntentRecord {
      txn_id: 42,
      start_ts: HlcTs::new(1, 0),
      primary_key: b"pk-del".to_vec(),
      op: IntentOp::Delete,
      txn_source: 0,
      expire_ms: 500,
      async_commit: None,
    },
  ];

  for rec in &cases {
    let val_len = match &rec.op {
      IntentOp::Put(v) => v.len(),
      IntentOp::LockOnly | IntentOp::Delete => 0,
    };
    let raw = encode_intent_record(rec)?;
    assert_eq!(&raw[0..2], b"IN");
    assert_eq!(raw.len(), 40 + rec.primary_key.len() + val_len);

    // Repeat roundtrips 3 times to verify determinism.
    for _ in 0..3 {
      assert_eq!(encode_intent_record(rec)?, raw);
      assert_eq!(decode_intent_record(&raw)?, *rec);
    }

    let mut bad_magic = raw.clone();
    bad_magic[0] ^= 0x01;
    assert!(decode_intent_record(&bad_magic).is_err());

    // Reject truncated header (`< 40B`), truncated payload, and trailing bytes.
    assert!(decode_intent_record(&raw[..39]).is_err());
    assert!(decode_intent_record(&raw[..raw.len() - 1]).is_err());
    let mut trailing = raw.clone();
    trailing.push(0);
    assert!(decode_intent_record(&trailing).is_err());
  }
  Ok(())
}

#[test]
fn df1_26_txn_header_127_vs_128_varint_boundary_and_bad_tail_rejection() -> TestRes {
  let short_keys: Vec<Vec<u8>> = (0..10_u8)
    .map(|i| vec![b'k', i, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    .collect();
  let rec = TxnRecord {
    txn_id: 0x1122_3344_5566_7788,
    start_ts: HlcTs::new(10_000, 3),
    primary_key: b"primary8".to_vec(),
    is_primary: true,
    decision: TxnDecision::Committed {
      commit_ts: HlcTs::new(10_500, 9),
    },
    key_li: short_keys,
    async_commit: None,
  };

  let raw = encode_txn_record(&rec)?;
  assert_eq!(&raw[0..2], b"TX");
  // 44B header + 8B primary + 10 * (1B varint len + 12B key) = 182B (saving 30B vs u32 lengths).
  assert_eq!(raw.len(), 44 + 8 + 10 * (1 + 12));
  for _ in 0..3 {
    assert_eq!(encode_txn_record(&rec)?, raw);
    assert_eq!(decode_txn_record(&raw)?, rec);
  }

  // Exact varint length boundary: 127B uses 1B length (0x7F); 128B uses 2B length ([0x80, 0x01]).
  let k127 = vec![0x7B_u8; 127];
  let k128 = vec![0x7C_u8; 128];
  let boundary_rec = TxnRecord {
    txn_id: 77,
    start_ts: HlcTs::new(200, 1),
    primary_key: b"pk".to_vec(),
    is_primary: false,
    decision: TxnDecision::Aborted,
    key_li: vec![k127, k128],
    async_commit: None,
  };
  let boundary_raw = encode_txn_record(&boundary_rec)?;
  assert_eq!(&boundary_raw[0..2], b"TX");
  assert_eq!(boundary_raw.len(), 44 + 2 + (1 + 127) + (2 + 128));
  let first_len_off = 44 + 2;
  assert_eq!(boundary_raw[first_len_off], 0x7F);
  let second_len_off = first_len_off + 1 + 127;
  assert_eq!(
    &boundary_raw[second_len_off..second_len_off + 2],
    &[0x80, 0x01]
  );
  assert_eq!(decode_txn_record(&boundary_raw)?, boundary_rec);

  let mut bad_magic = raw.clone();
  bad_magic[1] = b'Z';
  assert!(decode_txn_record(&bad_magic).is_err());

  let mut bad_primary_flag = raw.clone();
  bad_primary_flag[2] = 2;
  assert!(decode_txn_record(&bad_primary_flag).is_err());

  let mut bad_decision = raw.clone();
  bad_decision[3] = 9;
  assert!(decode_txn_record(&bad_decision).is_err());

  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(decode_txn_record(&trailing).is_err());
  assert!(decode_txn_record(&raw[..43]).is_err());
  assert!(decode_txn_record(&raw[..raw.len() - 1]).is_err());
  assert!(decode_txn_record(&boundary_raw[..boundary_raw.len() - 1]).is_err());
  Ok(())
}

#[test]
fn df1_26_track_floor_headers_and_legacy_layout_rejection() -> TestRes {
  let track = TxnTrackRecord {
    txn_id: 999,
    start_ts: HlcTs::new(50_000, 4),
    min_wal_seq: 12_345,
    pending_shard_li: vec![1, 3, 7],
  };
  let track_raw = encode_txn_track(&track)?;
  assert_eq!(&track_raw[0..2], b"TT");
  assert_eq!(track_raw.len(), 34 + 3 * 8);
  assert_eq!(decode_txn_track(&track_raw)?, track);
  assert!(decode_txn_track(&track_raw[..33]).is_err());
  assert!(decode_txn_track(&track_raw[..track_raw.len() - 1]).is_err());
  let mut track_trailing = track_raw.clone();
  track_trailing.push(0);
  assert!(decode_txn_track(&track_trailing).is_err());
  let mut track_bad_magic = track_raw;
  track_bad_magic[0] = b'X';
  assert!(decode_txn_track(&track_bad_magic).is_err());

  let floor = TxnCleanupFloor {
    safe_ts: HlcTs::new(80_000, 2),
    absorbed_seq: 555,
    reclaimed_cnt: 42,
  };
  let floor_raw = encode_txn_cleanup_floor(&floor)?;
  assert_eq!(&floor_raw[0..2], b"TF");
  assert_eq!(floor_raw.len(), 30);
  assert_eq!(decode_txn_cleanup_floor(&floor_raw)?, floor);
  assert!(decode_txn_cleanup_floor(&floor_raw[..29]).is_err());
  let mut floor_trailing = floor_raw.clone();
  floor_trailing.push(0);
  assert!(decode_txn_cleanup_floor(&floor_trailing).is_err());
  let mut floor_bad_magic = floor_raw;
  floor_bad_magic[1] = b'X';
  assert!(decode_txn_cleanup_floor(&floor_bad_magic).is_err());

  // Reject legacy pre-DF1_26 layouts where magic resided at the header tail (`36..38` / `40..42`)
  // and `TxnWireHdr` included 4-byte `_reserved` (48B total).
  let mut legacy_intent = vec![0_u8; 40 + 4];
  legacy_intent[0] = 1; // old op_tag at offset 0
  legacy_intent[36..38].copy_from_slice(b"IN");
  assert!(decode_intent_record(&legacy_intent).is_err());

  let mut legacy_txn = vec![0_u8; 48 + 4 + 4 + 3];
  legacy_txn[0] = 1; // old is_primary at offset 0
  legacy_txn[1] = 1; // old dec_tag at offset 1
  legacy_txn[40..42].copy_from_slice(b"TX");
  assert!(decode_txn_record(&legacy_txn).is_err());
  Ok(())
}

#[test]
fn fd2_36_gv7_12_extensible_bitfields_varint_txn_source_and_async_commit() -> TestRes {
  // 1. MVCC value tail roundtrips across 0, u8::MAX, 256, and u64::MAX for Put and Delete.
  for src in [0_u64, 1, 255, 256, 65_535, u64::MAX] {
    for payload in [Vec::new(), b"hello".to_vec(), vec![0x00, 0x02, 0x04]] {
      let put_raw = encode_mvcc_put_owned(payload.clone(), src);
      assert_eq!(
        decode_mvcc_val_with_source(&put_raw),
        Some((Some(payload.as_slice()), src))
      );
      let put_slice_raw = encode_mvcc_val_with_source(&WriteOp::Put(payload.clone()), src);
      assert_eq!(put_slice_raw, put_raw);
    }
    let del_raw = encode_mvcc_val_owned(WriteOp::Delete, src);
    assert_eq!(decode_mvcc_val_with_source(&del_raw), Some((None, src)));
    if src == 0 {
      assert_eq!(del_raw, vec![0x00]);
    } else if src <= 255 {
      assert_eq!(del_raw.len(), 2);
    }
  }

  // 2. MVCC value tail rejects non-canonical, unknown incompat bits, unknown tag bits, and bad deletes.
  assert_eq!(decode_mvcc_val_with_source(&[]), None);
  assert_eq!(decode_mvcc_val_with_source(&[0x00, 0x02]), None);
  assert_eq!(decode_mvcc_val_with_source(&[b'a', 0x00, 0x03]), None);
  assert_eq!(decode_mvcc_val_with_source(&[b'a', 0x00]), None);
  assert_eq!(decode_mvcc_val_with_source(&[b'a', 0x01, 0x02]), None);
  assert_eq!(decode_mvcc_val_with_source(&[0x01, 0x06]), None); // SOURCED_1B | EXT forbidden
  assert_eq!(decode_mvcc_val_with_source(&[0x01, 0x08]), None); // unknown tag bit
  // Unknown incompat bit (1 << 1) in MVCC ext tail must fail closed.
  assert_eq!(
    decode_mvcc_val_with_source(&[b'a', 0x02, 0x00, 2, 0x05]),
    None
  );
  // Empty ext section (incompat=0, compat=0) and non-canonical src=255 in ext tail must fail closed.
  assert_eq!(
    decode_mvcc_val_with_source(&[b'a', 0x00, 0x00, 2, 0x05]),
    None
  );
  assert_eq!(
    decode_mvcc_val_with_source(&[
      b'a',
      u8::try_from(MVCC_VAL_INCOMPAT_TXN_SOURCE)?,
      0x00,
      0xFF,
      0x01,
      4,
      0x05
    ]),
    None
  );
  // Delete ext with non-empty payload must fail closed.
  assert_eq!(
    decode_mvcc_val_with_source(&[
      b'x',
      u8::try_from(MVCC_VAL_INCOMPAT_TXN_SOURCE)?,
      0x00,
      0x80,
      0x02,
      4,
      0x04
    ]),
    None
  );
  // Unknown compat_flags bit with known incompat_flags=0 is forward-compatible.
  assert_eq!(
    decode_mvcc_val_with_source(&[b'a', 0x00, 0x01, 2, 0x05]),
    Some((Some(b"a".as_slice()), 0))
  );

  // 3. IntentRecord with widened varint u64 txn_source + AsyncCommitSpec reservation.
  let async_spec = AsyncCommitSpec {
    min_commit_ts: HlcTs::new(20_000, 5),
    secondary_key_li: vec![b"sec:a".to_vec(), b"sec:b".to_vec()],
  };
  let intent_wide = IntentRecord {
    txn_id: 901,
    start_ts: HlcTs::new(19_000, 1),
    primary_key: b"pk:1".to_vec(),
    op: IntentOp::Put(b"val".to_vec()),
    txn_source: u64::MAX,
    expire_ms: 50_000,
    async_commit: Some(async_spec.clone()),
  };
  let raw_intent = encode_intent_record(&intent_wide)?;
  assert_eq!(decode_intent_record(&raw_intent)?, intent_wide);

  // Unknown op_flags reserved bit (1 << 5) rejected.
  let mut bad_intent_flag = raw_intent.clone();
  bad_intent_flag[2] |= 1 << 5;
  assert!(decode_intent_record(&bad_intent_flag).is_err());

  // Non-zero txn_source_low byte with FLAG_INTENT_EXT rejected.
  let mut bad_intent_src = raw_intent.clone();
  bad_intent_src[3] = 1;
  assert!(decode_intent_record(&bad_intent_src).is_err());

  // Unknown incompat_flags bit (1 << 2) in intent ext section rejected.
  let mut bad_intent_incompat = raw_intent.clone();
  bad_intent_incompat[41] =
    u8::try_from(INTENT_INCOMPAT_TXN_SOURCE | INTENT_INCOMPAT_ASYNC_COMMIT | (1 << 2))?;
  assert!(decode_intent_record(&bad_intent_incompat).is_err());

  // GV10_31: ext_len=0, truncated ext_len, and trailing bytes with compat_flags=0 fail closed,
  // while unknown compat_flags != 0 with extra optional payload inside ext_len skips safely.
  let mut zero_ext_intent = raw_intent.clone();
  zero_ext_intent[40] = 0;
  assert!(decode_intent_record(&zero_ext_intent).is_err());

  let mut oob_ext_intent = raw_intent.clone();
  oob_ext_intent[40] = 250;
  assert!(decode_intent_record(&oob_ext_intent).is_err());

  let intent_ext_len = usize::from(raw_intent[40]);
  let mut trailing_zero_compat_intent = Vec::with_capacity(raw_intent.len() + 2);
  trailing_zero_compat_intent.extend_from_slice(&raw_intent[..40]);
  trailing_zero_compat_intent.push(u8::try_from(intent_ext_len + 2)?);
  trailing_zero_compat_intent.extend_from_slice(&raw_intent[41..41 + intent_ext_len]);
  trailing_zero_compat_intent.extend_from_slice(&[0xAA, 0xBB]);
  trailing_zero_compat_intent.extend_from_slice(&raw_intent[41 + intent_ext_len..]);
  assert!(decode_intent_record(&trailing_zero_compat_intent).is_err());

  let mut forward_compat_intent = trailing_zero_compat_intent;
  forward_compat_intent[42] = 0x01; // unknown compat_flags bit inside ext_len
  assert_eq!(decode_intent_record(&forward_compat_intent)?, intent_wide);

  // Invalid AsyncCommitSpec (min_commit_ts <= start_ts or unsorted secondaries) rejected on encode.
  let bad_async_ts = IntentRecord {
    async_commit: Some(AsyncCommitSpec {
      min_commit_ts: HlcTs::new(19_000, 1),
      secondary_key_li: vec![b"sec:a".to_vec()],
    }),
    ..intent_wide.clone()
  };
  assert!(encode_intent_record(&bad_async_ts).is_err());
  let bad_async_order = IntentRecord {
    async_commit: Some(AsyncCommitSpec {
      min_commit_ts: HlcTs::new(20_000, 5),
      secondary_key_li: vec![b"sec:b".to_vec(), b"sec:a".to_vec()],
    }),
    ..intent_wide
  };
  assert!(encode_intent_record(&bad_async_order).is_err());

  // 4. TxnRecord with AsyncCommitSpec reservation + negative checks.
  let txn_async = TxnRecord {
    txn_id: 902,
    start_ts: HlcTs::new(19_000, 1),
    primary_key: b"pk:1".to_vec(),
    is_primary: true,
    decision: TxnDecision::Committed {
      commit_ts: HlcTs::new(20_000, 5),
    },
    key_li: vec![b"pk:1".to_vec(), b"sec:a".to_vec()],
    async_commit: Some(async_spec),
  };
  let raw_txn = encode_txn_record(&txn_async)?;
  assert_eq!(decode_txn_record(&raw_txn)?, txn_async);

  // Unknown incompat_flags bit (1 << 1) in txn ext section rejected.
  let mut bad_txn_incompat = raw_txn.clone();
  bad_txn_incompat[45] = u8::try_from(TXN_INCOMPAT_ASYNC_COMMIT | (1 << 1))?;
  assert!(decode_txn_record(&bad_txn_incompat).is_err());

  // GV10_31: ext_len=0, truncated ext_len, and trailing bytes with compat_flags=0 fail closed,
  // while unknown compat_flags != 0 with extra optional payload inside ext_len skips safely.
  let mut zero_ext_txn = raw_txn.clone();
  zero_ext_txn[44] = 0;
  assert!(decode_txn_record(&zero_ext_txn).is_err());

  let mut oob_ext_txn = raw_txn.clone();
  oob_ext_txn[44] = 250;
  assert!(decode_txn_record(&oob_ext_txn).is_err());

  let txn_ext_len = usize::from(raw_txn[44]);
  let mut trailing_zero_compat_txn = Vec::with_capacity(raw_txn.len() + 3);
  trailing_zero_compat_txn.extend_from_slice(&raw_txn[..44]);
  trailing_zero_compat_txn.push(u8::try_from(txn_ext_len + 3)?);
  trailing_zero_compat_txn.extend_from_slice(&raw_txn[45..45 + txn_ext_len]);
  trailing_zero_compat_txn.extend_from_slice(&[0x11, 0x22, 0x33]);
  trailing_zero_compat_txn.extend_from_slice(&raw_txn[45 + txn_ext_len..]);
  assert!(decode_txn_record(&trailing_zero_compat_txn).is_err());

  let mut forward_compat_txn = trailing_zero_compat_txn;
  forward_compat_txn[46] = 0x01; // unknown compat_flags bit inside ext_len
  assert_eq!(decode_txn_record(&forward_compat_txn)?, txn_async);

  // Committed commit_ts < async_commit.min_commit_ts rejected on encode.
  let bad_txn_commit = TxnRecord {
    decision: TxnDecision::Committed {
      commit_ts: HlcTs::new(20_000, 4),
    },
    ..txn_async
  };
  assert!(encode_txn_record(&bad_txn_commit).is_err());

  Ok(())
}
