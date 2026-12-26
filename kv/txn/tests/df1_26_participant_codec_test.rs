//! Regression tests for `DF1_26`:
//! - Leading 2-byte magic at offset `0..2` on both `IntentRecord` (40B header) and
//!   `TxnRecord` (44B header without dead `_reserved: u32`).
//! - Canonical `icode::varint` per-key length compression saving 3 bytes per `< 128B` key
//!   while supporting `>= 128B` keys and rejecting corrupted frames.

use std::error::Error;

use anydb_kv_txn::{
  IntentOp, IntentRecord, TxnDecision, TxnRecord, decode_intent_record, decode_txn_record,
  encode_intent_record, encode_txn_record,
};
use hlc_clock::HlcTs;

type TestRes = Result<(), Box<dyn Error>>;

#[test]
fn df1_26_intent_header_magic_at_offset_zero_and_roundtrip() -> TestRes {
  let cases = [
    IntentRecord {
      txn_id: 0x0102_0304_0506_0708,
      start_ts: HlcTs::new(12_345, 7),
      primary_key: b"pk-lock".to_vec(),
      op: IntentOp::LockOnly,
      txn_source: 1,
      expire_ms: 99_999,
    },
    IntentRecord {
      txn_id: 0xAABB_CCDD_EEFF_0011,
      start_ts: HlcTs::new(45_678, 99),
      primary_key: b"pk-put".to_vec(),
      op: IntentOp::Put(b"payload-bytes".to_vec()),
      txn_source: 2,
      expire_ms: 123_456,
    },
    IntentRecord {
      txn_id: 42,
      start_ts: HlcTs::new(1, 0),
      primary_key: b"pk-del".to_vec(),
      op: IntentOp::Delete,
      txn_source: 0,
      expire_ms: 500,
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
    assert_eq!(decode_intent_record(&raw)?, *rec);

    let mut bad_magic = raw.clone();
    bad_magic[0] ^= 0x01;
    assert!(decode_intent_record(&bad_magic).is_err());
    assert!(decode_intent_record(&raw[..39]).is_err());
  }
  Ok(())
}

#[test]
fn df1_26_txn_header_removes_reserved_places_magic_first_and_compresses_key_len() -> TestRes {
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
  };

  let raw = encode_txn_record(&rec)?;
  assert_eq!(&raw[0..2], b"TX");
  // 44B header (4B `_reserved` removed) + 8B primary + 10 * (1B varint + 12B key) = 182B (vs 216B legacy).
  assert_eq!(raw.len(), 44 + 8 + 10 * (1 + 12));
  assert_eq!(decode_txn_record(&raw)?, rec);

  // Verify `>= 128B` keys use 2-byte varint cleanly.
  let long_rec = TxnRecord {
    txn_id: 77,
    start_ts: HlcTs::new(200, 1),
    primary_key: b"pk".to_vec(),
    is_primary: false,
    decision: TxnDecision::Aborted,
    key_li: vec![vec![0x5A_u8; 200], b"short".to_vec()],
  };
  let long_raw = encode_txn_record(&long_rec)?;
  assert_eq!(&long_raw[0..2], b"TX");
  assert_eq!(long_raw.len(), 44 + 2 + (2 + 200) + (1 + 5));
  assert_eq!(decode_txn_record(&long_raw)?, long_rec);

  let mut bad_magic = raw.clone();
  bad_magic[1] = b'Z';
  assert!(decode_txn_record(&bad_magic).is_err());

  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(decode_txn_record(&trailing).is_err());
  assert!(decode_txn_record(&raw[..43]).is_err());
  Ok(())
}
