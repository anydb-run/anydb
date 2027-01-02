//! Regression test for `GV10_31`: `validate_wal_entry_bounds` accounts for the 2PC intent
//! `ext_len` varint prefix so boundary payloads fail closed before WAL mutation.

#[path = "support/t06_env.rs"]
mod t06_env;

use core::error::Error;

use anydb_kv_format::WalRecord;
use anydb_kv_txn::{PrepareItem, PrepareReq, participant_prepare_with_gate};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{WriteCond, WriteOp};
use hlc_clock::{HlcClock, HlcTs};
use t06_env::{collect_fences, next_dir, open_store};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[hio::test]
async fn gv10_31_validate_wal_entry_bounds_counts_intent_ext_len_prefix() -> TestResult {
  let dir = next_dir("gv10-31-bounds");
  let store = open_store(&dir, 1, 1, MemObjStore::default(), 50_000).await;
  let fences = collect_fences(&store, 1);
  assert_eq!(fences.len(), 1);
  let s0 = store.shard(0).ok_or("missing shard 0")?;
  let key = b"b".to_vec();
  // `IntentWireHdr` (40B) + `ext_len` (1B) + `incompat_flags` (1B) + `compat_flags` (1B)
  // + `varint(u64::MAX)` (10B) + `TxnRecord` (44B + 1B pk + 1B len + 1B key) = 100B overhead.
  let exact_fit_val_len = WalRecord::COLUMN_LIMIT - 100;
  let off_by_one_val_len = WalRecord::COLUMN_LIMIT - 99;

  let start_ts = HlcTs::new(50_001, 0);
  let clock = HlcClock::new(MockWallClock::new(50_002), 500)?;
  let seq_before = s0.next_seq();

  // 1. One byte over the true encoded bound (precisely the `ext_len` varint byte) must fail closed
  //    in `validate_wal_entry_bounds` without advancing WAL `next_seq`.
  let reject_res = participant_prepare_with_gate(
    s0,
    &clock,
    PrepareReq {
      txn_id: 9001,
      start_ts,
      primary_key: key.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: key.clone(),
        op: WriteOp::Put(vec![0xAB; off_by_one_val_len]),
        cond: WriteCond::None,
        txn_source: u64::MAX,
        conflict_ts: start_ts,
      }],
    },
    store.key_gates(),
  )
  .await;
  assert!(
    reject_res.is_err(),
    "expected boundary payload exceeding block raw limit by ext_len byte to fail closed"
  );
  assert_eq!(s0.next_seq(), seq_before);

  // 2. Exact-fit payload succeeds and prepares cleanly.
  let _ = participant_prepare_with_gate(
    s0,
    &clock,
    PrepareReq {
      txn_id: 9002,
      start_ts,
      primary_key: key.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key,
        op: WriteOp::Put(vec![0xCD; exact_fit_val_len]),
        cond: WriteCond::None,
        txn_source: u64::MAX,
        conflict_ts: start_ts,
      }],
    },
    store.key_gates(),
  )
  .await?;
  assert!(s0.next_seq() > seq_before);
  Ok(())
}
