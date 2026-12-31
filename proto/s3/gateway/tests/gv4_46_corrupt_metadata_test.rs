//! GV4_46 regressions: persisted lifecycle cursor and compaction target claim corruption
//! must surface as explicit internal errors instead of being silently reset or deleted.

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX};
use anydb_s3_gateway::{S3ErrCode, S3Store};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};

const LIFECYCLE_CURSOR_SUB: u8 = 0x3E;
const CLEANUP_KIND_PACK_TARGET: u8 = 3;

/// Bytes whose varint continuation bits never terminate, so decoding any record fails.
fn malformed_record_bytes() -> Vec<u8> {
  vec![0xFF, 0xFF, 0xFF]
}

async fn write_raw_key(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, &key).expect("fence corrupt key");
  let items = [WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  }];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("seed corrupt key");
}

#[hio::test]
async fn gv4_46_corrupt_lifecycle_cursor_surfaces_internal_error() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj).expect("store");
  let cursor_key = vec![OBJ_PREFIX, LIFECYCLE_CURSOR_SUB];
  write_raw_key(&kv, cursor_key, malformed_record_bytes()).await;

  let err = store
    .sweep_lifecycle_at(0)
    .await
    .expect_err("corrupt lifecycle cursor must not be silently reset");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "corrupt lifecycle cursor must surface an explicit internal error"
  );
}

#[hio::test]
async fn gv4_46_corrupt_pack_target_claim_is_reported_and_kept() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj).expect("store");
  let mut target_key = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET];
  target_key.extend_from_slice(&7u64.to_be_bytes());
  write_raw_key(&kv, target_key.clone(), malformed_record_bytes()).await;

  let err = store
    .flush_retired_packs()
    .await
    .expect_err("corrupt compaction target claim must surface an internal error");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "corrupt compaction target claim must surface an explicit internal error"
  );
  assert!(
    kv.get(&target_key, None, None)
      .await
      .expect("probe corrupt claim key")
      .is_some(),
    "corrupt compaction target claim key must be preserved for diagnosis"
  );
}
