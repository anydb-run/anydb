//! PF2_06 regressions: corrupt or mismatched `OBJ_CLEANUP_PENDING` retired-pack
//! intents must return `InternalError` and stay preserved for diagnosis.

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX};
use anydb_s3_gateway::{
  S3ErrCode, S3Store,
  meta::{
    BLOB_KIND_OBJECT, ScopedBlobCoord, WriteIntentRecord, WriteIntentState, WriteIntentTarget,
  },
};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};

const CLEANUP_KIND_PACK: u8 = 2;

/// Bytes whose varint continuation bits never terminate, so decoding any record fails.
fn malformed_record_bytes() -> Vec<u8> {
  vec![0xFF, 0xFF, 0xFF]
}

fn retired_pack_intent_key(pack_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(3 + 8);
  key.extend_from_slice(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK]);
  key.extend_from_slice(&pack_id.to_be_bytes());
  key
}

fn pack_volume_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key")
}

fn encoded_intent_record(pack_id: u64, target: WriteIntentTarget) -> Vec<u8> {
  icode::encode(&WriteIntentRecord {
    coord: ScopedBlobCoord {
      tenant_id: 0,
      bucket_id: 0,
      kind: BLOB_KIND_OBJECT,
      key_hash: [0u8; 16],
      ver: pack_id,
    },
    state: WriteIntentState::Revoked,
    target,
    writer_id: 0,
    paired_key: Vec::new(),
    ref_key: Vec::new(),
    created_ms: 0,
  })
}

async fn write_raw_key(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, &key).expect("fence key");
  let items = [WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  }];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("seed key");
}

#[hio::test]
async fn pf2_06_reclaim_empty_pack_rejects_corrupt_intent_and_preserves_key() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let pack_id = 7u64;
  let pack_key = pack_volume_key(pack_id);
  obj
    .put(&pack_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed pack volume");
  let intent_key = retired_pack_intent_key(pack_id);
  let bad = malformed_record_bytes();
  write_raw_key(&kv, intent_key.clone(), bad.clone()).await;

  let err = store
    .reclaim_empty_pack(pack_id, &pack_key)
    .await
    .expect_err("corrupt retired pack intent must return InternalError");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  assert_eq!(
    kv.get(&intent_key, None, None).await.expect("probe key"),
    Some(bad),
    "corrupt retired pack intent key must be preserved for diagnosis"
  );
  assert!(
    obj.head(&pack_key).await.is_ok(),
    "pack volume must not be deleted when intent decode fails"
  );
}

#[hio::test]
async fn pf2_06_reclaim_empty_pack_rejects_mismatched_target_and_preserves_key() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let pack_id = 8u64;
  let pack_key = pack_volume_key(pack_id);
  obj
    .put(&pack_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed pack volume");
  let intent_key = retired_pack_intent_key(pack_id);
  let wrong_target = encoded_intent_record(pack_id, WriteIntentTarget::NewBlob);
  write_raw_key(&kv, intent_key.clone(), wrong_target.clone()).await;

  let err = store
    .reclaim_empty_pack(pack_id, &pack_key)
    .await
    .expect_err("non-RetiredBlob intent must return InternalError");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  assert_eq!(
    kv.get(&intent_key, None, None).await.expect("probe key"),
    Some(wrong_target),
    "mismatched retired pack intent key must be preserved for diagnosis"
  );
  assert!(
    obj.head(&pack_key).await.is_ok(),
    "pack volume must not be deleted when intent target mismatches"
  );
}

#[hio::test]
async fn pf2_06_flush_retired_packs_rejects_corrupt_intent_and_preserves_key() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");

  let bad_pack_id = 9u64;
  let bad_pack_key = pack_volume_key(bad_pack_id);
  obj
    .put(&bad_pack_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed corrupt pack volume");
  let bad_intent_key = retired_pack_intent_key(bad_pack_id);
  let bad_raw = malformed_record_bytes();
  write_raw_key(&kv, bad_intent_key.clone(), bad_raw.clone()).await;

  let ok_pack_id = 10u64;
  let ok_pack_key = pack_volume_key(ok_pack_id);
  obj
    .put(&ok_pack_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed healthy pack volume");
  let ok_intent_key = retired_pack_intent_key(ok_pack_id);
  write_raw_key(
    &kv,
    ok_intent_key.clone(),
    encoded_intent_record(ok_pack_id, WriteIntentTarget::RetiredBlob),
  )
  .await;

  let err = store
    .flush_retired_packs()
    .await
    .expect_err("corrupt retired pack intent must fail flush_retired_packs");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  assert_eq!(
    kv.get(&bad_intent_key, None, None)
      .await
      .expect("probe corrupt key"),
    Some(bad_raw),
    "corrupt retired pack intent key must be preserved for diagnosis"
  );
  assert!(
    obj.head(&bad_pack_key).await.is_ok(),
    "pack volume for corrupt intent must remain intact"
  );
  assert!(
    matches!(obj.head(&ok_pack_key).await, Err(ObjErr::NotFound)),
    "healthy retired pack should still be reclaimed during the same sweep"
  );
  assert!(
    kv.get(&ok_intent_key, None, None)
      .await
      .expect("probe ok key")
      .is_none(),
    "healthy retired pack intent key should be removed after reclamation"
  );
}

#[hio::test]
async fn pf2_06_flush_retired_packs_rejects_mismatched_target_and_preserves_key() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let pack_id = 11u64;
  let pack_key = pack_volume_key(pack_id);
  obj
    .put(&pack_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed pack volume");
  let intent_key = retired_pack_intent_key(pack_id);
  let wrong_target = encoded_intent_record(pack_id, WriteIntentTarget::ReplacedPart);
  write_raw_key(&kv, intent_key.clone(), wrong_target.clone()).await;

  let err = store
    .flush_retired_packs()
    .await
    .expect_err("non-RetiredBlob intent must fail flush_retired_packs");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  assert_eq!(
    kv.get(&intent_key, None, None).await.expect("probe key"),
    Some(wrong_target),
    "mismatched retired pack intent key must be preserved for diagnosis"
  );
  assert!(
    obj.head(&pack_key).await.is_ok(),
    "pack volume must remain intact when intent target mismatches"
  );
}
