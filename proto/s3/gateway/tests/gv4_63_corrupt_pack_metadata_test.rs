//! GV4_63 regressions: corrupt packed metadata must abort compaction and CopyObject
//! instead of being skipped, while the old pack volume remains intact for diagnosis.

mod common;
#[path = "gv4_63_support/mod.rs"]
mod gv4_63_support;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord, PackCatalogRecord, Placement,
  key::{object_current_key, pack_catalog_key, pack_obj_ref_pack_range},
};
use anydb_s3_gateway::{S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_kv::{KeyRange, KvPair, KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{EngineId, EngineMask};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use gv4_63_support::{
  GateKvStore, PackTestObj, expire_compact_targets, list_all_catalogs, load_catalog, make_payload,
  pack_vol_key, setup_owner,
};
use hio::{JoinHandle, spawn_local, time::timeout};
use pack_store::PackMemObjStore;

/// Objects packed into one seeded volume so compaction spans multiple migration batches.
const BATCH_OBJ_CNT: usize = 80;
/// Body length above the inline threshold so every object lives in the pack volume.
const BATCH_OBJ_LEN: usize = 20 * 1024;
/// Maximum `PackObjRef` rows migrated by a single compaction transaction.
const COMPACT_BATCH_REFS: usize = 64;

/// Bytes whose varint continuation bits never terminate, so decoding any record fails.
fn malformed_record_bytes() -> Vec<u8> {
  vec![0xFF, 0xFF, 0xFF]
}

async fn write_raw_key<K: KvStore>(kv: &K, key: Vec<u8>, val: Vec<u8>) {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, &key).expect("fence corrupt key");
  let items = [WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  }];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("write raw key");
}

async fn delete_raw_key<K: KvStore>(kv: &K, key: &[u8]) {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, key).expect("fence delete key");
  let items = [WriteItem {
    key: key.to_vec(),
    op: WriteOp::Delete,
    cond: WriteCond::None,
  }];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("delete raw key");
}

async fn read_raw_key<K: KvStore>(kv: &K, key: &[u8]) -> Option<Vec<u8>> {
  kv.get(key, None, None).await.expect("probe raw key")
}

/// Resolves the sealed pack volume that stores `key`, returning its pack id and catalog bytes.
async fn source_pack_of(kv: &MemKvStore, bucket_id: u64, key: &str) -> (u64, Vec<u8>) {
  let raw_cur = read_raw_key(kv, &object_current_key(bucket_id, key))
    .await
    .expect("source object row");
  let cur: ObjectCurrentRecord = icode::decode(&raw_cur).expect("decode ObjectCurrentRecord");
  assert_eq!(
    cur.placement,
    Placement::Pack,
    "{key} must be placed in a sealed pack volume"
  );
  let bref = cur.blob_ref.expect("packed source must carry a blob_ref");
  assert!(bref.packed, "{key} blob_ref must point into a pack volume");
  let cat_raw = read_raw_key(kv, &pack_catalog_key(bref.pack_id))
    .await
    .expect("pack catalog of source object");
  let cat: PackCatalogRecord = icode::decode(&cat_raw).expect("decode PackCatalogRecord");
  assert!(cat.sealed, "source pack volume must be sealed");
  assert_eq!(
    cat.pack_id, bref.pack_id,
    "catalog must describe the source pack"
  );
  (bref.pack_id, cat_raw)
}

fn pack_volume_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key")
}

#[hio::test]
async fn gv4_63_corrupt_pack_obj_ref_key_aborts_compaction_and_keeps_old_volume() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let pack_id = 7u64;
  let old_key = ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key");
  obj
    .put(&old_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed old pack volume");
  let cat = PackCatalogRecord {
    bucket_id: 0,
    pack_id,
    total_byte: 100,
    live_byte: 0,
    sealed: true,
  };
  write_raw_key(&kv, pack_catalog_key(pack_id), icode::encode(&cat)).await;
  let (mut corrupt_key, _) = pack_obj_ref_pack_range(pack_id);
  corrupt_key.push(0xFF);
  write_raw_key(&kv, corrupt_key, malformed_record_bytes()).await;

  let err = store
    .compact_low_live_packs(50, 8)
    .await
    .expect_err("corrupt PackObjRef key must abort compaction");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "corrupt PackObjRef key must surface an explicit internal error"
  );
  assert!(
    kv.get(&pack_catalog_key(pack_id), None, None)
      .await
      .expect("probe pack catalog")
      .is_some(),
    "catalog of pack with corrupt PackObjRef key must be preserved"
  );
  assert!(
    obj.head(&old_key).await.is_ok(),
    "old pack volume must not be deleted after corrupt key abort"
  );
}

#[hio::test]
async fn gv4_63_corrupt_pack_catalog_record_aborts_compaction_and_keeps_old_volume() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let pack_id = 9u64;
  let old_key = ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key");
  obj
    .put(&old_key, b"PKVOL001dummy", PutCond::default())
    .await
    .expect("seed old pack volume");
  let cat_key = pack_catalog_key(pack_id);
  write_raw_key(&kv, cat_key.clone(), malformed_record_bytes()).await;

  let err = store
    .compact_low_live_packs(50, 8)
    .await
    .expect_err("corrupt PackCatalogRecord must abort compaction");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "corrupt PackCatalogRecord must surface an explicit internal error"
  );
  assert!(
    kv.get(&cat_key, None, None)
      .await
      .expect("probe pack catalog")
      .is_some(),
    "corrupt pack catalog record must be preserved for diagnosis"
  );
  assert!(
    obj.head(&old_key).await.is_ok(),
    "old pack volume must not be deleted after corrupt catalog abort"
  );
}

#[hio::test]
async fn gv4_63_corrupt_pack_catalog_record_aborts_copy_object() {
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .expect("bootstrap root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "gv463copy", "gv463copy", b"gv463-secret").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  bound.store().set_pack_batch_cfg(64 * 1024, 1);
  let addr = bound.local_addr().expect("local_addr");
  let host = addr.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let creds = (ak.as_str(), sk.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv463copy", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "gv463copy")
    .await
    .expect("lookup bucket")
    .expect("bucket row")
    .resource_id;
  let body = vec![0x5A_u8; 20 * 1024];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv463copy/src.bin",
      creds,
      &[],
      &body,
    )
    .await
    .status,
    200
  );

  let (pack_id, good_cat) = source_pack_of(&kv, bid, "src.bin").await;
  let volume_key = pack_volume_key(pack_id);
  assert!(
    obj.head(&volume_key).await.is_ok(),
    "source object must reference an existing sealed pack volume"
  );
  let src_ref_before = read_raw_key(&kv, &object_current_key(bid, "src.bin")).await;
  write_raw_key(&kv, pack_catalog_key(pack_id), malformed_record_bytes()).await;

  let copy_hdrs: &[(&str, &str)] = &[("x-amz-copy-source", "/gv463copy/src.bin")];
  let resp = send_signed(
    (addr, &host),
    "PUT",
    "/gv463copy/dst.bin",
    creds,
    copy_hdrs,
    b"",
  )
  .await;
  assert_eq!(
    resp.status,
    500,
    "corrupt PackCatalogRecord must fail CopyObject: {}",
    resp.body_str()
  );
  assert_eq!(
    xml_tag(resp.body_str(), "Code").as_deref(),
    Some("InternalError"),
    "corrupt PackCatalogRecord must surface InternalError on CopyObject"
  );
  assert!(
    read_raw_key(&kv, &object_current_key(bid, "dst.bin"))
      .await
      .is_none(),
    "failed copy must not publish the destination object"
  );
  assert_eq!(
    read_raw_key(&kv, &object_current_key(bid, "src.bin")).await,
    src_ref_before,
    "failed copy must leave the source object reference untouched"
  );
  assert!(
    obj.head(&volume_key).await.is_ok(),
    "failed copy must keep the source pack volume readable"
  );

  write_raw_key(&kv, pack_catalog_key(pack_id), good_cat).await;
  let resp = send_signed(
    (addr, &host),
    "PUT",
    "/gv463copy/dst.bin",
    creds,
    copy_hdrs,
    b"",
  )
  .await;
  assert_eq!(
    resp.status,
    200,
    "restored PackCatalogRecord must allow CopyObject: {}",
    resp.body_str()
  );
  let got = send_signed((addr, &host), "GET", "/gv463copy/dst.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200, "GET copied object: {}", got.body_str());
  assert_eq!(
    got.body, body,
    "copied body must match the source byte for byte"
  );
  stop.trigger();
  let _ = srv.await;
}

async fn put_packed_obj(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  path: &str,
  body: &[u8],
) {
  let resp = send_signed((addr, host), "PUT", path, creds, &[], body).await;
  assert_eq!(resp.status, 200, "PUT {path}: {}", resp.body_str());
}

/// Returns raw `PackObjRef` rows stored for `pack_id`.
async fn pack_ref_pairs(kv: &GateKvStore, pack_id: u64) -> Vec<KvPair> {
  let (start, end) = pack_obj_ref_pack_range(pack_id);
  kv.scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan pack refs")
}

struct InterruptedCompact {
  kv: GateKvStore,
  obj: PackTestObj,
  addr: SocketAddr,
  host: String,
  bucket: &'static str,
  ak: String,
  sk: Vec<u8>,
  old_pack_id: u64,
  new_pack_id: u64,
  expected: Vec<(String, Vec<u8>)>,
  stop: Shutdown,
  srv: JoinHandle<()>,
}

impl InterruptedCompact {
  fn creds(&self) -> (&str, &[u8]) {
    (self.ak.as_str(), self.sk.as_slice())
  }

  async fn assert_volume_state_preserved(&self, old_ref_cnt: usize, new_ref_cnt: usize) {
    let old_cat = load_catalog(&self.kv, self.old_pack_id)
      .await
      .expect("old pack catalog must survive corrupt compaction abort");
    assert!(old_cat.sealed, "old pack catalog must stay sealed");
    let new_cat = load_catalog(&self.kv, self.new_pack_id)
      .await
      .expect("new pack catalog must survive corrupt compaction abort");
    assert!(!new_cat.sealed, "new pack catalog must stay unsealed");
    assert!(
      self.obj.head(&pack_vol_key(self.old_pack_id)).await.is_ok(),
      "old pack volume must not be deleted after corrupt abort"
    );
    assert!(
      self.obj.head(&pack_vol_key(self.new_pack_id)).await.is_ok(),
      "compaction target volume must not be deleted after corrupt abort"
    );
    assert_eq!(
      pack_ref_pairs(&self.kv, self.old_pack_id).await.len(),
      old_ref_cnt,
      "unmigrated old pack references must remain intact"
    );
    assert_eq!(
      pack_ref_pairs(&self.kv, self.new_pack_id).await.len(),
      new_ref_cnt,
      "migrated target references must remain intact"
    );
  }

  async fn assert_retry_bodies_intact(&self) {
    let cats = list_all_catalogs(&self.kv).await;
    assert_eq!(cats.len(), 1, "successful retry must retire the old pack");
    assert_eq!(cats[0].pack_id, self.new_pack_id);
    assert!(cats[0].sealed, "target pack must be sealed after retry");
    assert_eq!(
      cats[0].live_byte,
      (BATCH_OBJ_CNT * BATCH_OBJ_LEN) as u64,
      "target live byte total must count every object once"
    );
    assert!(
      load_catalog(&self.kv, self.old_pack_id).await.is_none(),
      "old pack catalog must be removed after retry"
    );
    for (key, body) in &self.expected {
      let path = format!("/{}/{key}", self.bucket);
      let resp = send_signed(
        (self.addr, &self.host),
        "GET",
        &path,
        self.creds(),
        &[],
        b"",
      )
      .await;
      assert_eq!(resp.status, 200, "GET {path}: {}", resp.body_str());
      assert_eq!(&resp.body, body, "body of {key} must stay byte-identical");
    }
  }

  async fn finish(self) {
    self.stop.trigger();
    let _ = timeout(Duration::from_secs(2), self.srv).await;
  }
}

/// Runs a multi-batch compaction, interrupts it after the first committed migration batch,
/// and leaves the takeover state intact with references on both old and target volumes.
async fn start_interrupted_compaction(bucket: &'static str) -> InterruptedCompact {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let secret = format!("secret-{bucket}");
  let (ak, sk) = setup_owner(&kv, bucket, bucket, secret.as_bytes())
    .await
    .expect("setup owner");
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  bound
    .store()
    .set_pack_batch_cfg(BATCH_OBJ_CNT * (BATCH_OBJ_LEN + 64), 5_000);
  let addr = bound.local_addr().expect("local addr");
  let host = addr.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let creds = (ak.as_str(), sk.as_slice());
  let bucket_path = format!("/{bucket}");
  let resp = send_signed((addr, &host), "PUT", &bucket_path, creds, &[], b"").await;
  assert_eq!(resp.status, 200, "create bucket: {}", resp.body_str());

  let mut expected = Vec::with_capacity(BATCH_OBJ_CNT);
  let mut tasks = Vec::with_capacity(BATCH_OBJ_CNT);
  for i in 0..BATCH_OBJ_CNT {
    let key = format!("obj-{i:02}.bin");
    let body = make_payload(i as u8, BATCH_OBJ_LEN);
    expected.push((key.clone(), body.clone()));
    let path = format!("/{bucket}/{key}");
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    tasks.push(spawn_local(async move {
      put_packed_obj(addr, &host_c, (&ak_c, &sk_c), &path, &body).await;
    }));
  }
  for task in tasks {
    task.await.expect("put object task");
  }

  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1, "setup must seal all objects into one pack");
  let old_pack_id = cats[0].pack_id;
  assert!(cats[0].sealed, "seeded pack must be sealed");

  kv.arm_second_batch_failure();
  let compactor = S3Store::new(kv.clone(), obj.clone()).expect("compactor");
  assert!(
    compactor
      .compact_packed_volume_by_id(old_pack_id)
      .await
      .is_err(),
    "injected second batch failure must interrupt compaction"
  );
  drop(compactor);
  kv.clear_batch_failure();

  let cats = list_all_catalogs(&kv).await;
  assert_eq!(
    cats.len(),
    2,
    "interrupted compaction must keep old and target pack catalogs"
  );
  let old_cat = cats
    .iter()
    .find(|cat| cat.pack_id == old_pack_id)
    .expect("old pack catalog");
  assert!(old_cat.sealed, "old pack catalog must remain sealed");
  let new_cat = cats
    .iter()
    .find(|cat| cat.pack_id != old_pack_id)
    .expect("target pack catalog");
  let new_pack_id = new_cat.pack_id;
  assert!(
    !new_cat.sealed,
    "interrupted target catalog must stay unsealed"
  );

  let new_ref_cnt = pack_ref_pairs(&kv, new_pack_id).await.len();
  let old_ref_cnt = pack_ref_pairs(&kv, old_pack_id).await.len();
  assert_eq!(
    new_ref_cnt, COMPACT_BATCH_REFS,
    "first committed batch must migrate one full transaction of refs"
  );
  assert_eq!(
    old_ref_cnt,
    BATCH_OBJ_CNT - COMPACT_BATCH_REFS,
    "remaining refs must stay on the old pack for takeover migration"
  );
  assert!(
    new_ref_cnt > 0 && old_ref_cnt > 0,
    "takeover requires live references on both volumes"
  );
  assert!(
    obj.head(&pack_vol_key(old_pack_id)).await.is_ok(),
    "old pack volume must survive interruption"
  );
  assert!(
    obj.head(&pack_vol_key(new_pack_id)).await.is_ok(),
    "target pack volume must survive interruption"
  );

  InterruptedCompact {
    kv,
    obj,
    addr,
    host,
    bucket,
    ak,
    sk,
    old_pack_id,
    new_pack_id,
    expected,
    stop,
    srv,
  }
}

#[hio::test]
async fn gv4_63_corrupt_pack_obj_ref_key_aborts_recovery_compaction_and_keeps_old_volume() {
  let fx = start_interrupted_compaction("gv463key").await;
  let victim = pack_ref_pairs(&fx.kv, fx.old_pack_id)
    .await
    .into_iter()
    .next()
    .expect("remaining old pack ref");
  let corrupt_key = {
    let mut key = victim.key.clone();
    key.push(0xFF);
    key
  };
  write_raw_key(&fx.kv, corrupt_key.clone(), victim.val.clone()).await;
  delete_raw_key(&fx.kv, &victim.key).await;

  expire_compact_targets(&fx.kv).await;
  let restarted = S3Store::new(fx.kv.clone(), fx.obj.clone()).expect("restarted store");
  let err = restarted
    .compact_packed_volume_by_id(fx.old_pack_id)
    .await
    .expect_err("corrupt PackObjRef key must abort recovery compaction");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "recovery compaction must surface an explicit internal error for corrupt key"
  );
  assert_eq!(
    err.message(),
    "corrupt PackObjRef key",
    "corrupt key must be reported from the migration phase"
  );
  fx.assert_volume_state_preserved(BATCH_OBJ_CNT - COMPACT_BATCH_REFS, COMPACT_BATCH_REFS)
    .await;

  delete_raw_key(&fx.kv, &corrupt_key).await;
  write_raw_key(&fx.kv, victim.key, victim.val).await;
  let new_pack_id = restarted
    .compact_packed_volume_by_id(fx.old_pack_id)
    .await
    .expect("retry after key repair must not fail")
    .expect("retry must finish compaction");
  assert_eq!(new_pack_id, fx.new_pack_id);
  fx.assert_retry_bodies_intact().await;
  fx.finish().await;
}

#[hio::test]
async fn gv4_63_corrupt_pack_obj_ref_value_aborts_recovery_compaction_and_keeps_old_volume() {
  let fx = start_interrupted_compaction("gv463val").await;
  let victim = pack_ref_pairs(&fx.kv, fx.old_pack_id)
    .await
    .into_iter()
    .next()
    .expect("remaining old pack ref");
  write_raw_key(&fx.kv, victim.key.clone(), malformed_record_bytes()).await;

  expire_compact_targets(&fx.kv).await;
  let restarted = S3Store::new(fx.kv.clone(), fx.obj.clone()).expect("restarted store");
  let err = restarted
    .compact_packed_volume_by_id(fx.old_pack_id)
    .await
    .expect_err("corrupt PackObjRef value must abort recovery compaction");
  assert_eq!(
    err.code(),
    S3ErrCode::InternalError,
    "recovery compaction must surface an explicit internal error for corrupt value"
  );
  assert_eq!(
    err.message(),
    "corrupt PackObjRef value",
    "corrupt value must be reported from the migration phase"
  );
  fx.assert_volume_state_preserved(BATCH_OBJ_CNT - COMPACT_BATCH_REFS, COMPACT_BATCH_REFS)
    .await;

  write_raw_key(&fx.kv, victim.key, victim.val).await;
  let new_pack_id = restarted
    .compact_packed_volume_by_id(fx.old_pack_id)
    .await
    .expect("retry after value repair must not fail")
    .expect("retry must finish compaction");
  assert_eq!(new_pack_id, fx.new_pack_id);
  fx.assert_retry_bodies_intact().await;
  fx.finish().await;
}
