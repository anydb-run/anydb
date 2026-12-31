//! Regression tests for `GV2_09`: S3 lifecycle expiration must deduct tenant
//! usage/quota (`logical_bytes`, `obj_cnt`, `meta_bytes`), keep `DeleteMarker` at
//! zero data/object deduction, and persist `WriteIntentTarget::RetiredBlob` before
//! transaction commit so failed physical deletes are reclaimed on cleanup sweeps.

mod common;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PACK_MAX_BYTE,
  key::{OBJ_PREFIX, OBJ_WRITE_INTENT},
};
use anydb_s3_gateway::{
  NoopQuotaLease, S3GatewayCfg, S3GatewayHooks, S3QuotaLedger, S3Store, S3UsageAccumulator,
  S3UsageFlushEntry, S3UsageSink, bind_s3_gateway_with_hooks,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineId, EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::spawn_local;

const MS_PER_DAY: u64 = 86_400 * 1_000;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct RecordingSink {
  batches: Rc<RefCell<Vec<Vec<S3UsageFlushEntry>>>>,
}

impl RecordingSink {
  fn net_totals(
    &self,
    acc: &S3UsageAccumulator<Self>,
    tenant_id: u64,
    bucket_id: u64,
  ) -> (i64, i64, i64) {
    let _ = acc.flush();
    let mut logical = 0i64;
    let mut obj_cnt = 0i64;
    let mut meta_bytes = 0i64;
    for batch in self.batches.borrow().iter() {
      for entry in batch {
        if entry.key.tenant_id.get() == tenant_id && entry.key.bucket_id == bucket_id {
          let raw = entry.to_usage_delta_row();
          let meta = entry.to_usage_meta_delta_row(1, 1);
          logical = logical.saturating_add(raw.byte_cnt);
          obj_cnt = obj_cnt.saturating_add(raw.obj_cnt);
          meta_bytes = meta_bytes.saturating_add(meta.byte_cnt);
        }
      }
    }
    (logical, obj_cnt, meta_bytes)
  }
}

impl S3UsageSink for RecordingSink {
  fn flush_batch(&self, entries: &[S3UsageFlushEntry]) {
    self.batches.borrow_mut().push(entries.to_vec());
  }
}

#[derive(Clone, Default)]
struct FaultyDeleteObjStore {
  inner: MemObjStore,
  fail_next_delete: Rc<Cell<bool>>,
}

impl ObjStore for FaultyDeleteObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail_next_delete.replace(false) {
      return Err(ObjErr::Backend("injected obj.delete failure".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultyDeleteObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_millis() as u64)
}

#[hio::test]
async fn lifecycle_expiration_deducts_quota_and_recovers_failed_obj_delete() -> TestResult {
  let kv = MemKvStore::new();
  let obj = FaultyDeleteObjStore::default();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let (tid, _owner, ak, sk) =
    setup_tenant_owner(&plane, "gv209", "gv209", b"gv209-lifecycle-secret").await;

  let sink = RecordingSink::default();
  let usage = Rc::new(S3UsageAccumulator::new(sink.clone()));
  let quota = Rc::new(S3QuotaLedger::default());
  let stop = Shutdown::new();
  let bound = bind_s3_gateway_with_hooks(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
    S3GatewayHooks {
      usage: Rc::clone(&usage),
      quota: Rc::clone(&quota),
    },
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  let store = S3Store::new_with_hooks(
    kv.clone(),
    obj.clone(),
    Rc::clone(&usage),
    Rc::clone(&quota),
  )?;

  // 1. Unversioned bucket: PUT strip object (> PACK_MAX_BYTE) and verify Expiration zeroes usage.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv209-exp", creds, &[], b"")
      .await
      .status,
    200
  );
  let exp_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "gv209-exp")
    .await?
    .ok_or("missing gv209-exp resource")?;
  let payload_len = (PACK_MAX_BYTE as usize) + 1024;
  let body_a = vec![0x31_u8; payload_len];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-exp/a.bin",
      creds,
      &[],
      &body_a
    )
    .await
    .status,
    200
  );
  let expected_meta = ("a.bin".len() + 64) as i64;
  assert_eq!(
    sink.net_totals(&usage, tid.get(), exp_res.resource_id),
    (payload_len as i64, 1, expected_meta)
  );

  // Set bucket quota exact to `payload_len`, confirming 2nd object is rejected before expiration.
  let quota_xml = format!(
    "<QuotaConfiguration><MaxLogicalBytes>{payload_len}</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>"
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-exp?quota",
      creds,
      &[],
      quota_xml.as_bytes()
    )
    .await
    .status,
    200
  );
  assert_ne!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-exp/b.bin",
      creds,
      &[],
      &body_a
    )
    .await
    .status,
    200
  );

  let exp_lc = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-all</ID>
      <Filter><Prefix></Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-exp?lifecycle",
      creds,
      &[],
      exp_lc
    )
    .await
    .status,
    200
  );
  let day2 = now_epoch_ms().saturating_add(2 * MS_PER_DAY);
  assert_eq!(store.sweep_lifecycle_at(day2).await?, 1);
  assert_eq!(
    sink.net_totals(&usage, tid.get(), exp_res.resource_id),
    (0, 0, 0),
    "unversioned Expiration must zero logical_bytes, obj_cnt, and meta_bytes"
  );
  // Quota must now allow writing a new object up to the limit.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-exp/b.bin",
      creds,
      &[],
      &body_a
    )
    .await
    .status,
    200
  );
  // Arm obj.delete failure for b.bin on the next Expiration sweep to verify RetiredBlob recovery.
  let day4 = day2.saturating_add(2 * MS_PER_DAY);
  obj.fail_next_delete.set(true);
  assert!(
    store.sweep_lifecycle_at(day4).await.is_err(),
    "injected obj.delete error must propagate rather than vanish silently"
  );
  assert_eq!(
    sink.net_totals(&usage, tid.get(), exp_res.resource_id),
    (0, 0, 0),
    "committed KV expiration still deducts usage even when obj.delete fails"
  );
  let intent_start = vec![OBJ_PREFIX, OBJ_WRITE_INTENT];
  let intent_end = vec![OBJ_PREFIX, OBJ_WRITE_INTENT.saturating_add(1)];
  let lingering_intents = kv
    .scan(
      &KeyRange::forward(intent_start.clone(), intent_end.clone(), 64),
      None,
      None,
    )
    .await?;
  assert_eq!(
    lingering_intents.len(),
    1,
    "failed obj.delete must leave persisted WriteIntentTarget::RetiredBlob"
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 32))
      .await?
      .item_li
      .len(),
    1,
    "underlying orphan blob must remain until cleanup sweep retries"
  );

  // Re-running cleanup sweep without faults deletes both the orphan blob and the lingering intent.
  let swept = store.sweep_pending_cleanups(None).await?;
  assert_eq!(swept, 1);
  assert_eq!(
    kv.scan(&KeyRange::forward(intent_start, intent_end, 64), None, None)
      .await?
      .len(),
    0,
    "cleanup sweep must clear persisted RetiredBlob intent"
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 32))
      .await?
      .item_li
      .len(),
    0,
    "cleanup sweep must delete underlying orphan blob"
  );

  // 2. Versioned bucket: Expiration -> DeleteMarker (0 deduction), NoncurrentVersionExpiration -> 0,
  //    then ExpiredObjectDeleteMarker -> remains 0 (DeleteMarker never over-deducts).
  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv209-ver", creds, &[], b"")
      .await
      .status,
    200
  );
  let ver_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "gv209-ver")
    .await?
    .ok_or("missing gv209-ver resource")?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-ver?versioning",
      creds,
      &[],
      br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
    )
    .await
    .status,
    200
  );
  let ver_len = (PACK_MAX_BYTE as usize) + 2048;
  let ver_body = vec![0x42_u8; ver_len];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-ver/v.bin",
      creds,
      &[],
      &ver_body
    )
    .await
    .status,
    200
  );
  let ver_meta = ("v.bin".len() + 64) as i64;
  assert_eq!(
    sink.net_totals(&usage, tid.get(), ver_res.resource_id),
    (ver_len as i64, 1, ver_meta)
  );

  // Install current Expiration only first, creating a DeleteMarker above the noncurrent version.
  let lc_step1 = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-current</ID>
      <Filter><Prefix></Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-ver?lifecycle",
      creds,
      &[],
      lc_step1
    )
    .await
    .status,
    200
  );
  let t1 = now_epoch_ms().saturating_add(2 * MS_PER_DAY);
  assert_eq!(store.sweep_lifecycle_at(t1).await?, 1);
  assert_eq!(
    sink.net_totals(&usage, tid.get(), ver_res.resource_id),
    (ver_len as i64, 1, ver_meta),
    "inserting DeleteMarker on versioned current must not deduct noncurrent data usage"
  );

  // Now enable NoncurrentVersionExpiration + ExpiredObjectDeleteMarker and expire noncurrent version.
  let lc_step2 = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-noncurrent-and-dm</ID>
      <Filter><Prefix></Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>
      <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-ver?lifecycle",
      creds,
      &[],
      lc_step2
    )
    .await
    .status,
    200
  );
  let t2 = t1.saturating_add(2 * MS_PER_DAY);
  assert_eq!(store.sweep_lifecycle_at(t2).await?, 1);
  assert_eq!(
    sink.net_totals(&usage, tid.get(), ver_res.resource_id),
    (0, 0, 0),
    "NoncurrentVersionExpiration must zero tenant usage"
  );

  // Next pass cleans up the sole DeleteMarker and must keep net usage exactly (0, 0, 0).
  assert_eq!(store.sweep_lifecycle_at(t2).await?, 1);
  assert_eq!(
    sink.net_totals(&usage, tid.get(), ver_res.resource_id),
    (0, 0, 0),
    "expiring sole DeleteMarker must not deduct data bytes or obj_cnt"
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 32))
      .await?
      .item_li
      .len(),
    0
  );

  let _ = NoopQuotaLease;
  stop.trigger();
  srv.await??;
  Ok(())
}

#[hio::test]
async fn lifecycle_unknown_filter_rejected_and_unmatched_usage_unchanged() -> TestResult {
  let kv = MemKvStore::new();
  let obj = FaultyDeleteObjStore::default();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let (tid, _owner, ak, sk) =
    setup_tenant_owner(&plane, "gv209f", "gv209f", b"gv209-filter-secret").await;

  let sink = RecordingSink::default();
  let usage = Rc::new(S3UsageAccumulator::new(sink.clone()));
  let quota = Rc::new(S3QuotaLedger::default());
  let stop = Shutdown::new();
  let bound = bind_s3_gateway_with_hooks(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
    S3GatewayHooks {
      usage: Rc::clone(&usage),
      quota: Rc::clone(&quota),
    },
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });
  let store = S3Store::new_with_hooks(
    kv.clone(),
    obj.clone(),
    Rc::clone(&usage),
    Rc::clone(&quota),
  )?;

  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv209-filter", creds, &[], b"")
      .await
      .status,
    200
  );
  let res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "gv209-filter")
    .await?
    .ok_or("missing gv209-filter resource")?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-filter?versioning",
      creds,
      &[],
      br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
    )
    .await
    .status,
    200
  );
  let p1 = send_signed(
    (addr, &host),
    "PUT",
    "/gv209-filter/untagged/keep.bin",
    creds,
    &[],
    b"keep-v1",
  )
  .await;
  assert_eq!(p1.status, 200);
  let v1 = p1
    .header("x-amz-version-id")
    .ok_or("missing v1 version id")?
    .to_owned();
  let p2 = send_signed(
    (addr, &host),
    "PUT",
    "/gv209-filter/untagged/keep.bin",
    creds,
    &[],
    b"keep-v2",
  )
  .await;
  assert_eq!(p2.status, 200);
  let v2 = p2
    .header("x-amz-version-id")
    .ok_or("missing v2 version id")?
    .to_owned();
  let before = sink.net_totals(&usage, tid.get(), res.resource_id);
  assert!(before.0 > 0 && before.1 > 0);

  let invalid_docs = [
    "<LifecycleConfiguration><Rule><ID>bad-tag</ID><Filter><Tag><Key>tier</Key><Value>tmp</Value></Tag></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
    "<LifecycleConfiguration><Rule><ID>bad-gt</ID><Filter><ObjectSizeGreaterThan>8</ObjectSizeGreaterThan></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
    "<LifecycleConfiguration><Rule><ID>bad-lt</ID><Filter><ObjectSizeLessThan>8</ObjectSizeLessThan></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
    "<LifecycleConfiguration><Rule><ID>bad-and</ID><Filter><And><Prefix>untagged/</Prefix><Tag><Key>tier</Key><Value>tmp</Value></Tag></And></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
    "<LifecycleConfiguration><Rule><ID>bad-dup</ID><Filter><Prefix>logs/</Prefix></Filter><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
  ];
  for doc in invalid_docs {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        "/gv209-filter?lifecycle",
        creds,
        &[],
        doc.as_bytes(),
      )
      .await
      .status,
      400
    );
    assert_eq!(
      send_signed(
        (addr, &host),
        "GET",
        "/gv209-filter?lifecycle",
        creds,
        &[],
        b""
      )
      .await
      .status,
      404
    );
  }

  let good_lc = br#"<LifecycleConfiguration>
    <Rule>
      <ID>logs-only</ID>
      <Filter><Prefix>logs/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
      <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv209-filter?lifecycle",
      creds,
      &[],
      good_lc,
    )
    .await
    .status,
    200
  );
  let saved_lc = send_signed(
    (addr, &host),
    "GET",
    "/gv209-filter?lifecycle",
    creds,
    &[],
    b"",
  )
  .await
  .body_str()
  .to_owned();
  assert!(saved_lc.contains("<Prefix>logs/</Prefix>"));
  for doc in invalid_docs {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        "/gv209-filter?lifecycle",
        creds,
        &[],
        doc.as_bytes(),
      )
      .await
      .status,
      400
    );
    assert_eq!(
      send_signed(
        (addr, &host),
        "GET",
        "/gv209-filter?lifecycle",
        creds,
        &[],
        b""
      )
      .await
      .body_str(),
      saved_lc.as_str()
    );
  }

  let swept = store
    .sweep_lifecycle_at(now_epoch_ms().saturating_add(2 * MS_PER_DAY))
    .await?;
  assert_eq!(swept, 0);
  assert_eq!(
    sink.net_totals(&usage, tid.get(), res.resource_id),
    before,
    "unmatched objects and versions must keep usage unchanged"
  );
  let current = send_signed(
    (addr, &host),
    "GET",
    "/gv209-filter/untagged/keep.bin",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (current.status, current.body.as_slice()),
    (200, b"keep-v2".as_slice())
  );
  let get_v1 = send_signed(
    (addr, &host),
    "GET",
    &format!("/gv209-filter/untagged/keep.bin?versionId={v1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_v1.status, get_v1.body.as_slice()),
    (200, b"keep-v1".as_slice())
  );
  let get_v2 = send_signed(
    (addr, &host),
    "GET",
    &format!("/gv209-filter/untagged/keep.bin?versionId={v2}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_v2.status, get_v2.body.as_slice()),
    (200, b"keep-v2".as_slice())
  );

  stop.trigger();
  srv.await??;
  Ok(())
}
