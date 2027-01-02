//! GV3_15 regressions for persistent lifecycle sweep cursors and current-version deletion guards.

mod common;

use core::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord,
  key::{object_current_key, object_version_key, version_list_key, version_meta_key},
};
use anydb_s3_gateway::{
  S3GatewayCfg, S3Store, bind_s3_gateway,
  meta::{DEFAULT_BUCKET_NS, StoredVersionId, VersionListEntry},
};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_spi_type::{EngineId, EngineMask};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::{spawn_local, time::timeout};

const MS_PER_DAY: u64 = 86_400 * 1_000;

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_millis() as u64)
}

#[hio::test]
async fn gv3_15_large_bucket_cursor_cleans_expired_bucket_within_two_rounds() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "gv315", "gv315", b"secret-gv315-cursor").await;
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
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let srv = spawn_local(async move { bound.serve().await });

  let lifecycle_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-after-one-day</ID>
      <Filter><Prefix></Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv315-a", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv315-a?lifecycle",
      creds,
      &[],
      lifecycle_xml
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv315-b", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv315-b?lifecycle",
      creds,
      &[],
      lifecycle_xml
    )
    .await
    .status,
    200
  );
  let bucket_a = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "gv315-a")
    .await
    .expect("lookup bucket a")
    .expect("bucket a");
  let bucket_b = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "gv315-b")
    .await
    .expect("lookup bucket b")
    .expect("bucket b");
  let (large_bucket, expired_bucket, expired_bucket_name) =
    if bucket_a.resource_id < bucket_b.resource_id {
      (bucket_a, bucket_b, "gv315-b")
    } else {
      (bucket_b, bucket_a, "gv315-a")
    };
  assert!(
    large_bucket.resource_id < expired_bucket.resource_id,
    "gv315 buckets must have distinct resource ids"
  );

  let expired_path = format!("/{expired_bucket_name}/expired.txt");
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &expired_path,
      creds,
      &[],
      b"expire-me"
    )
    .await
    .status,
    200
  );

  let eval_now_ms = now_epoch_ms().saturating_add(2 * MS_PER_DAY);
  let large_hlc_ms = eval_now_ms;
  let mut inserted = 0usize;
  while inserted < 4100 {
    let end = (inserted + 256).min(4100);
    let mut fences = Vec::new();
    let mut items = Vec::new();
    for idx in inserted..end {
      let key = format!("large/{idx:05}.bin");
      let vl_key = version_list_key(large_bucket.resource_id, &key, large_hlc_ms, 0, 1);
      push_unique_fence(&kv, &mut fences, &vl_key).expect("fence");
      items.push(WriteItem {
        key: vl_key,
        op: WriteOp::Put(icode::encode(&VersionListEntry::default())),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fences, &items, None)
      .await
      .expect("seed large bucket");
    inserted = end;
  }

  let expired_key = object_current_key(expired_bucket.resource_id, "expired.txt");
  let mut cleaned = false;
  for _round in 0..2 {
    store
      .sweep_lifecycle_at(eval_now_ms)
      .await
      .expect("lifecycle sweep");
    if kv
      .get(&expired_key, None, None)
      .await
      .expect("probe expired bucket")
      .is_none()
    {
      cleaned = true;
      break;
    }
  }
  assert!(
    cleaned,
    "expired bucket must be cleaned within two consecutive sweeps despite the large bucket exceeding 4100 objects"
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}

#[hio::test]
async fn gv3_15_noncurrent_delete_guard_keeps_current_version_record() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "gv315g", "gv315g", b"secret-gv315-guard").await;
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
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed((addr, &host), "PUT", "/gv315-guard", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv315-guard?versioning",
      creds,
      &[],
      br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv315-guard/doc.txt",
      creds,
      &[],
      b"live-current"
    )
    .await
    .status,
    200
  );
  let bucket = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "gv315-guard")
    .await
    .expect("lookup guard bucket")
    .expect("guard bucket");
  let cur_key = object_current_key(bucket.resource_id, "doc.txt");
  let cur_raw = kv
    .get(&cur_key, None, None)
    .await
    .expect("get current")
    .expect("current record");
  let cur: ObjectCurrentRecord = icode::decode(&cur_raw).expect("decode current");

  let phantom_hlc_ms = cur.hlc_physical_ms.saturating_add(1);
  let phantom_key = version_list_key(bucket.resource_id, "doc.txt", phantom_hlc_ms, 0, 0);
  let mut fences = Vec::new();
  push_unique_fence(&kv, &mut fences, &phantom_key).expect("fence phantom");
  let items = [WriteItem {
    key: phantom_key,
    op: WriteOp::Put(icode::encode(&VersionListEntry::default())),
    cond: WriteCond::None,
  }];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("seed phantom newer row");

  let lifecycle_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-noncurrent</ID>
      <Filter><Prefix></Prefix></Filter>
      <Status>Enabled</Status>
      <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gv315-guard?lifecycle",
      creds,
      &[],
      lifecycle_xml
    )
    .await
    .status,
    200
  );

  let eval_now_ms = phantom_hlc_ms.saturating_add(2 * MS_PER_DAY);
  let actions = store
    .sweep_lifecycle_at(eval_now_ms)
    .await
    .expect("guard sweep");
  assert_eq!(
    actions, 0,
    "delete_expired_noncurrent_version must return Ok(false) for a current version"
  );

  let version_id = StoredVersionId::Assigned {
    hlc_ms: cur.hlc_physical_ms,
    hlc_logical: cur.hlc_logical,
    seq: cur.version_seq,
  }
  .format_http()
  .expect("assigned version id");
  assert!(
    kv.get(&cur_key, None, None)
      .await
      .expect("get current after sweep")
      .is_some(),
    "current object pointer must remain"
  );
  assert!(
    kv.get(
      &object_version_key(
        bucket.resource_id,
        "doc.txt",
        cur.hlc_physical_ms,
        cur.hlc_logical,
        cur.version_seq,
      ),
      None,
      None,
    )
    .await
    .expect("get version after sweep")
    .is_some(),
    "current version record must remain"
  );
  assert!(
    kv.get(
      &version_list_key(
        bucket.resource_id,
        "doc.txt",
        cur.hlc_physical_ms,
        cur.hlc_logical,
        cur.version_seq,
      ),
      None,
      None,
    )
    .await
    .expect("get version list after sweep")
    .is_some(),
    "current version list entry must remain"
  );
  assert!(
    kv.get(
      &version_meta_key(bucket.resource_id, "doc.txt", &version_id),
      None,
      None,
    )
    .await
    .expect("get version meta after sweep")
    .is_some(),
    "current version meta must remain"
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}
