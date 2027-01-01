//! `GV1_22` E2E tests for S3 bucket lifecycle background executor:
//! 1) Expiration (`Days` / `Date`) including real `BoundS3Server` background scheduling
//! 2) `NoncurrentVersionExpiration` with current-version protection
//! 3) `AbortIncompleteMultipartUpload` with part blob reclamation
//! 4) `ObjectLock` compliance retention and legal-hold protection

mod common;

use core::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{
  OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION, OBJ_PREFIX, OBJ_VERSION_LIST, OBJ_VERSION_META,
};
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::{
  spawn_local,
  time::{sleep, timeout},
};

const MS_PER_DAY: u64 = 86_400 * 1_000;

#[hio::test]
async fn gv1_22_lifecycle_expiration_noncurrent_multipart_and_object_lock_e2e() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "gv122", "gv122", b"secret-gv122-lifecycle-e2e").await;

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(20)),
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

  // 1. Scheduled background lifecycle execution in `BoundS3Server::serve` for unversioned `<Date>`.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/lc-bg", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-bg/logs/old.txt",
      creds,
      &[],
      b"stale-log"
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-bg/keep/live.txt",
      creds,
      &[],
      b"keep-me"
    )
    .await
    .status,
    200
  );
  let past_date_lc = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-logs-by-date</ID>
      <Filter><Prefix>logs/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Date>2020-01-01T00:00:00.000Z</Date></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-bg?lifecycle",
      creds,
      &[],
      past_date_lc
    )
    .await
    .status,
    200
  );
  let mut expired_in_bg = false;
  for _ in 0..40 {
    sleep(Duration::from_millis(20)).await;
    let probe = send_signed((addr, &host), "GET", "/lc-bg/logs/old.txt", creds, &[], b"").await;
    if probe.status == 404 {
      assert!(probe.body_str().contains("<Code>NoSuchKey</Code>"));
      expired_in_bg = true;
      break;
    }
  }
  assert!(
    expired_in_bg,
    "background lifecycle task must expire logs/old.txt"
  );
  let keep = send_signed(
    (addr, &host),
    "GET",
    "/lc-bg/keep/live.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (keep.status, keep.body.as_slice()),
    (200, b"keep-me".as_slice())
  );
  // Unversioned objects omit 0x35/0x11 and expired objects must leave only keep/live.txt in 0x10/0x36.
  let vm_rows = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_VERSION_META],
        vec![OBJ_PREFIX, OBJ_VERSION_META + 1],
        16,
      ),
      None,
      None,
    )
    .await
    .expect("scan version meta");
  assert!(
    vm_rows.is_empty(),
    "unversioned bucket must not leave version meta rows"
  );
  let ver_rows = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_OBJECT_VERSION],
        vec![OBJ_PREFIX, OBJ_OBJECT_VERSION + 1],
        16,
      ),
      None,
      None,
    )
    .await
    .expect("scan object version");
  assert!(
    ver_rows.is_empty(),
    "unversioned bucket must not leave object version rows"
  );
  let cur_rows = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_OBJECT_CURRENT],
        vec![OBJ_PREFIX, OBJ_OBJECT_CURRENT + 1],
        16,
      ),
      None,
      None,
    )
    .await
    .expect("scan current");
  assert_eq!(
    cur_rows.len(),
    1,
    "only keep/live.txt current row may remain"
  );
  let vl_rows = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_VERSION_LIST],
        vec![OBJ_PREFIX, OBJ_VERSION_LIST + 1],
        16,
      ),
      None,
      None,
    )
    .await
    .expect("scan version list");
  assert_eq!(
    vl_rows.len(),
    1,
    "only keep/live.txt version-list row may remain"
  );

  // 2. NoncurrentVersionExpiration + current-version protection + AbortIncompleteMultipartUpload + ObjectLock.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-ver",
      creds,
      &[("x-amz-bucket-object-lock-enabled", "true")],
      b"",
    )
    .await
    .status,
    200
  );

  // Versioned object `ver/doc.txt`: v1 (noncurrent) + v2 (current).
  let p_v1 = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/ver/doc.txt",
    creds,
    &[],
    b"v1",
  )
  .await;
  assert_eq!(p_v1.status, 200);
  let v1 = p_v1.header("x-amz-version-id").expect("v1").to_owned();
  let p_v2 = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/ver/doc.txt",
    creds,
    &[],
    b"v2",
  )
  .await;
  assert_eq!(p_v2.status, 200);
  let v2 = p_v2.header("x-amz-version-id").expect("v2").to_owned();

  // ObjectLock-protected objects (COMPLIANCE retention & Legal Hold ON) plus an unlocked sibling.
  let p_comp = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/lock/comp.txt",
    creds,
    &[
      ("x-amz-object-lock-mode", "COMPLIANCE"),
      (
        "x-amz-object-lock-retain-until-date",
        "2099-01-01T00:00:00Z",
      ),
    ],
    b"compliance-locked",
  )
  .await;
  assert_eq!(p_comp.status, 200);
  let p_hold = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/lock/hold.txt",
    creds,
    &[("x-amz-object-lock-legal-hold", "ON")],
    b"legal-hold-locked",
  )
  .await;
  assert_eq!(p_hold.status, 200);
  let p_free = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/lock/free.txt",
    creds,
    &[],
    b"unlocked",
  )
  .await;
  assert_eq!(p_free.status, 200);

  // Also add a COMPLIANCE-locked noncurrent version under `lock/nc.txt` + unlocked current v2.
  let p_nc_lock = send_signed(
    (addr, &host),
    "PUT",
    "/lc-ver/lock/nc.txt",
    creds,
    &[
      ("x-amz-object-lock-mode", "COMPLIANCE"),
      (
        "x-amz-object-lock-retain-until-date",
        "2099-01-01T00:00:00Z",
      ),
    ],
    b"locked-noncurrent",
  )
  .await;
  assert_eq!(p_nc_lock.status, 200);
  let locked_nc_vid = p_nc_lock
    .header("x-amz-version-id")
    .expect("nc vid")
    .to_owned();
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-ver/lock/nc.txt",
      creds,
      &[],
      b"current-v2"
    )
    .await
    .status,
    200
  );

  // Incomplete multipart upload under `mp/` with an out-of-line 20 KiB part blob.
  let init_mp = send_signed(
    (addr, &host),
    "POST",
    "/lc-ver/mp/stale.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init_mp.status, 200);
  let uid = xml_tag(init_mp.body_str(), "UploadId").expect("uploadId");
  let part_body = vec![0x77_u8; 20 * 1024];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/lc-ver/mp/stale.bin?partNumber=1&uploadId={uid}"),
      creds,
      &[],
      &part_body,
    )
    .await
    .status,
    200
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 32))
      .await
      .expect("list")
      .item_li
      .len(),
    1,
    "part blob must exist before abort rule fires"
  );

  let ver_lc = br#"<LifecycleConfiguration>
    <Rule>
      <ID>noncurrent-ver</ID>
      <Filter><Prefix>ver/</Prefix></Filter>
      <Status>Enabled</Status>
      <NoncurrentVersionExpiration><NoncurrentDays>7</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
    <Rule>
      <ID>expire-and-protect-lock</ID>
      <Filter><Prefix>lock/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>3</Days></Expiration>
      <NoncurrentVersionExpiration><NoncurrentDays>3</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
    <Rule>
      <ID>abort-stale-mp</ID>
      <Filter><Prefix>mp/</Prefix></Filter>
      <Status>Enabled</Status>
      <AbortIncompleteMultipartUpload><DaysAfterInitiation>5</DaysAfterInitiation></AbortIncompleteMultipartUpload>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-ver?lifecycle",
      creds,
      &[],
      ver_lc
    )
    .await
    .status,
    200
  );

  // Sweep at +10 days from current epoch.
  let future_ms = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_millis() as u64)
    .saturating_add(10 * MS_PER_DAY);
  let swept = store
    .sweep_lifecycle_at(future_ms)
    .await
    .expect("sweep_lifecycle_at");
  assert!(
    swept >= 3,
    "expected at least noncurrent + free + multipart expiry, got {swept}"
  );

  // Noncurrent v1 expired; current v2 protected!
  let get_v1 = send_signed(
    (addr, &host),
    "GET",
    &format!("/lc-ver/ver/doc.txt?versionId={v1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_v1.status, 404);
  let get_v2 = send_signed(
    (addr, &host),
    "GET",
    &format!("/lc-ver/ver/doc.txt?versionId={v2}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_v2.status, get_v2.body.as_slice()),
    (200, b"v2".as_slice())
  );

  // Incomplete multipart upload aborted and part blob reclaimed!
  let list_parts = send_signed(
    (addr, &host),
    "GET",
    &format!("/lc-ver/mp/stale.bin?uploadId={uid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_parts.status, 404);
  assert!(list_parts.body_str().contains("<Code>NoSuchUpload</Code>"));
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 32))
      .await
      .expect("list")
      .item_li
      .len(),
    0,
    "aborted multipart upload part blob must be deleted"
  );

  // ObjectLock compliance retention & legal-hold entries remain intact while unlocked free.txt expires!
  let get_comp = send_signed(
    (addr, &host),
    "GET",
    "/lc-ver/lock/comp.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_comp.status, get_comp.body.as_slice()),
    (200, b"compliance-locked".as_slice())
  );
  let get_hold = send_signed(
    (addr, &host),
    "GET",
    "/lc-ver/lock/hold.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_hold.status, get_hold.body.as_slice()),
    (200, b"legal-hold-locked".as_slice())
  );
  let get_nc_lock = send_signed(
    (addr, &host),
    "GET",
    &format!("/lc-ver/lock/nc.txt?versionId={locked_nc_vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_nc_lock.status, get_nc_lock.body.as_slice()),
    (200, b"locked-noncurrent".as_slice())
  );
  let get_free = send_signed(
    (addr, &host),
    "GET",
    "/lc-ver/lock/free.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_free.status, 404);

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}

#[hio::test]
async fn gv1_22_lifecycle_rejects_unknown_filters_and_keeps_unmatched_objects() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "gv122f", "gv122f", b"secret-gv122-filter").await;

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
    send_signed((addr, &host), "PUT", "/lc-filter-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-filter-bkt?versioning",
      creds,
      &[],
      br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
    )
    .await
    .status,
    200
  );
  let put_keep = send_signed(
    (addr, &host),
    "PUT",
    "/lc-filter-bkt/untagged/keep.txt",
    creds,
    &[],
    b"keep-v1",
  )
  .await;
  assert_eq!(put_keep.status, 200);
  let keep_vid = put_keep
    .header("x-amz-version-id")
    .expect("keep version id")
    .to_owned();
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-filter-bkt/logs/old.txt",
      creds,
      &[],
      b"expire-me",
    )
    .await
    .status,
    200
  );

  let invalid_docs = [
    "<LifecycleConfiguration><Rule><ID>bad-tag</ID><Filter><Tag><Key>tier</Key><Value>tmp</Value></Tag></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-gt</ID><Filter><ObjectSizeGreaterThan>100</ObjectSizeGreaterThan></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-lt</ID><Filter><ObjectSizeLessThan>100</ObjectSizeLessThan></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-and</ID><Filter><And><Prefix>logs/</Prefix><Tag><Key>tier</Key><Value>tmp</Value></Tag></And></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-dup</ID><Filter><Prefix>logs/</Prefix></Filter><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-filter-child</ID><Filter><Foo>bar</Foo></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
    "<LifecycleConfiguration><Rule><ID>bad-rule-child</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Unknown>1</Unknown><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>".to_owned(),
  ];
  for doc in &invalid_docs {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        "/lc-filter-bkt?lifecycle",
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
        "/lc-filter-bkt?lifecycle",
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
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-filter-bkt?lifecycle",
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
    "/lc-filter-bkt?lifecycle",
    creds,
    &[],
    b"",
  )
  .await
  .body_str()
  .to_owned();
  assert!(saved_lc.contains("<Prefix>logs/</Prefix>"));
  for doc in &invalid_docs {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        "/lc-filter-bkt?lifecycle",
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
        "/lc-filter-bkt?lifecycle",
        creds,
        &[],
        b""
      )
      .await
      .body_str(),
      saved_lc.as_str(),
      "rejected lifecycle update must not overwrite the stored config"
    );
  }

  let day2 = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_millis() as u64)
    .saturating_add(2 * MS_PER_DAY);
  assert_eq!(store.sweep_lifecycle_at(day2).await.expect("sweep"), 1);

  let get_old = send_signed(
    (addr, &host),
    "GET",
    "/lc-filter-bkt/logs/old.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_old.status, 404);
  let get_keep = send_signed(
    (addr, &host),
    "GET",
    "/lc-filter-bkt/untagged/keep.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_keep.status, get_keep.body.as_slice()),
    (200, b"keep-v1".as_slice())
  );
  let get_keep_v = send_signed(
    (addr, &host),
    "GET",
    &format!("/lc-filter-bkt/untagged/keep.txt?versionId={keep_vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    (get_keep_v.status, get_keep_v.body.as_slice()),
    (200, b"keep-v1".as_slice())
  );

  // Explicit empty `<Filter/>` still applies to the whole bucket.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/lc-empty-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-empty-bkt/all.txt",
      creds,
      &[],
      b"expire-all",
    )
    .await
    .status,
    200
  );
  let empty_filter_lc = br#"<LifecycleConfiguration>
    <Rule>
      <ID>empty-filter</ID>
      <Filter/>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lc-empty-bkt?lifecycle",
      creds,
      &[],
      empty_filter_lc,
    )
    .await
    .status,
    200
  );
  assert_eq!(store.sweep_lifecycle_at(day2).await.expect("sweep"), 1);
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/lc-empty-bkt/all.txt",
      creds,
      &[],
      b""
    )
    .await
    .status,
    404
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}
