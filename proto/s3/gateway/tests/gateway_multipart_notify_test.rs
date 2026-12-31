//! E2E tests for S3 bucket notifications, ListObjectsV2, multipart uploads, DeleteObjects, and restart.

mod common;
#[path = "gateway_multipart_notify/fd1_18.rs"]
mod fd1_18;
#[path = "common/fd1_mp_list.rs"]
mod fd1_mp_list;
#[path = "common/notify_scenario.rs"]
mod notify_scenario;
#[path = "common/notify_support.rs"]
mod notify_support;

use core::{net::SocketAddr, time::Duration};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::cleanup_bucket_key;
use anydb_s3_gateway::{
  S3GatewayCfg, S3Store, bind_s3_gateway, meta::notify_route_key, uri_encode,
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{spawn_local, time::sleep};
use notify_support::{
  NotifyEndpoint, ProbeStore, assert_outbox, bucket_id, check_notify, decode_outbox_entries,
  delete_bucket, notify_xml, outbox_rows, put_bucket_ok, put_notify_ok, put_object_ok,
  register_generic_put_rule, setup_user, start_gateway,
};

struct TenantSetup {
  tenant_id: TenantId,
  ak: String,
  sk: Vec<u8>,
}

impl TenantSetup {
  fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, &self.sk)
  }
}

struct GwClient<'a> {
  addr: SocketAddr,
  host: &'a str,
  creds: (&'a str, &'a [u8]),
}

impl<'a> GwClient<'a> {
  async fn call(&self, method: &str, target: &str, body: &[u8], expect: u16) -> HttpResp {
    let resp = send_signed(
      (self.addr, self.host),
      method,
      target,
      self.creds,
      &[],
      body,
    )
    .await;
    assert_eq!(
      resp.status,
      expect,
      "{method} {target}: {}",
      resp.body_str()
    );
    resp
  }
}

async fn setup_tenant(
  plane: &TenantPlane<MemKvStore>,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> TenantSetup {
  let (tenant_id, _owner_session, ak, sk) = setup_tenant_owner(plane, name, slug, secret).await;
  TenantSetup { tenant_id, ak, sk }
}

#[hio::test]
async fn s3_gateway_notifications_listing_multipart_and_restart_durability() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let t1 = setup_tenant(&plane, "acme", "acme", b"secret-acme-1").await;
  let t2 = setup_tenant(&plane, "globex", "globex", b"secret-globex-2").await;

  let stop1 = Shutdown::new();
  let cfg = S3GatewayCfg {
    base_domain: Some(String::from("s3.example.test")),
    ..S3GatewayCfg::default()
  };
  let bound1 = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    cfg.clone(),
    stop1.clone(),
  )
  .expect("bind gateway 1");
  let addr1 = bound1.local_addr().expect("local addr 1");
  let srv1 = spawn_local(async move {
    let _ = bound1.serve().await;
  });
  let host1 = addr1.to_string();
  let c1 = GwClient {
    addr: addr1,
    host: &host1,
    creds: t1.creds(),
  };
  let c2 = GwClient {
    addr: addr1,
    host: &host1,
    creds: t2.creds(),
  };

  c1.call("PUT", "/shared", b"", 200).await;
  c2.call("PUT", "/shared", b"", 200).await;
  c2.call("PUT", "/shared/secret.txt", b"tenant2-secret", 200)
    .await;
  c1.call("PUT", "/t1-only", b"", 200).await;
  c1.call("PUT", "/t1-only/doc.txt", b"keep", 200).await;

  // 5. Bucket Notification Configuration & Transactional Event Staging.
  let notify_xml = br#"<NotificationConfiguration><CloudFunctionConfiguration><Id>n1</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>events/</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:Delete</Event><CloudFunction>/ops/handle</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>"#;
  c1.call("PUT", "/shared?notification", notify_xml, 200)
    .await;
  let get_notif = c1.call("GET", "/shared?notification", b"", 200).await;
  assert!(get_notif.body_str().contains("<Id>n1</Id>"));
  assert!(
    get_notif
      .body_str()
      .contains("<Event>s3:ObjectCreated:*</Event>")
  );
  assert!(
    get_notif
      .body_str()
      .contains("<Event>s3:ObjectRemoved:Delete</Event>")
  );
  assert!(get_notif.body_str().contains("/ops/handle"));

  c1.call("PUT", "/shared/events/item.json", b"{}", 200).await;
  c1.call("DELETE", "/shared/events/item.json", b"", 204)
    .await;
  let outbox_ev = decode_outbox_entries(&kv, t1.tenant_id);
  assert!(
    outbox_ev
      .iter()
      .any(|(p, k)| p == "s3/shared/events/item.json" && k == "put")
  );
  assert!(
    outbox_ev
      .iter()
      .any(|(p, k)| p == "s3/shared/events/item.json" && k == "delete")
  );

  // 6. ListObjectsV2 with prefix, delimiter, CommonPrefixes, and continuation-token.
  for key in [
    "logs/2025/a.log",
    "logs/2025/b.log",
    "logs/2026/c.log",
    "logs/root.log",
  ] {
    c1.call("PUT", &format!("/shared/{key}"), b"x", 200).await;
  }
  let lv2_p1 = c1
    .call(
      "GET",
      "/shared?list-type=2&prefix=logs%2F&delimiter=%2F&max-keys=2",
      b"",
      200,
    )
    .await;
  assert!(lv2_p1.body_str().contains("<Prefix>logs/2025/</Prefix>"));
  assert!(lv2_p1.body_str().contains("<Prefix>logs/2026/</Prefix>"));
  assert!(
    lv2_p1
      .body_str()
      .contains("<IsTruncated>true</IsTruncated>")
  );
  let tok_s =
    lv2_p1.body_str().find("<NextContinuationToken>").unwrap() + "<NextContinuationToken>".len();
  let tok_e = lv2_p1.body_str()[tok_s..]
    .find("</NextContinuationToken>")
    .unwrap()
    + tok_s;
  let tok = &lv2_p1.body_str()[tok_s..tok_e];
  let lv2_p2 = c1
    .call(
      "GET",
      &format!(
        "/shared?list-type=2&prefix=logs%2F&delimiter=%2F&max-keys=2&continuation-token={}",
        uri_encode(tok, true)
      ),
      b"",
      200,
    )
    .await;
  assert!(lv2_p2.body_str().contains("<Key>logs/root.log</Key>"));
  assert!(
    lv2_p2
      .body_str()
      .contains("<IsTruncated>false</IsTruncated>")
  );

  // 7. Multipart Upload + Complete + Abort + DeleteObjects + DeleteBucket BucketNotEmpty.
  let init_mp = c1
    .call("POST", "/shared/events/mp.bin?uploads", b"", 200)
    .await;
  let uid_s = init_mp.body_str().find("<UploadId>").unwrap() + "<UploadId>".len();
  let uid_e = init_mp.body_str()[uid_s..].find("</UploadId>").unwrap() + uid_s;
  let upload_id = &init_mp.body_str()[uid_s..uid_e];

  let (p1_data, p2_data) = (vec![0x55u8; 20 * 1024], vec![0x66u8; 10 * 1024]);
  let up1 = c1
    .call(
      "PUT",
      &format!("/shared/events/mp.bin?partNumber=1&uploadId={upload_id}"),
      &p1_data,
      200,
    )
    .await;
  let et1 = up1.header("etag").unwrap().trim_matches('"').to_owned();
  let up2 = c1
    .call(
      "PUT",
      &format!("/shared/events/mp.bin?partNumber=2&uploadId={upload_id}"),
      &p2_data,
      200,
    )
    .await;
  let et2 = up2.header("etag").unwrap().trim_matches('"').to_owned();

  let list_parts = c1
    .call(
      "GET",
      &format!("/shared/events/mp.bin?uploadId={upload_id}"),
      b"",
      200,
    )
    .await;
  assert!(list_parts.body_str().contains("<PartNumber>1</PartNumber>"));
  assert!(list_parts.body_str().contains("<PartNumber>2</PartNumber>"));

  let comp_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{et2}</ETag></Part></CompleteMultipartUpload>"
  );
  c1.call(
    "POST",
    &format!("/shared/events/mp.bin?uploadId={upload_id}"),
    comp_xml.as_bytes(),
    200,
  )
  .await;
  let mp_outbox = decode_outbox_entries(&kv, t1.tenant_id);
  assert!(
    mp_outbox
      .iter()
      .any(|(p, k)| p == "s3/shared/events/mp.bin" && k == "complete_multipart")
  );

  // AbortMultipartUpload cleans up upload and parts.
  let abort_init = c1
    .call("POST", "/shared/aborted.bin?uploads", b"", 200)
    .await;
  let ab_s = abort_init.body_str().find("<UploadId>").unwrap() + "<UploadId>".len();
  let ab_e = abort_init.body_str()[ab_s..].find("</UploadId>").unwrap() + ab_s;
  let abort_id = &abort_init.body_str()[ab_s..ab_e];
  c1.call(
    "PUT",
    &format!("/shared/aborted.bin?partNumber=1&uploadId={abort_id}"),
    &p1_data,
    200,
  )
  .await;
  c1.call(
    "DELETE",
    &format!("/shared/aborted.bin?uploadId={abort_id}"),
    b"",
    204,
  )
  .await;
  c1.call(
    "GET",
    &format!("/shared/aborted.bin?uploadId={abort_id}"),
    b"",
    404,
  )
  .await;

  let del_nonempty = c1.call("DELETE", "/shared", b"", 409).await;
  assert!(
    del_nonempty
      .body_str()
      .contains("<Code>BucketNotEmpty</Code>")
  );

  c1.call(
    "POST",
    "/t1-only?delete",
    b"<Delete><Object><Key>doc.txt</Key></Object></Delete>",
    200,
  )
  .await;
  c1.call("DELETE", "/t1-only", b"", 204).await;

  // 8. Restart gateway over preserved KV + ObjStore and verify durability!
  stop1.trigger();
  let _ = srv1.await;
  sleep(Duration::from_millis(20)).await;

  let stop2 = Shutdown::new();
  let bound2 = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr2"),
    kv.clone(),
    obj.clone(),
    cfg,
    stop2.clone(),
  )
  .expect("bind gateway 2");
  let addr2 = bound2.local_addr().expect("local addr 2");
  let srv2 = spawn_local(async move {
    let _ = bound2.serve().await;
  });
  let host2 = addr2.to_string();

  let mp_get = send_signed(
    (addr2, &host2),
    "GET",
    "/shared/events/mp.bin",
    t1.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(mp_get.status, 200);
  assert_eq!(mp_get.body.len(), 30 * 1024);
  assert_eq!(&mp_get.body[..20 * 1024], p1_data.as_slice());
  assert_eq!(&mp_get.body[20 * 1024..], p2_data.as_slice());
  assert_eq!(
    send_signed(
      (addr2, &host2),
      "GET",
      "/shared/secret.txt",
      t2.creds(),
      &[],
      b""
    )
    .await
    .body,
    b"tenant2-secret"
  );

  // Disabling S3 engine on Tenant 2 blocks requests once the CDC stale window elapses.
  plane
    .mutate_tenant(TenantId::ROOT, t2.tenant_id, |m| {
      m.engine_mask &= !EngineMask::one(EngineId::S3).expect("s3").raw();
    })
    .await
    .unwrap();
  sleep(Duration::from_millis(60)).await;
  let t2_blocked = send_signed(
    (addr2, &host2),
    "GET",
    "/shared/secret.txt",
    t2.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(t2_blocked.status, 403);
  assert!(t2_blocked.body_str().contains("<Code>AccessDenied</Code>"));

  stop2.trigger();
  let _ = srv2.await;
}

#[hio::test]
async fn bucket_notification_binding_isolation_across_delete_recreate_cores_and_restart() {
  let mut completed = 0_usize;
  for _round in 0..3 {
    notify_scenario::run_binding_isolation_scenario().await;
    completed += 1;
  }
  assert_eq!(completed, 3);
  assert_ne!(
    notify_route_key("notify-a", 1),
    notify_route_key("notify-a", 2)
  );
}

#[hio::test]
async fn bucket_notification_rule_scale_keeps_transaction_and_index_scan_cost_constant() {
  let probe = ProbeStore::new(MemKvStore::new());
  let plane = TenantPlane::new(probe.inner.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let user = setup_user(&plane, "cost-acme", "costacme", b"cost-secret").await;
  let store = S3Store::new(probe.clone(), MemObjStore::new()).expect("store");
  let mut observed = Vec::new();
  for (bucket, rule_cnt) in [("cost-one", 1usize), ("cost-five", 5usize)] {
    assert!(
      store
        .create_bucket(&user.session, bucket, false)
        .await
        .is_ok()
    );
    let targets: Vec<String> = (0..rule_cnt)
      .map(|idx| format!("/ops/{bucket}-{idx}"))
      .collect();
    let rule_li: Vec<(&str, &str)> = targets.iter().map(|t| (t.as_str(), "events/")).collect();
    let xml = notify_xml(&rule_li);
    let before = probe.snapshot();
    assert!(
      store
        .put_notification(&user.session, bucket, xml.as_bytes())
        .await
        .is_ok()
    );
    let after = probe.snapshot();
    let reg = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    assert!(reg.0 <= 3, "register {bucket}: {reg:?}");
    assert_eq!(reg.1, 0, "register {bucket}: {reg:?}");
    assert_eq!(
      reg.2, 0,
      "initial registration must not scan rules: {reg:?}"
    );
    let before = probe.snapshot();
    assert!(store.delete_bucket(&user.session, bucket).await.is_ok());
    let after = probe.snapshot();
    let del = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    assert!(del.0 <= 5, "delete {bucket}: {del:?}");
    assert!(del.1 <= 1, "delete {bucket}: {del:?}");
    assert_eq!(
      del.2, 2,
      "delete {bucket}: index lookups must be O(1): {del:?}"
    );
    observed.push((reg, del));
  }
  assert_eq!(
    observed[0], observed[1],
    "rule scale changed KV cost: {observed:?}"
  );
}

#[hio::test]
async fn bucket_notification_lost_delete_reply_recreate_and_idempotent_sweep() {
  let bkt = "lost-a";
  for round in 0..3 {
    let probe = ProbeStore::new(MemKvStore::new());
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(probe.inner.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1 = setup_user(&plane, "lost-acme", "lostacme", b"lost-secret").await;
    let t2 = setup_user(&plane, "lost-globex", "lostglobex", b"lost-secret-2").await;
    register_generic_put_rule(&plane, &t1.session, "s3/*#put", "ops/lost-generic").await;

    let (addr, host, stop, srv) = start_gateway(probe.clone(), obj.clone()).await;
    put_bucket_ok(addr, &host, bkt, &t2).await;
    put_notify_ok(
      addr,
      &host,
      bkt,
      &t2,
      &notify_xml(&[("/ops/lost-t2", "events/")]),
    )
    .await;

    put_bucket_ok(addr, &host, bkt, &t1).await;
    put_notify_ok(
      addr,
      &host,
      bkt,
      &t1,
      &notify_xml(&[("/ops/lost-old", "events/")]),
    )
    .await;
    let old_id = bucket_id(&plane, t1.tenant_id, bkt).await;
    probe.set_fail_retire_commit(true);
    let deleted = delete_bucket(addr, &host, bkt, &t1).await;
    assert!(
      deleted.status >= 500,
      "round {round}: lost delete reply expected 5xx, got {}",
      deleted.status
    );
    assert!(!probe.retire_fault_armed());
    assert!(
      probe
        .inner
        .get(&cleanup_bucket_key(old_id), None, None)
        .await
        .expect("marker")
        .is_some(),
      "round {round}: lost commit reply must retain the cleanup marker"
    );
    // Retrying DELETE after a lost reply observes the retired bucket as 404.
    assert_eq!(delete_bucket(addr, &host, bkt, &t1).await.status, 404);

    // Recreate with a fresh resource id, configure new rules, and write before sweeping `old_id`.
    put_bucket_ok(addr, &host, bkt, &t1).await;
    let new_id = bucket_id(&plane, t1.tenant_id, bkt).await;
    assert_ne!(old_id, new_id);
    check_notify(
      NotifyEndpoint {
        addr,
        host: &host,
        bucket: bkt,
        user: &t1,
      },
      "lost-recreate-empty",
      &[],
      &[
        "CloudFunctionConfiguration",
        "/ops/lost-old",
        "/ops/lost-generic",
      ],
    )
    .await;
    assert!(
      !plane
        .load_rules(t1.tenant_id)
        .await
        .expect("rules")
        .iter()
        .any(|rule| rule.target_path == "ops/lost-old")
    );
    put_notify_ok(
      addr,
      &host,
      bkt,
      &t1,
      &notify_xml(&[("/ops/lost-new", "events/")]),
    )
    .await;
    put_object_ok(addr, &host, bkt, "events/before-sweep.txt", &t1, b"pre").await;
    let pre_src = format!("s3/{bkt}/events/before-sweep.txt");
    assert_outbox(
      &outbox_rows(&probe.inner, t1.tenant_id).await,
      &pre_src,
      &["ops/lost-new", "ops/lost-generic"],
      &["ops/lost-old"],
      "before-sweep",
    );

    // Deferred sweep of `old_id` runs after `new_id` owns the route and has written objects.
    let sweep_store = S3Store::new(probe.clone(), obj.clone()).expect("sweep store");
    assert_eq!(
      sweep_store
        .sweep_pending_cleanups(Some(old_id))
        .await
        .expect("sweep"),
      1
    );
    assert!(
      probe
        .inner
        .get(&cleanup_bucket_key(old_id), None, None)
        .await
        .expect("marker")
        .is_none()
    );
    assert_eq!(
      sweep_store
        .sweep_pending_cleanups(Some(old_id))
        .await
        .expect("sweep again"),
      0
    );

    stop.trigger();
    let _ = srv.await;
    let (addr2, host2, stop2, srv2) = start_gateway(probe.clone(), obj.clone()).await;
    assert_eq!(
      probe
        .inner
        .get(&notify_route_key(bkt, t1.tenant_id.get()), None, None)
        .await
        .expect("route"),
      Some(new_id.to_be_bytes().to_vec())
    );
    check_notify(
      NotifyEndpoint {
        addr: addr2,
        host: &host2,
        bucket: bkt,
        user: &t1,
      },
      "lost-after-sweep-restart",
      &["/ops/lost-new"],
      &["/ops/lost-old", "/ops/lost-generic"],
    )
    .await;
    check_notify(
      NotifyEndpoint {
        addr: addr2,
        host: &host2,
        bucket: bkt,
        user: &t2,
      },
      "lost-t2-control",
      &["/ops/lost-t2"],
      &["/ops/lost-old", "/ops/lost-new"],
    )
    .await;
    put_object_ok(addr2, &host2, bkt, "events/after-sweep.txt", &t1, b"post").await;
    let post_src = format!("s3/{bkt}/events/after-sweep.txt");
    assert_outbox(
      &outbox_rows(&probe.inner, t1.tenant_id).await,
      &post_src,
      &["ops/lost-new", "ops/lost-generic"],
      &["ops/lost-old"],
      "after-sweep-restart",
    );
    put_object_ok(addr2, &host2, bkt, "events/t2-after.txt", &t2, b"t2").await;
    let t2_src = format!("s3/{bkt}/events/t2-after.txt");
    assert_outbox(
      &outbox_rows(&probe.inner, t2.tenant_id).await,
      &t2_src,
      &["ops/lost-t2"],
      &["ops/lost-old", "ops/lost-new"],
      "t2-after-sweep",
    );
    stop2.trigger();
    let _ = srv2.await;
  }
}

#[hio::test]
async fn fd1_01_list_multipart_uploads_prefix_and_cursor_intersection() {
  fd1_mp_list::run().await;
  assert_eq!(uri_encode("z/a#1", false), "z/a%231");
}

#[hio::test]
async fn fd1_19_20_notification_roundtrip_and_literal_key_filter() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let user = setup_user(&plane, "fd1-notify", "fd1notify", b"fd1-notify-sec").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj.clone()).await;
  put_bucket_ok(addr, &host, "nbkt", &user).await;

  // FD1_19: multi-event rule keeps user Id, filter, and group across GET, re-PUT, and restart.
  let photos_xml = "<NotificationConfiguration><CloudFunctionConfiguration><Id>photos</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>events/</Value></FilterRule><FilterRule><Name>suffix</Name><Value>.bin</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><Event>s3:ObjectCreated:CompleteMultipartUpload</Event><CloudFunction>/ops/photos</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>";
  put_notify_ok(addr, &host, "nbkt", &user, photos_xml).await;
  let c_n = GwClient {
    addr,
    host: &host,
    creds: user.creds(),
  };
  let got = c_n.call("GET", "/nbkt?notification", b"", 200).await;
  let body = got.body_str();
  assert_eq!(body.matches("<CloudFunctionConfiguration>").count(), 1);
  assert!(
    body.contains("<Id>photos</Id>") && body.contains("<Name>suffix</Name><Value>.bin</Value>")
  );
  assert!(
    body.contains("<Event>s3:ObjectCreated:Put</Event>")
      && body.contains("<Event>s3:ObjectCreated:CompleteMultipartUpload</Event>")
  );
  put_notify_ok(addr, &host, "nbkt", &user, body).await;

  // Invalid target/filter rejections preserve existing `photos` declaration intact.
  for bad in [
    "<NotificationConfiguration><QueueConfiguration><Id>q</Id><Queue>/ops/q</Queue><Event>s3:ObjectCreated:Put</Event></QueueConfiguration></NotificationConfiguration>",
    "<NotificationConfiguration><CloudFunctionConfiguration><Id>u</Id><Filter><S3Key><FilterRule><Name>regex</Name><Value>.*</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/u</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>",
    "<NotificationConfiguration><CloudFunctionConfiguration><Id>d</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>a</Value></FilterRule><FilterRule><Name>prefix</Name><Value>b</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/d</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>",
  ] {
    c_n
      .call("PUT", "/nbkt?notification", bad.as_bytes(), 400)
      .await;
  }
  let has_id = |b: &str, id: &str| b.contains(&format!("<Id>{id}</Id>"));
  assert!(has_id(
    c_n
      .call("GET", "/nbkt?notification", b"", 200)
      .await
      .body_str(),
    "photos"
  ));

  // FD1_20: suffix-only `.jpg`, literal `a//b`, `/x` vs `x`, `#`, and conditional failure rollback.
  let filter_xml = concat!(
    "<NotificationConfiguration>",
    "<CloudFunctionConfiguration><Id>sfx</Id><Filter><S3Key><FilterRule><Name>suffix</Name><Value>.jpg</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/sfx</CloudFunction></CloudFunctionConfiguration>",
    "<CloudFunctionConfiguration><Id>dbl</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>a//b</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/dbl</CloudFunction></CloudFunctionConfiguration>",
    "<CloudFunctionConfiguration><Id>slash</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>/x</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/slash</CloudFunction></CloudFunctionConfiguration>",
    "<CloudFunctionConfiguration><Id>hash</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>a#b/</Value></FilterRule><FilterRule><Name>suffix</Name><Value>.jpg</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/hash</CloudFunction></CloudFunctionConfiguration>",
    "</NotificationConfiguration>"
  );
  put_notify_ok(addr, &host, "nbkt", &user, filter_xml).await;
  for k in [
    "x.jpg",
    "x.txt",
    "a//b.jpg",
    "a/b.jpg",
    "/x",
    "x",
    "a#b/c.jpg",
    "a#b/c.txt",
  ] {
    put_object_ok(addr, &host, "nbkt", &uri_encode(k, false), &user, b"v").await;
  }
  let hdrs = [("if-none-match", "*")];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/nbkt/x.jpg",
      user.creds(),
      &hdrs,
      b"v2"
    )
    .await
    .status,
    412
  );
  let rows = outbox_rows(&kv, user.tenant_id).await;
  assert_eq!(
    rows
      .iter()
      .filter(|r| r.source_path == "s3/nbkt/x.jpg")
      .count(),
    1
  );
  let cases: [(&str, &[&str], &[&str]); 8] = [
    (
      "s3/nbkt/x.jpg",
      &["ops/sfx"],
      &["ops/dbl", "ops/slash", "ops/hash"],
    ),
    ("s3/nbkt/x.txt", &[], &["ops/sfx"]),
    ("s3/nbkt/a//b.jpg", &["ops/sfx", "ops/dbl"], &[]),
    ("s3/nbkt/a/b.jpg", &["ops/sfx"], &["ops/dbl"]),
    ("s3/nbkt//x", &["ops/slash"], &["ops/sfx"]),
    ("s3/nbkt/x", &[], &["ops/slash"]),
    ("s3/nbkt/a#b/c.jpg", &["ops/sfx", "ops/hash"], &[]),
    ("s3/nbkt/a#b/c.txt", &[], &["ops/hash", "ops/sfx"]),
  ];
  for (src, present, absent) in cases {
    assert_outbox(&rows, src, present, absent, src);
  }

  // Restart gateway, verify empty configuration clears rules cleanly.
  stop.trigger();
  let _ = srv.await;
  let (addr2, host2, stop2, srv2) = start_gateway(kv.clone(), obj).await;
  let c_n2 = GwClient {
    addr: addr2,
    host: &host2,
    creds: user.creds(),
  };
  assert!(has_id(
    c_n2
      .call("GET", "/nbkt?notification", b"", 200)
      .await
      .body_str(),
    "hash"
  ));
  put_notify_ok(addr2, &host2, "nbkt", &user, "<NotificationConfiguration/>").await;
  assert!(
    !c_n2
      .call("GET", "/nbkt?notification", b"", 200)
      .await
      .body_str()
      .contains("CloudFunctionConfiguration")
  );
  stop2.trigger();
  let _ = srv2.await;
}
