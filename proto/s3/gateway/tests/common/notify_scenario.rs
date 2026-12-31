//! Multi-gateway scenario runner for bucket notification binding isolation.

use core::time::Duration;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use hio::time::sleep;

use crate::notify_support::{
  NotifyEndpoint, assert_notify_xml, assert_outbox, bucket_id, check_notify, delete_bucket_ok,
  delete_object_ok, deliver_outbox, get_notify, notify_xml, outbox_has, outbox_rows, put_bucket_ok,
  put_notify_ok, put_object_ok, register_generic_put_rule, setup_user, start_gateway,
};

const CDC_STALE_WAIT: Duration = Duration::from_millis(60);

/// Runs the full delete/recreate, multi-core, generic-rule, and restart scenario.
pub async fn run_binding_isolation_scenario() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let t1 = setup_user(&plane, "scope-acme", "scopeacme", b"scope-secret-1").await;
  let t2 = setup_user(&plane, "scope-globex", "scopeglobex", b"scope-secret-2").await;
  let (addr1, host1, stop1, srv1) = start_gateway(kv.clone(), obj.clone()).await;
  let (addr2, host2, stop2, srv2) = start_gateway(kv.clone(), obj.clone()).await;
  let bkt = "notify-a";
  put_bucket_ok(addr1, &host1, bkt, &t1).await;
  put_notify_ok(
    addr1,
    &host1,
    bkt,
    &t1,
    &notify_xml(&[("/ops/old-a", "events/")]),
  )
  .await;
  check_notify(
    NotifyEndpoint {
      addr: addr1,
      host: &host1,
      bucket: bkt,
      user: &t1,
    },
    "a-gw1",
    &["/ops/old-a"],
    &[],
  )
  .await;
  register_generic_put_rule(&plane, &t1.session, "s3/*#put", "ops/t1-global").await;
  register_generic_put_rule(
    &plane,
    &t1.session,
    "s3/notify-a/events/*#put",
    "ops/t1-prefix",
  )
  .await;
  // Let existing gateways cross the 50ms CDC staleness window before reading/staging rules.
  sleep(CDC_STALE_WAIT).await;
  check_notify(
    NotifyEndpoint {
      addr: addr1,
      host: &host1,
      bucket: bkt,
      user: &t1,
    },
    "a-generic",
    &["/ops/old-a"],
    &["/ops/t1-global", "/ops/t1-prefix"],
  )
  .await;
  for key in ["events/pre-deliver.json", "events/pre-keep.json"] {
    put_object_ok(addr1, &host1, bkt, key, &t1, b"pre").await;
  }
  let pre_keep = format!("s3/{bkt}/events/pre-keep.json");
  let pre_deliver = format!("s3/{bkt}/events/pre-deliver.json");
  let rows = outbox_rows(&kv, t1.tenant_id).await;
  let all_targets = ["ops/old-a", "ops/t1-global", "ops/t1-prefix"];
  assert_outbox(&rows, &pre_deliver, &all_targets, &[], "pre-deliver");
  assert_outbox(&rows, &pre_keep, &all_targets, &[], "pre-keep");
  assert_eq!(
    deliver_outbox(&kv, t1.tenant_id, "ops/old-a", Some(&pre_deliver)).await,
    vec![(pre_deliver.clone(), "put".to_owned())]
  );
  put_bucket_ok(addr1, &host1, bkt, &t2).await;
  put_notify_ok(
    addr1,
    &host1,
    bkt,
    &t2,
    &notify_xml(&[("/ops/t2-a", "events/")]),
  )
  .await;
  check_notify(
    NotifyEndpoint {
      addr: addr1,
      host: &host1,
      bucket: bkt,
      user: &t2,
    },
    "t2-gw1",
    &["/ops/t2-a"],
    &["/ops/old-a"],
  )
  .await;
  put_object_ok(addr1, &host1, bkt, "events/t2.txt", &t2, b"t2").await;
  let t2_src = format!("s3/{bkt}/events/t2.txt");
  assert!(outbox_has(
    &outbox_rows(&kv, t2.tenant_id).await,
    &t2_src,
    "ops/t2-a"
  ));
  check_notify(
    NotifyEndpoint {
      addr: addr2,
      host: &host2,
      bucket: bkt,
      user: &t1,
    },
    "a-gw2",
    &["/ops/old-a"],
    &["/ops/t1-global", "/ops/t1-prefix"],
  )
  .await;
  put_object_ok(addr2, &host2, bkt, "events/gw2-pre.txt", &t1, b"gw2").await;
  let gw2_pre = format!("s3/{bkt}/events/gw2-pre.txt");
  assert_outbox(
    &outbox_rows(&kv, t1.tenant_id).await,
    &gw2_pre,
    &all_targets,
    &[],
    "gw2-pre",
  );
  for key in [
    "events/pre-deliver.json",
    "events/pre-keep.json",
    "events/gw2-pre.txt",
  ] {
    delete_object_ok(addr1, &host1, bkt, key, &t1).await;
  }
  let old_id = bucket_id(&plane, t1.tenant_id, bkt).await;
  delete_bucket_ok(addr1, &host1, bkt, &t1).await;
  assert!(outbox_has(
    &outbox_rows(&kv, t1.tenant_id).await,
    &pre_keep,
    "ops/old-a"
  ));
  put_bucket_ok(addr1, &host1, bkt, &t1).await;
  assert_ne!(old_id, bucket_id(&plane, t1.tenant_id, bkt).await);
  // Let peer gateway core (gw2) sync the bucket-deletion rule removal via CDC.
  sleep(CDC_STALE_WAIT).await;
  let gateways = [
    (addr1, host1.as_str(), "gw1"),
    (addr2, host2.as_str(), "gw2"),
  ];
  for (addr, host, label) in gateways {
    check_notify(
      NotifyEndpoint {
        addr,
        host,
        bucket: bkt,
        user: &t1,
      },
      label,
      &[],
      &[
        "CloudFunctionConfiguration",
        "/ops/old-a",
        "/ops/t1-global",
        "/ops/t1-prefix",
      ],
    )
    .await;
    let key = format!("events/b1-{label}.txt");
    put_object_ok(addr, host, bkt, &key, &t1, b"b1").await;
    let source = format!("s3/{bkt}/{key}");
    let rows = outbox_rows(&kv, t1.tenant_id).await;
    assert_outbox(
      &rows,
      &source,
      &["ops/t1-global", "ops/t1-prefix"],
      &["ops/old-a"],
      label,
    );
    assert!(outbox_has(&rows, &pre_keep, "ops/old-a"));
    check_notify(
      NotifyEndpoint {
        addr,
        host,
        bucket: bkt,
        user: &t2,
      },
      label,
      &["/ops/t2-a"],
      &["/ops/old-a"],
    )
    .await;
    let t2_key = format!("events/t2-{label}.txt");
    put_object_ok(addr, host, bkt, &t2_key, &t2, b"t2").await;
    let t2_src = format!("s3/{bkt}/{t2_key}");
    assert!(outbox_has(
      &outbox_rows(&kv, t2.tenant_id).await,
      &t2_src,
      "ops/t2-a"
    ));
  }
  put_notify_ok(
    addr2,
    &host2,
    bkt,
    &t1,
    &notify_xml(&[("/ops/new-b", "events/")]),
  )
  .await;
  // Let peer gateway core (gw1) sync the newly registered rule via CDC.
  sleep(CDC_STALE_WAIT).await;
  for (addr, host, label) in gateways {
    let got = get_notify(addr, host, bkt, &t1).await;
    assert_notify_xml(
      &got,
      label,
      &["/ops/new-b"],
      &["/ops/old-a", "/ops/t1-global", "/ops/t1-prefix"],
    );
    assert_eq!(
      got.body_str().matches("<CloudFunction>").count(),
      1,
      "{label}: generic rule leaked"
    );
    let key = format!("events/b2-{label}.txt");
    put_object_ok(addr, host, bkt, &key, &t1, b"b2").await;
    let source = format!("s3/{bkt}/{key}");
    assert_outbox(
      &outbox_rows(&kv, t1.tenant_id).await,
      &source,
      &["ops/new-b", "ops/t1-global", "ops/t1-prefix"],
      &["ops/old-a"],
      label,
    );
  }
  stop1.trigger();
  let _ = srv1.await;
  stop2.trigger();
  let _ = srv2.await;
  sleep(Duration::from_millis(20)).await;
  let (addr3, host3, stop3, srv3) = start_gateway(kv.clone(), obj.clone()).await;
  let got = get_notify(addr3, &host3, bkt, &t1).await;
  assert_notify_xml(
    &got,
    "gw3",
    &["/ops/new-b"],
    &["/ops/old-a", "/ops/t1-global", "/ops/t1-prefix"],
  );
  assert_eq!(got.body_str().matches("<CloudFunction>").count(), 1);
  check_notify(
    NotifyEndpoint {
      addr: addr3,
      host: &host3,
      bucket: bkt,
      user: &t2,
    },
    "gw3-t2",
    &["/ops/t2-a"],
    &["/ops/old-a"],
  )
  .await;
  put_object_ok(addr3, &host3, bkt, "events/b3-gw3.txt", &t1, b"b3").await;
  let b3_src = format!("s3/{bkt}/events/b3-gw3.txt");
  let rows = outbox_rows(&kv, t1.tenant_id).await;
  assert_outbox(
    &rows,
    &b3_src,
    &["ops/new-b", "ops/t1-global", "ops/t1-prefix"],
    &["ops/old-a"],
    "gw3",
  );
  assert!(outbox_has(&rows, &pre_keep, "ops/old-a"));
  assert_eq!(
    deliver_outbox(&kv, t1.tenant_id, "ops/old-a", Some(&pre_keep)).await,
    vec![(pre_keep.clone(), "put".to_owned())]
  );
  assert!(outbox_has(&rows, &gw2_pre, "ops/old-a"));
  assert_eq!(
    deliver_outbox(&kv, t1.tenant_id, "ops/old-a", Some(&gw2_pre)).await,
    vec![(gw2_pre.clone(), "put".to_owned())]
  );
  assert!(
    !outbox_rows(&kv, t1.tenant_id)
      .await
      .iter()
      .any(|row| row.target_path == "ops/old-a")
  );
  assert_eq!(
    deliver_outbox(&kv, t1.tenant_id, "ops/new-b", Some(&b3_src)).await,
    vec![(b3_src.clone(), "put".to_owned())]
  );
  stop3.trigger();
  let _ = srv3.await;
}
