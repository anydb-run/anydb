#![cfg(all(feature = "role-sql", feature = "worker_workerd"))]

use std::rc::Rc;

use anydb_base::{OidMap, SqlType};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineMask, OwnedDatum, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBinding, EmailBindingSpec, EmailBlobRef, FnPath,
  OutboundEmailReq, WorkerBundle, WorkerErr, WorkerHost, WorkerQuota,
};
use anydb_srv::worker_host::{ServerWorkerHost, decode_rows};
use anydb_tenant::TenantPlane;

fn runtime() -> hio::Runtime {
  hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime")
}

fn make_bundle(tid: TenantId, idx: u64, with_email: bool) -> WorkerBundle {
  let db_name = format!("db_{idx}");
  let bkt_name = format!("bkt_{idx}");
  let email_li = if with_email {
    vec![EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("example.test")],
      max_send_per_call: 4,
    }]
  } else {
    Vec::new()
  };
  WorkerBundle {
    path: FnPath::parse_single(tid, "r3l10_04", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from(format!("DB_{idx}")),
      tenant_id: tid,
      db_name: Box::from(db_name),
      read_only: false,
    }],
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from(format!("BKT_{idx}")),
      tenant_id: tid,
      prefix: Box::from(bkt_name),
      read_only: false,
    }],
    email_binding_li: email_li,
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[test]
fn r3l10_04_bounded_active_bundle_and_fail_closed_email() {
  runtime().block_on(async {
    let kv = MemKvStore::new();
    let admin = TenantPlane::new(kv.clone()).expect("admin");
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let obj = MemObjStore::new();
    let engine = Rc::new(EngineCtx::from_backend(kv, &AnyDbConfig::default()).expect("pg engine"));
    let host = ServerWorkerHost::new(engine, obj, &[], &[]).expect("host");

    // 1. Fail-closed before prepare_bundle: send_email, read_email_raw, create_account all deny.
    let pre_send_err = host
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "a@example.test".into(),
          to: "b@example.test".into(),
          subject: "before prep".into(),
          body: b"hello".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(1),
      )
      .await
      .expect_err("send_email without prepare_bundle must be denied");
    assert!(matches!(
      pre_send_err,
      WorkerErr::EmailDenied(ref msg) if !cfg!(feature = "mail_send") || !msg.contains("disabled")
    ));

    let t1 = TenantId::new(1001).expect("t1");
    let pre_read_err = host
      .read_email_raw(
        &EmailBlobRef {
          tenant_id: t1,
          bucket_resource_id: 1,
          obj_key: Box::from("k"),
          total_len: 10,
        },
        0,
        10,
      )
      .await
      .expect_err("read_email_raw without prepare_bundle must be denied");
    assert!(matches!(pre_read_err, WorkerErr::EmailDenied(_)));

    let pre_acct_err = host
      .create_account(t1, "u@example.test")
      .await
      .expect_err("create_account without prepare_bundle must be denied");
    assert!(matches!(pre_acct_err, WorkerErr::EmailDenied(_)));

    // 2. Preparing a bundle without email_binding_li must still deny read_email_raw and create_account.
    host
      .prepare_bundle(&make_bundle(t1, 1, false))
      .expect("prepare bundle without email");
    let no_email_read = host
      .read_email_raw(
        &EmailBlobRef {
          tenant_id: t1,
          bucket_resource_id: 1,
          obj_key: Box::from("k"),
          total_len: 10,
        },
        0,
        10,
      )
      .await
      .expect_err("bundle without email_binding_li must deny read_email_raw");
    assert!(matches!(
      no_email_read,
      WorkerErr::EmailDenied(ref msg) if !cfg!(feature = "mail_send") || !msg.contains("disabled")
    ));
    let no_email_acct = host
      .create_account(t1, "u@example.test")
      .await
      .expect_err("bundle without email_binding_li must deny create_account");
    assert!(matches!(
      no_email_acct,
      WorkerErr::EmailDenied(ref msg) if !cfg!(feature = "mail_send") || !msg.contains("disabled")
    ));

    // 3. Tenant mismatch and undeclared binding name deny even when email_binding_li is present.
    host
      .prepare_bundle(&make_bundle(t1, 1, true))
      .expect("prepare bundle with email");
    let wrong_binding = host
      .send_email(
        "OTHER",
        OutboundEmailReq {
          from: "a@example.test".into(),
          to: "b@example.test".into(),
          subject: "wrong binding".into(),
          body: b"hello".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(2),
      )
      .await
      .expect_err("undeclared email binding must be denied");
    assert!(matches!(
      wrong_binding,
      WorkerErr::EmailDenied(ref msg) if !cfg!(feature = "mail_send") || !msg.contains("disabled")
    ));
    let t2 = TenantId::new(1002).expect("t2");
    let wrong_tenant_acct = host
      .create_account(t2, "u@example.test")
      .await
      .expect_err("cross-tenant create_account must be denied");
    assert!(matches!(
      wrong_tenant_acct,
      WorkerErr::EmailDenied(ref msg) if !cfg!(feature = "mail_send") || !msg.contains("disabled")
    ));

    // 4. Switching across 10,000 distinct tenants keeps active_binding_cnt strictly bounded to 1 bundle.
    for idx in 1..=10_000_u64 {
      let tid = TenantId::new(10_000 + idx).expect("tid");
      host
        .prepare_bundle(&make_bundle(tid, idx, true))
        .expect("prepare tenant bundle");
    }
    assert_eq!(host.active_binding_cnt(), 4);
    assert!(matches!(host.obj_binding("BKT_1"), Err(WorkerErr::Obj(_))));
    assert!(matches!(host.sql_binding("DB_1"), Err(WorkerErr::Db(_))));
    let _latest_obj = host
      .obj_binding("BKT_10000")
      .expect("latest tenant obj binding remains active");
  });
}

#[test]
fn r3l10_04_sql_decode_rows_rejects_oid_mismatch_and_invalid_utf8() {
  let int_oid = OidMap::oid(SqlType::Int8);
  let text_oid = OidMap::oid(SqlType::Text);

  let short_oids = decode_rows(
    &[int_oid],
    &[vec![Some(b"42".to_vec()), Some(b"extra".to_vec())]],
  )
  .expect_err("fewer OIDs than row cells must fail explicitly");
  assert!(matches!(short_oids, WorkerErr::Db(ref msg) if msg.contains("mismatch")));

  let long_oids = decode_rows(&[int_oid, text_oid], &[vec![Some(b"42".to_vec())]])
    .expect_err("more OIDs than row cells must fail explicitly");
  assert!(matches!(long_oids, WorkerErr::Db(ref msg) if msg.contains("mismatch")));

  let bad_utf8 = decode_rows(&[text_oid], &[vec![Some(vec![0xff, 0xfe])]])
    .expect_err("non-BYTEA invalid UTF-8 must fail explicitly");
  assert!(matches!(bad_utf8, WorkerErr::Db(ref msg) if msg.contains("UTF-8")));

  let valid = decode_rows(
    &[int_oid, OidMap::oid(SqlType::Bytea)],
    &[vec![Some(b"7".to_vec()), Some(b"\\xdeadbeef".to_vec())]],
  )
  .expect("matching OIDs and valid encodings succeed");
  assert_eq!(
    valid,
    vec![vec![
      OwnedDatum::Int8(7),
      OwnedDatum::Bytea(Box::from([0xde_u8, 0xad, 0xbe, 0xef])),
    ]]
  );
}
