#![cfg(all(feature = "role-sql", feature = "worker_workerd"))]

use std::rc::Rc;

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::ensure_bucket_resource;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_rel::RelTxn;
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, OwnedDatum, PrincipalId, SchemaId, TenantId,
};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBinding, EmailBindingSpec, FnPath, ObjHost, ObjPutOpt,
  OutboundEmailReq, SqlHost, SqlStmt, SqlTx, WorkerBundle, WorkerErr, WorkerHost, WorkerQuota,
};
use anydb_srv::worker_host::{
  S3_EVENT_PAYLOAD_MAGIC, S3_EVENT_PAYLOAD_VERSION, S3EventKind, S3EventPayload, ServerWorkerHost,
};
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
use hio::Runtime;

#[derive(Debug, PartialEq, Eq, icode::Encode, icode::Decode)]
struct LegacyS3EventV1 {
  kind: u8,
  size: Option<u64>,
}

#[derive(Debug, PartialEq, Eq, icode::Encode, icode::Decode)]
struct ExtendedS3EventV1 {
  kind: u8,
  size: Option<u64>,
  #[icode(default)]
  etag: Option<String>,
  #[icode(default)]
  content_type: Option<String>,
  #[icode(default)]
  extra_flag: bool,
}

fn runtime() -> hio::Runtime {
  Runtime::new().expect("runtime")
}

fn bundle_with(
  tid: TenantId,
  db_li: Vec<DbBindingSpec>,
  bucket_li: Vec<BucketBindingSpec>,
  email_li: Vec<EmailBindingSpec>,
) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "rl10_02", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: db_li,
    bucket_binding_li: bucket_li,
    email_binding_li: email_li,
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[test]
fn rl10_02_sql_lexing_identity_readonly_and_s3_icode() {
  runtime().block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let admin = Rc::new(TenantPlane::new(kv.clone()).expect("admin"));
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("create acme");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1");
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(kv.clone(), Rc::clone(&admin), &AnyDbConfig::default())
        .expect("eng"),
    );

    engine
      .ensure_org_id(OrgId::new(t1.get()), "acme", TimeoutCeiling::default())
      .await
      .expect("org");
    let _db = engine
      .ensure_database(OrgId::new(t1.get()), "appdb", RoleId::new(1))
      .await
      .expect("appdb");

    let host = ServerWorkerHost::new(Rc::clone(&engine), obj, &[], &[]).expect("host");
    let missing_tenant = TenantId::new(99_999).expect("missing tid");
    host
      .prepare_bundle(&bundle_with(
        missing_tenant,
        vec![DbBindingSpec {
          binding: Box::from("BAD_TENANT"),
          tenant_id: missing_tenant,
          db_name: Box::from("appdb"),
          read_only: false,
        }],
        Vec::new(),
        Vec::new(),
      ))
      .expect("prep missing tenant");
    assert!(matches!(
      host.sql_binding("BAD_TENANT"),
      Err(WorkerErr::Db(_))
    ));

    host
      .prepare_bundle(&bundle_with(
        t1,
        vec![
          DbBindingSpec {
            binding: Box::from("MISSING_DB"),
            tenant_id: t1,
            db_name: Box::from("no_such_db"),
            read_only: false,
          },
          DbBindingSpec {
            binding: Box::from("RW"),
            tenant_id: t1,
            db_name: Box::from("appdb"),
            read_only: false,
          },
          DbBindingSpec {
            binding: Box::from("RO"),
            tenant_id: t1,
            db_name: Box::from("appdb"),
            read_only: true,
          },
        ],
        vec![BucketBindingSpec {
          binding: Box::from("ASSETS"),
          tenant_id: t1,
          prefix: Box::from("mail-assets"),
          read_only: false,
          jurisdiction: Default::default(),
          location_hint: Default::default(),
          default_consistency: Default::default(),
        }],
        Vec::new(),
      ))
      .expect("prep t1");

    assert!(matches!(
      host.sql_binding("MISSING_DB"),
      Err(WorkerErr::Db(_))
    ));

    let rw = host.sql_binding("RW").expect("rw binding");
    let su = rw
      .query_all(&SqlStmt::new("SELECT current_setting('is_superuser')"))
      .await
      .expect("is_superuser query");
    assert_eq!(su.row_li[0][0], OwnedDatum::Text(Box::from("off")));

    let lex_res = rw
      .query_all(&SqlStmt::new(
        "SELECT '$1' AS lit, E'it\\'s $1' AS esc, '-- $1' AS c_str, $tag$ $1 $tag$ AS dq, 'NaN'::text AS nan_t, 'inf'::text AS inf_t, $1::text AS val /* $1 /* nested */ */ -- trailing $1",
      ).with_param_li(vec![OwnedDatum::Text(Box::from("00123"))]))
      .await
      .expect("lexed sql");
    assert_eq!(lex_res.row_li[0][0], OwnedDatum::Text(Box::from("$1")));
    assert_eq!(lex_res.row_li[0][1], OwnedDatum::Text(Box::from("it's $1")));
    assert_eq!(lex_res.row_li[0][2], OwnedDatum::Text(Box::from("-- $1")));
    assert_eq!(lex_res.row_li[0][3], OwnedDatum::Text(Box::from(" $1 ")));
    assert_eq!(lex_res.row_li[0][4], OwnedDatum::Text(Box::from("NaN")));
    assert_eq!(lex_res.row_li[0][5], OwnedDatum::Text(Box::from("inf")));
    assert_eq!(lex_res.row_li[0][6], OwnedDatum::Text(Box::from("00123")));

    let blob_cmp = rw
      .query_all(
        &SqlStmt::new("SELECT $1::bytea = '\\xff00fe'::bytea AS eq_blob")
          .with_param_li(vec![OwnedDatum::Bytea(Box::from([0xff_u8, 0x00, 0xfe]))]),
      )
      .await
      .expect("blob literal param");
    assert_eq!(blob_cmp.row_li[0][0], OwnedDatum::Bool(true));

    let unbound = rw
      .query_all(
        &SqlStmt::new("SELECT $1::int8, $2::int8").with_param_li(vec![OwnedDatum::Int8(7)]),
      )
      .await
      .expect_err("unbound $2 must error");
    assert!(matches!(unbound, WorkerErr::Db(_)));

    rw.exec(&SqlStmt::new("CREATE TABLE items (id int8, note text)"))
      .await
      .expect("create table");

    let ro = host.sql_binding("RO").expect("ro binding");
    assert_eq!(
      ro.query_all(&SqlStmt::new("SELECT 1"))
        .await
        .expect("ro select").row_li[0][0],
      OwnedDatum::Int8(1)
    );
    assert!(matches!(
      ro.exec(&SqlStmt::new("INSERT INTO items VALUES (1, 'x')"))
        .await,
      Err(WorkerErr::Db(_))
    ));
    assert!(matches!(
      ro.exec(&SqlStmt::new(
        "SET default_transaction_read_only = off; INSERT INTO items VALUES (2, 'y')"
      ))
      .await,
      Err(WorkerErr::Db(_))
    ));
    let mut ro_tx = ro.begin_tx().await.expect("ro begin_tx");
    assert!(matches!(
      ro_tx
        .exec(&SqlStmt::new("INSERT INTO items VALUES (3, 'z')"))
        .await,
      Err(WorkerErr::Db(_))
    ));
    let _ = ro_tx.rollback().await;

    // Rejected object keys must not publish events. Valid key text belongs to the envelope.
    let s1 = AuthSession {
      tenant_id: t1,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    admin
      .register_rule(&RuleArgs {
        caller: &s1,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/ASSETS/*#put",
        target_fn_path: "rl10_02",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("register s3 rule");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync");

    let assets = host.obj_binding("ASSETS").expect("assets");
    for invalid in ["a\\b", "a\0b", "a\nb"] {
      assert!(matches!(
        assets.put(invalid, b"rejected", ObjPutOpt::default()).await,
        Err(WorkerErr::EgressDenied(_))
      ));
    }
    let key = "a\"b c\u{1f680}";
    assets
      .put(key, b"hello", ObjPutOpt::default())
      .await
      .expect("put valid key");
    let outbox = KvTriggerOutbox::new(kv.clone());
    outbox.notify_tenant_committed(t1);
    let item_li = outbox.poll_ready(u64::MAX, 8).await.expect("poll outbox");
    assert_eq!(item_li.len(), 1);
    assert_eq!(
      item_li[0].event.source_path.as_ref(),
      format!("s3/ASSETS/{key}")
    );
    assert_eq!(item_li[0].event.event_kind.as_ref(), "put");
    let decoded = S3EventPayload::decode(&item_li[0].event.payload)
      .expect("valid compact icode event payload");
    assert_eq!(decoded, S3EventPayload::put(5));
    assert_eq!(decoded.event_kind(), Ok(S3EventKind::Put));
    assert!(
      item_li[0].event.payload.len() < 20,
      "compact icode payload should stay under 20 bytes, got {}",
      item_li[0].event.payload.len()
    );
  }));
}

#[test]
fn rl10_02_s3_event_payload_icode_compat_rejection_and_size_budget() {
  let put_payload = S3EventPayload::put(1024);
  let put_raw = put_payload.encode().expect("encode put");
  assert_eq!(&put_raw[..3], &S3_EVENT_PAYLOAD_MAGIC);
  assert_eq!(put_raw[3], S3_EVENT_PAYLOAD_VERSION);
  assert_eq!(
    S3EventPayload::decode(&put_raw).expect("decode put"),
    put_payload
  );

  let del_payload = S3EventPayload::delete();
  let del_raw = del_payload.encode().expect("encode delete");
  assert_eq!(&del_raw[..3], &S3_EVENT_PAYLOAD_MAGIC);
  assert_eq!(del_raw[3], S3_EVENT_PAYLOAD_VERSION);
  assert_eq!(
    S3EventPayload::decode(&del_raw).expect("decode delete"),
    del_payload
  );
  assert_eq!(del_payload.event_kind(), Ok(S3EventKind::Delete));

  // Payload size comparison against legacy JSON `{"bucket":"ASSETS","key":"path/to/object.bin","size":1024}`.
  let json_sample_len = r#"{"bucket":"ASSETS","key":"path/to/object.bin","size":1024}"#.len();
  assert!(
    put_raw.len() <= 20 && put_raw.len() * 2 < json_sample_len,
    "put_raw len {} vs json {}",
    put_raw.len(),
    json_sample_len
  );
  assert!(del_raw.len() <= 12, "del_raw len {}", del_raw.len());

  // Forward compat: 2-field legacy V1 decodes into S3EventPayload with #[icode(default)] None fields.
  let legacy_body = icode::encode(&LegacyS3EventV1 {
    kind: S3EventKind::Put.code(),
    size: Some(99),
  });
  let mut legacy_framed = Vec::with_capacity(4 + legacy_body.len());
  legacy_framed.extend_from_slice(&S3_EVENT_PAYLOAD_MAGIC);
  legacy_framed.push(S3_EVENT_PAYLOAD_VERSION);
  legacy_framed.extend_from_slice(&legacy_body);
  assert_eq!(
    S3EventPayload::decode(&legacy_framed).expect("forward compat"),
    S3EventPayload::put(99)
  );

  // Backward compat: S3EventPayload bytes decode into 2-field LegacyS3EventV1, and extended V1 decodes into S3EventPayload.
  let legacy_decoded: LegacyS3EventV1 =
    icode::decode(&put_raw[4..]).expect("decode into legacy mirror");
  assert_eq!(
    legacy_decoded,
    LegacyS3EventV1 {
      kind: S3EventKind::Put.code(),
      size: Some(1024),
    }
  );
  let extended_body = icode::encode(&ExtendedS3EventV1 {
    kind: S3EventKind::Put.code(),
    size: Some(2048),
    etag: Some(String::from("\"abc\"")),
    content_type: Some(String::from("application/octet-stream")),
    extra_flag: true,
  });
  let mut extended_framed = Vec::with_capacity(4 + extended_body.len());
  extended_framed.extend_from_slice(&S3_EVENT_PAYLOAD_MAGIC);
  extended_framed.push(S3_EVENT_PAYLOAD_VERSION);
  extended_framed.extend_from_slice(&extended_body);
  assert_eq!(
    S3EventPayload::decode(&extended_framed).expect("backward compat"),
    S3EventPayload {
      kind: S3EventKind::Put.code(),
      size: Some(2048),
      etag: Some(String::from("\"abc\"")),
      content_type: Some(String::from("application/octet-stream")),
    }
  );

  // Reject wrong magic, unsupported version, truncated header, unknown kind, and truncated body.
  let mut bad_magic = put_raw.clone();
  bad_magic[0] = b'X';
  assert!(matches!(
    S3EventPayload::decode(&bad_magic),
    Err(WorkerErr::Obj(_))
  ));

  let mut bad_version = put_raw.clone();
  bad_version[3] = S3_EVENT_PAYLOAD_VERSION + 1;
  assert!(matches!(
    S3EventPayload::decode(&bad_version),
    Err(WorkerErr::Obj(_))
  ));

  assert!(matches!(
    S3EventPayload::decode(&S3_EVENT_PAYLOAD_MAGIC),
    Err(WorkerErr::Obj(_))
  ));
  assert!(matches!(
    S3EventPayload::decode(&put_raw[..put_raw.len() - 2]),
    Err(WorkerErr::Obj(_))
  ));

  let invalid_kind = S3EventPayload {
    kind: 99,
    size: None,
    etag: None,
    content_type: None,
  };
  assert!(matches!(invalid_kind.encode(), Err(WorkerErr::Obj(_))));
  let invalid_body = icode::encode(&invalid_kind);
  let mut invalid_framed = Vec::with_capacity(4 + invalid_body.len());
  invalid_framed.extend_from_slice(&S3_EVENT_PAYLOAD_MAGIC);
  invalid_framed.push(S3_EVENT_PAYLOAD_VERSION);
  invalid_framed.extend_from_slice(&invalid_body);
  assert!(matches!(
    S3EventPayload::decode(&invalid_framed),
    Err(WorkerErr::Obj(_))
  ));
}

#[cfg(feature = "mail_send")]
#[test]
fn rl10_02_email_binding_resolves_real_bucket_resource_id_and_rejects_missing() {
  runtime().block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let admin = Rc::new(TenantPlane::new(kv.clone()).expect("admin"));
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "mailco", None)
      .await
      .expect("create mailco");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");

    let mail = anydb_mail_core::MailPlane::new(kv.clone(), MemObjStore::new()).expect("mail");
    let (dom, _) = mail
      .create_domain(tid, "mailco.test", 1, 1, 10)
      .await
      .expect("create domain");
    mail
      .verify_domain(tid, dom.domain_id, 11)
      .await
      .expect("verify domain");
    mail
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bot",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("create bot");

    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(kv.clone(), Rc::clone(&admin), &AnyDbConfig::default())
        .expect("eng"),
    );
    let host =
      ServerWorkerHost::new(Rc::clone(&engine), MemObjStore::new(), &[], &[]).expect("host");
    host
      .prepare_bundle(&bundle_with(
        tid,
        Vec::new(),
        vec![BucketBindingSpec {
          binding: Box::from("MAIL_BUCKET"),
          tenant_id: tid,
          prefix: Box::from("mail-store"),
          read_only: false,
          jurisdiction: Default::default(),
          location_hint: Default::default(),
          default_consistency: Default::default(),
        }],
        vec![EmailBindingSpec {
          binding: Box::from("MAIL"),
          allow_domain_li: vec![Box::from("mailco.test")],
          max_send_per_call: 5,
        }],
      ))
      .expect("prep");

    // Missing bucket resource in tenant directory must fail with EmailDenied (never use hardcoded 1).
    let no_bucket_err = host
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@mailco.test".into(),
          to: "user@other.test".into(),
          subject: "no bucket".into(),
          body: b"body".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(1),
      )
      .await
      .expect_err("missing tenant bucket resource must return EmailDenied");
    assert!(matches!(no_bucket_err, WorkerErr::EmailDenied(_)));

    // Provision two S3 buckets via tenant rel API so the targeted bucket gets resource_id != 1.
    let rel = engine.tenant_plane().rel();
    let bucket_id = {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::RESOURCE,
        )
        .await
        .expect("begin rel");
      let _first = ensure_bucket_resource(rel, &mut txn, tid, "s3", "other-bucket", 100)
        .await
        .expect("other bucket");
      let target = ensure_bucket_resource(rel, &mut txn, tid, "s3", "mail-store", 101)
        .await
        .expect("mail bucket");
      txn.commit().await.expect("commit buckets");
      target.resource_id
    };
    assert_ne!(bucket_id, 1);

    let sent = host
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@mailco.test".into(),
          to: "user@other.test".into(),
          subject: "real bucket".into(),
          body: b"body".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(2),
      )
      .await
      .expect("send succeeds once bucket resource exists");
    let outbox_li = mail.list_outbox(tid).await.expect("list outbox");
    assert_eq!(outbox_li.len(), 1);
    assert_eq!(outbox_li[0].outbox_id, sent.outbox_id);
    assert_eq!(
      outbox_li[0]
        .raw_blob_ref()
        .expect("blob ref")
        .bucket_resource_id,
      bucket_id
    );
  }));
}
