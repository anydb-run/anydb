#![cfg(feature = "worker_workerd")]

use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  BucketBindingSpec, FnPath, ObjHost, ObjPutOpt, WorkerBundle, WorkerErr, WorkerHost, WorkerQuota,
};
use anydb_srv::worker_host::{GenericWorkerHost, HostOpGate};

fn runtime() -> hio::Runtime {
  hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime")
}

fn bundle_with_buckets(
  tid: TenantId,
  version: &str,
  bucket_binding_li: Vec<BucketBindingSpec>,
) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "r2l10_fn", Some(version)).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li,
    email_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[test]
fn r2l10_03_generic_worker_host_revokes_dropped_bindings_and_bounds_tenants() {
  runtime().block_on(async {
    let obj = MemObjStore::new();
    let gate = Rc::new(HostOpGate::default());
    let host = GenericWorkerHost::new(obj, gate).expect("generic host");
    let t1 = TenantId::new(101).expect("t1");

    host
      .prepare_bundle(&bundle_with_buckets(
        t1,
        "v1",
        vec![
          BucketBindingSpec {
            binding: Box::from("SECRETS"),
            tenant_id: t1,
            prefix: Box::from("secrets"),
            read_only: false,
          },
          BucketBindingSpec {
            binding: Box::from("PUBLIC"),
            tenant_id: t1,
            prefix: Box::from("public"),
            read_only: true,
          },
        ],
      ))
      .expect("prepare v1");

    host
      .obj_binding("SECRETS")
      .expect("SECRETS available in v1")
      .put("token.txt", b"s3cr3t", ObjPutOpt::default())
      .await
      .expect("put secret");
    let public_put = host
      .obj_binding("PUBLIC")
      .expect("PUBLIC binding must be available in v1")
      .put("ro.txt", b"x", ObjPutOpt::default())
      .await;
    assert!(
      matches!(&public_put, Err(WorkerErr::EgressDenied(_))),
      "read-only PUBLIC binding must deny write: {public_put:?}"
    );
    assert_eq!(host.active_binding_cnt(), 2);

    host
      .prepare_bundle(&bundle_with_buckets(
        t1,
        "v2",
        vec![BucketBindingSpec {
          binding: Box::from("PUBLIC"),
          tenant_id: t1,
          prefix: Box::from("public"),
          read_only: true,
        }],
      ))
      .expect("prepare v2");

    assert!(matches!(
      host.obj_binding("SECRETS"),
      Err(WorkerErr::Obj(msg)) if msg.contains("SECRETS")
    ));
    assert!(
      matches!(
        host
          .obj_binding("PUBLIC")
          .expect("PUBLIC binding in v2")
          .put("ro.txt", b"x", ObjPutOpt::default())
          .await,
        Err(WorkerErr::EgressDenied(_))
      ),
      "PUBLIC binding in v2 must remain read-only"
    );
    assert_eq!(host.active_binding_cnt(), 1);

    for raw_tid in 2_u64..=10_001_u64 {
      let tid = TenantId::new(raw_tid).expect("tid");
      host
        .prepare_bundle(&bundle_with_buckets(
          tid,
          "v1",
          vec![
            BucketBindingSpec {
              binding: Box::from("ONLY_LATEST"),
              tenant_id: tid,
              prefix: Box::from("latest"),
              read_only: false,
            },
            BucketBindingSpec {
              binding: Box::from("CACHE"),
              tenant_id: tid,
              prefix: Box::from("cache"),
              read_only: true,
            },
          ],
        ))
        .expect("prepare sequential tenant");
    }

    assert_eq!(host.active_binding_cnt(), 2);
    assert!(matches!(
      host.obj_binding("PUBLIC"),
      Err(WorkerErr::Obj(msg)) if msg.contains("PUBLIC")
    ));
    host
      .obj_binding("ONLY_LATEST")
      .expect("ONLY_LATEST binding must remain active for latest tenant")
      .put("latest.txt", b"ok", ObjPutOpt::default())
      .await
      .expect("put latest");
  });
}

#[cfg(feature = "role-sql")]
mod sql_tests {
  use std::rc::Rc;

  use anydb_base::{OrgId, RoleId, TimeoutCeiling};
  use anydb_mock_kv::spi::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_pg_engine::{AnyDbConfig, EngineCtx};
  use anydb_spi_type::{OwnedDatum, TenantId};
  use anydb_spi_worker::{
    DbBindingSpec, FnPath, SqlHost, SqlStmt, SqlTx, WorkerBundle, WorkerErr, WorkerHost,
    WorkerQuota,
  };
  use anydb_srv::worker_host::ServerWorkerHost;
  use anydb_tenant::{EngineMask, TenantPlane};

  use super::runtime;

  async fn setup_sql_host() -> (
    ServerWorkerHost<MemKvStore, MemObjStore>,
    anydb_srv::worker_host::ServerSqlBinding<MemKvStore>,
    anydb_srv::worker_host::ServerSqlBinding<MemKvStore>,
  ) {
    let kv = MemKvStore::new();
    let admin = TenantPlane::new(kv.clone()).expect("admin");
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "r2l10_org", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    let engine = Rc::new(EngineCtx::from_backend(kv, &AnyDbConfig::default()).expect("pg engine"));
    engine
      .ensure_org_id(
        OrgId::new(tid.get()),
        "r2l10_org",
        TimeoutCeiling::default(),
      )
      .await
      .expect("ensure org");
    engine
      .ensure_database(OrgId::new(tid.get()), "appdb", RoleId::new(1))
      .await
      .expect("ensure db");
    let host = ServerWorkerHost::new(engine, MemObjStore::new(), &[], &[]).expect("host");
    host
      .prepare_bundle(&WorkerBundle {
        path: FnPath::parse_single(tid, "r2l10_sql", Some("v1")).expect("path"),
        compat_date: Box::from("2026-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("index.js"),
        chunk_li: Vec::new(),
        db_binding_li: vec![
          DbBindingSpec {
            binding: Box::from("RW"),
            tenant_id: tid,
            db_name: Box::from("appdb"),
            read_only: false,
          },
          DbBindingSpec {
            binding: Box::from("RO"),
            tenant_id: tid,
            db_name: Box::from("appdb"),
            read_only: true,
          },
        ],
        bucket_binding_li: Vec::new(),
        email_binding_li: Vec::new(),
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
      })
      .expect("prepare bundle");
    let rw = host.sql_binding("RW").expect("rw");
    let ro = host.sql_binding("RO").expect("ro");
    (host, rw, ro)
  }

  #[test]
  fn r2l10_02_readonly_sql_binding_blocks_set_config_and_tx_escape() {
    runtime().block_on(async {
      let (_host, rw, ro) = setup_sql_host().await;
      rw.exec(&SqlStmt::new("CREATE TABLE t (id int8)"))
        .await
        .expect("create table");

      for payload in [
        "SELECT set_config('default_transaction_read_only', 'off', false); INSERT INTO t VALUES (1);",
        "SELECT set_config('transaction_read_only', 'off', false); INSERT INTO t VALUES (2);",
        "SET default_transaction_read_only = off; INSERT INTO t VALUES (3);",
        "SET default_transaction_read_only TO DEFAULT; INSERT INTO t VALUES (4);",
        "RESET default_transaction_read_only; INSERT INTO t VALUES (5);",
        "RESET ALL; INSERT INTO t VALUES (6);",
        "DISCARD ALL; INSERT INTO t VALUES (7);",
        "BEGIN READ WRITE; INSERT INTO t VALUES (8); COMMIT;",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE; INSERT INTO t VALUES (9);",
      ] {
        let err = ro
          .exec(&SqlStmt::new(payload))
          .await
          .expect_err("read-only binding must reject write escape");
        assert!(matches!(err, WorkerErr::Db(_)));
      }

      let mut ro_tx = ro.begin_tx().await.expect("ro begin_tx");
      assert!(matches!(
        ro_tx
          .exec(&SqlStmt::new(
            "SELECT set_config('default_transaction_read_only', 'off', false); COMMIT; BEGIN; INSERT INTO t VALUES (10);"
          ))
          .await,
        Err(WorkerErr::Db(_))
      ));
      let _ = ro_tx.rollback().await;

      let mut ro_tx2 = ro.begin_tx().await.expect("ro begin_tx 2");
      assert!(matches!(
        ro_tx2
          .exec(&SqlStmt::new(
            "SELECT set_config('default_transaction_read_only', 'off', false)"
          ))
          .await,
        Err(WorkerErr::Db(_))
      ));
      let _ = ro_tx2.commit().await;

      let mut ro_tx3 = ro.begin_tx().await.expect("ro begin_tx 3");
      assert!(matches!(
        ro_tx3
          .exec(&SqlStmt::new("SET TRANSACTION READ WRITE"))
          .await,
        Err(WorkerErr::Db(_))
      ));
      ro_tx3.commit().await.expect("commit empty ro_tx3");

      let mut ro_tx4 = ro.begin_tx().await.expect("ro begin_tx 4");
      assert!(matches!(
        ro_tx4.exec(&SqlStmt::new("INSERT INTO t VALUES (11)")).await,
        Err(WorkerErr::Db(_))
      ));
      let _ = ro_tx4.rollback().await;

      let cnt = rw
        .query_all(&SqlStmt::new("SELECT count(*) FROM t"))
        .await
        .expect("count rows");
      assert_eq!(cnt.row_li, vec![vec![OwnedDatum::Int8(0)]]);
    });
  }

  #[test]
  fn r2l10_02_sql_host_uses_oid_types_and_structured_params() {
    runtime().block_on(async {
      let (_host, rw, _ro) = setup_sql_host().await;
      let typed = rw
        .query_all(&SqlStmt::new(
          "SELECT '42'::text AS t_int, 42::bigint AS n_int, '1.5'::text AS t_flt, 1.5::float8 AS n_flt, true::bool AS b_val, '00123'::text AS pad, NULL::int8 AS n_null",
        ))
        .await
        .expect("typed projection");
      assert_eq!(
        typed.row_li,
        vec![vec![
          OwnedDatum::Text(Box::from("42")),
          OwnedDatum::Int8(42),
          OwnedDatum::Text(Box::from("1.5")),
          OwnedDatum::Float8(1.5),
          OwnedDatum::Bool(true),
          OwnedDatum::Text(Box::from("00123")),
          OwnedDatum::Null,
        ]]
      );

      rw.exec(&SqlStmt::new(
        "CREATE TABLE kv_typed (id int8, body text, ok bool, payload bytea, score float8)",
      ))
      .await
      .expect("create kv_typed");

      let injection = "'; DROP TABLE kv_typed; -- $1";
      let raw_blob = Box::<[u8]>::from([0x00_u8, 0x7f, 0xff, 0x10]);
      let meta = rw
        .exec(
          &SqlStmt::new(
            "INSERT INTO kv_typed (id, body, ok, payload, score) VALUES ($1, $2, $3, $4, $5)",
          )
          .with_param_li(vec![
            OwnedDatum::Int8(7),
            OwnedDatum::Text(Box::from(injection)),
            OwnedDatum::Bool(false),
            OwnedDatum::Bytea(raw_blob.clone()),
            OwnedDatum::Float8(3.25),
          ]),
        )
        .await
        .expect("parameterized insert");
      assert_eq!(meta.changes, 1);

      let selected = rw
        .query_all(
          &SqlStmt::new("SELECT id, body, ok, payload, score FROM kv_typed WHERE id = $1")
            .with_param_li(vec![OwnedDatum::Int8(7)]),
        )
        .await
        .expect("parameterized select");
      assert_eq!(
        selected.row_li,
        vec![vec![
          OwnedDatum::Int8(7),
          OwnedDatum::Text(Box::from(injection)),
          OwnedDatum::Bool(false),
          OwnedDatum::Bytea(raw_blob),
          OwnedDatum::Float8(3.25),
        ]]
      );

      let specials = rw
        .query_all(
          &SqlStmt::new("SELECT $1::float8, $2::float8, $3::float8").with_param_li(vec![
            OwnedDatum::Float8(f64::NAN),
            OwnedDatum::Float8(f64::INFINITY),
            OwnedDatum::Float8(f64::NEG_INFINITY),
          ]),
        )
        .await
        .expect("special f64 params");
      assert!(matches!(specials.row_li[0][0], OwnedDatum::Float8(v) if v.is_nan()));
      assert_eq!(specials.row_li[0][1], OwnedDatum::Float8(f64::INFINITY));
      assert_eq!(specials.row_li[0][2], OwnedDatum::Float8(f64::NEG_INFINITY));
    });
  }
}
