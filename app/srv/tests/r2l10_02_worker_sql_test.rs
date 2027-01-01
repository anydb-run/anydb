#![cfg(feature = "role-sql")]
//! Regression tests for `R2L10_02`:
//! 1. Host-enforced `force_read_only` on embedded PG sessions prevents `set_config`, `SET`,
//!    `RESET`, `DISCARD ALL`, and transaction-mode escape vectors from writing.
//! 2. Column OID metadata and structured `BindParam` execution preserve exact `'42'::text` vs
//!    `42::bigint` and `'1.5'::text` vs `1.5::float8` types without string-guessing coercion.

use core::{fmt::Debug, time::Duration};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId as PgDatabaseId, OidMap, OrgId, RoleId, TimeoutCeiling};
use anydb_catalog::table_prefix_with;
use anydb_mock_kv::spi::MemKvStore;
use anydb_pg_engine::{AnyDbConfig, BindParam, EngineCtx, SessionHandle};
use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_tenant::{SessionIdentity, TriggerCtx};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, OwnedDatum, PrincipalId, SqlType, TenantId,
};
use anydb_spi_worker::{SqlHost, SqlStmt, SqlTx, WorkerErr};
use anydb_tenant::TenantPlane;
use hio::{
  Either, Runtime, select,
  time::{sleep, timeout},
};

// Exercise the production binding and drain gate without linking the JS runtime.
#[path = "../src/worker_host/gate.rs"]
mod gate;
#[path = "../src/worker_host/sql.rs"]
mod sql;

use gate::{HostOpGate, HostOpGuard};
use sql::ServerSqlBinding;

type TestRes = Result<(), Box<dyn Error>>;

fn runtime() -> Result<Runtime, Box<dyn Error>> {
  Runtime::new().map_err(|err| format!("runtime init failed: {err}").into())
}

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

async fn setup_pg_identity() -> Result<
  (
    Rc<EngineCtx<MemKvStore, TenantPlane<MemKvStore>>>,
    SessionIdentity,
  ),
  Box<dyn Error>,
> {
  let kv = MemKvStore::new();
  let admin = Rc::new(TenantPlane::new(kv.clone()).map_err(to_err)?);
  admin
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(to_err)?;
  let t_meta = admin
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "r2l10_02_org", None)
    .await
    .map_err(to_err)?;
  let tid = TenantId::new(t_meta.tenant_id).ok_or("invalid tenant id")?;
  let engine = Rc::new(
    EngineCtx::from_backend_with_plane(kv, admin, &AnyDbConfig::default()).map_err(to_err)?,
  );
  let org_id = OrgId::new(tid.get());
  engine
    .ensure_org_id(org_id, "r2l10_02_org", TimeoutCeiling::default())
    .await
    .map_err(to_err)?;
  let db_meta = engine
    .ensure_database(org_id, "appdb", RoleId::new(1))
    .await
    .map_err(to_err)?;
  let principal_id = PrincipalId::new(1).ok_or("invalid principal id")?;
  let identity = SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: tid,
    tenant_name: Box::from("r2l10_02_org"),
    db_id: DatabaseId::new(db_meta.db_id.get()),
    db_name: Box::from("appdb"),
    principal_id,
    principal_name: Box::from("anydb_worker"),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  };
  Ok((engine, identity))
}

#[test]
fn r2l10_02_force_read_only_blocks_set_config_and_tx_escape() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (engine, identity) = setup_pg_identity().await?;
    let mut rw = SessionHandle::new(Rc::clone(&engine), identity.clone(), false);
    rw.execute("CREATE TABLE t (id int8)")
      .await
      .map_err(to_err)?;

    for payload in [
      "SELECT set_config('default_transaction_read_only', 'off', false); INSERT INTO t VALUES (1);",
      "SELECT set_config('transaction_read_only', 'off', false); INSERT INTO t VALUES (2);",
      "SELECT set_config('default_transaction_read_only', NULL, false); INSERT INTO t VALUES (3);",
      "SET default_transaction_read_only = off; INSERT INTO t VALUES (4);",
      "SET default_transaction_read_only TO DEFAULT; INSERT INTO t VALUES (5);",
      "RESET default_transaction_read_only; INSERT INTO t VALUES (6);",
      "RESET ALL; INSERT INTO t VALUES (7);",
      "DISCARD ALL; INSERT INTO t VALUES (8);",
      "BEGIN READ WRITE; INSERT INTO t VALUES (9); COMMIT;",
      "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE; INSERT INTO t VALUES (10);",
    ] {
      let mut ro =
        SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
      assert!(ro.force_read_only());
      assert!(
        ro.execute(payload).await.is_err(),
        "forced read-only session must reject escape payload: {payload}"
      );
    }

    // Also block parameterized `set_config('default_transaction_read_only', $1, false)`.
    let mut ro_param =
      SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
    let param_res = ro_param
      .execute_params(
        "SELECT set_config('default_transaction_read_only', $1, false)",
        &[BindParam {
          oid: OidMap::oid(SqlType::Text),
          binary: false,
          val: Some(b"off"),
        }],
      )
      .await;
    assert!(
      param_res.is_err(),
      "forced read-only session must reject parameterized set_config"
    );

    // Block explicit-tx escape (matching `ServerSqlTx` started with `BEGIN READ ONLY`).
    for tx_payload in [
      "SELECT set_config('default_transaction_read_only', 'off', false); COMMIT; BEGIN; INSERT INTO t VALUES (11);",
      "SELECT set_config('default_transaction_read_only', 'off', true); INSERT INTO t VALUES (12);",
      "COMMIT; BEGIN; INSERT INTO t VALUES (13);",
      "SET TRANSACTION READ WRITE; INSERT INTO t VALUES (14);",
    ] {
      let mut ro_tx =
        SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
      ro_tx.execute("BEGIN READ ONLY").await.map_err(to_err)?;
      assert!(
        ro_tx.execute(tx_payload).await.is_err(),
        "forced read-only tx must reject escape payload: {tx_payload}"
      );
      let _ = ro_tx.execute("ROLLBACK").await;
    }

    let cnt = rw.execute("SELECT count(*) FROM t").await.map_err(to_err)?;
    assert_eq!(cnt.row_li, vec![vec![Some(b"0".to_vec())]]);
    Ok(())
  }))
}

#[test]
fn r2l10_02_session_oids_distinguish_text_vs_numeric_projections() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (engine, identity) = setup_pg_identity().await?;
    let mut rw = SessionHandle::new(Rc::clone(&engine), identity, false);

    let out = rw
      .execute_params(
        "SELECT '42'::text AS t_int, 42::bigint AS n_int, '1.5'::text AS t_flt, 1.5::float8 AS n_flt",
        &[],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(
      out.col_oid_li,
      vec![
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Int8),
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Float8),
      ]
    );
    assert_eq!(
      out.row_li,
      vec![vec![
        Some(b"42".to_vec()),
        Some(b"42".to_vec()),
        Some(b"1.5".to_vec()),
        Some(b"1.5".to_vec()),
      ]]
    );

    rw.execute("CREATE TABLE typed_vals (id int8, label text, ratio float8)")
      .await
      .map_err(to_err)?;
    rw.execute_params(
      "INSERT INTO typed_vals (id, label, ratio) VALUES ($1, $2, $3)",
      &[
        BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"42"),
        },
        BindParam {
          oid: OidMap::oid(SqlType::Text),
          binary: false,
          val: Some(b"42"),
        },
        BindParam {
          oid: OidMap::oid(SqlType::Float8),
          binary: false,
          val: Some(b"1.5"),
        },
      ],
    )
    .await
    .map_err(to_err)?;

    let selected = rw
      .execute_params(
        "SELECT id, label, ratio, '1.5'::text FROM typed_vals WHERE id = $1",
        &[BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"42"),
        }],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(
      selected.col_oid_li,
      vec![
        OidMap::oid(SqlType::Int8),
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Float8),
        OidMap::oid(SqlType::Text),
      ]
    );
    assert_eq!(
      selected.row_li,
      vec![vec![
        Some(b"42".to_vec()),
        Some(b"42".to_vec()),
        Some(b"1.5".to_vec()),
        Some(b"1.5".to_vec()),
      ]]
    );
    Ok(())
  }))
}

#[cfg(feature = "worker_workerd")]
mod worker_binding_tests {
  use anydb_mock_obj::MemObjStore;
  use anydb_spi_type::OwnedDatum;
  use anydb_spi_worker::{
    DbBindingSpec, FnPath, SqlHost, SqlStmt, SqlTx, WorkerBundle, WorkerErr, WorkerHost,
    WorkerQuota,
  };
  use anydb_srv::worker_host::ServerWorkerHost;

  use super::{TestRes, runtime, setup_pg_identity, to_err};

  #[test]
  fn r2l10_02_worker_binding_and_tx_block_set_config_and_decode_exact_types() -> TestRes {
    runtime()?.block_on(Box::pin(async {
      let (engine, identity) = setup_pg_identity().await?;
      let host = ServerWorkerHost::new(engine, MemObjStore::new(), &[], &[])?;
      let tid = identity.tenant_id;
      host.prepare_bundle(&WorkerBundle {
        path: FnPath::parse_single(tid, "r2l10_02_fn", Some("v1"))?,
        compat_date: Box::from("2026-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("index.js"),
        chunk_li: Vec::new(),
        db_binding_li: vec![
          DbBindingSpec {
            binding: Box::from("RW"),
            tenant_id: tid,
            db_name: identity.db_name.clone(),
            read_only: false,
          },
          DbBindingSpec {
            binding: Box::from("RO"),
            tenant_id: tid,
            db_name: identity.db_name,
            read_only: true,
          },
        ],
        bucket_binding_li: Vec::new(),
        email_binding_li: Vec::new(),
        valkey_binding_li: Vec::new(),
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
      })?;

      let rw = host.sql_binding("RW")?;
      let ro = host.sql_binding("RO")?;
      rw.exec(&SqlStmt::new("CREATE TABLE t (id int8)"))
        .await
        .map_err(to_err)?;

      let res_ro = ro
        .exec(&SqlStmt::new(
          "SELECT set_config('default_transaction_read_only', 'off', false); INSERT INTO t VALUES (1);",
        ))
        .await;
      assert!(matches!(res_ro, Err(WorkerErr::Db(_))));

      let mut ro_tx = ro.begin_tx().await?;
      let res_tx = ro_tx
        .exec(&SqlStmt::new(
          "SELECT set_config('default_transaction_read_only', 'off', false); COMMIT; BEGIN; INSERT INTO t VALUES (1);",
        ))
        .await;
      assert!(matches!(res_tx, Err(WorkerErr::Db(_))));
      let _ = ro_tx.rollback().await;

      let cnt = rw.query_all(&SqlStmt::new("SELECT count(*) FROM t")).await?;
      assert_eq!(cnt.row_li, vec![vec![OwnedDatum::Int8(0)]]);

      let typed = rw
        .query_all(&SqlStmt::new(
          "SELECT '42'::text, 42::bigint, '1.5'::text, 1.5::float8",
        ))
        .await?;
      assert_eq!(
        typed.row_li,
        vec![vec![
          OwnedDatum::Text(Box::from("42")),
          OwnedDatum::Int8(42),
          OwnedDatum::Text(Box::from("1.5")),
          OwnedDatum::Float8(1.5),
        ]]
      );
      Ok(())
    }))
  }
}

type Binding = ServerSqlBinding<MemKvStore, TenantPlane<MemKvStore>>;

async fn batch_binding() -> Result<(Binding, Binding), Box<dyn Error>> {
  let (engine, identity) = setup_pg_identity().await?;
  let writer = Binding {
    engine: Rc::clone(&engine),
    identity: identity.clone(),
    read_only: false,
    op_gate: Rc::new(HostOpGate::default()),
    trigger_ctx: TriggerCtx::new(0),
  };
  writer
    .exec(&SqlStmt::new("CREATE TABLE t_batch (id bigint)"))
    .await?;
  let observer = Binding {
    engine,
    identity,
    read_only: true,
    op_gate: Rc::new(HostOpGate::default()),
    trigger_ctx: TriggerCtx::new(0),
  };
  Ok((writer, observer))
}

#[test]
fn worker_exec_discards_returning_rows_and_drains_copy() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    let first = SqlStmt::new("INSERT INTO t_batch VALUES (1) RETURNING id");
    let second = SqlStmt::new("INSERT INTO t_batch VALUES ($1) RETURNING id")
      .with_param_li(vec![OwnedDatum::Int8(2)]);
    assert_eq!(writer.exec(&first).await?.changes, 1);
    let mut tx = writer.begin_tx().await?;
    assert_eq!(tx.exec(&second).await?.changes, 1);
    let copy = SqlStmt::new("COPY t_batch TO STDOUT");
    assert_eq!(tx.exec(&copy).await?.changes, 2);
    assert_eq!(tx.query_all(&copy).await?.row_li.len(), 2);
    let select = SqlStmt::new("SELECT id FROM t_batch ORDER BY id");
    assert_eq!(tx.exec(&select).await?.changes, 2);
    let rows = tx.query_all(&select).await?.row_li;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]]
    );
    tx.commit().await?;
    assert_eq!(batch_row_li(&observer).await?, rows);
    Ok(())
  }))
}

#[test]
fn worker_exec_retains_only_the_completion_tag() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (engine, identity) = setup_pg_identity().await?;
    let mut session = SessionHandle::for_worker(engine, identity, true);
    let value = vec![b'x'; 64 * 1024];
    let bind = [BindParam {
      oid: OidMap::oid(SqlType::Text),
      binary: false,
      val: Some(&value),
    }];
    let sql = "SELECT $1::text FROM generate_series(1, 8)";
    let full = session.execute_params(sql, &bind).await.map_err(to_err)?;
    let retained: usize = full.row_li.iter().flatten().flatten().map(Vec::len).sum();
    assert_eq!(retained, 8 * value.len());
    let tag = session
      .execute_params_with_rows(sql, &bind, false)
      .await
      .map_err(to_err)?;
    assert_eq!(tag.tag, full.tag);
    assert!(tag.col_li.is_empty() && tag.col_oid_li.is_empty() && tag.row_li.is_empty());
    Ok(())
  }))
}

#[test]
fn worker_fk_default_covers_statements_batches_and_transactions() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    let show = SqlStmt::new("SHOW anydb.foreign_key_checks");
    let off = vec![vec![OwnedDatum::Text(Box::from("off"))]];
    assert_eq!(observer.query_all(&show).await?.row_li, off);
    writer
      .exec(&SqlStmt::new("CREATE TABLE parent (id bigint PRIMARY KEY)"))
      .await?;
    writer
      .exec(&SqlStmt::new(
        "ALTER TABLE t_batch ADD CONSTRAINT batch_fk FOREIGN KEY (id) REFERENCES parent(id) ON DELETE CASCADE",
      ))
      .await?;
    let denied = observer.exec(&insert(0)).await.expect_err("read-only binding");
    assert!(matches!(denied, WorkerErr::Db(ref msg) if msg.ends_with("(25006)")), "{denied:?}");
    assert_eq!(writer.exec(&insert(1)).await?.changes, 1);
    writer.batch(&[insert(2), insert(3)]).await?;
    let mut tx = writer.begin_tx().await?;
    tx.exec(&SqlStmt::new("RESET ALL")).await?;
    assert_eq!(tx.query_all(&show).await?.row_li, off);
    assert_eq!(tx.exec(&insert(4)).await?.changes, 1);
    tx.commit().await?;
    writer.exec(&SqlStmt::new("INSERT INTO parent VALUES (1)")).await?;
    writer.exec(&SqlStmt::new("DELETE FROM parent WHERE id = 1")).await?;
    assert_eq!(
      batch_row_li(&observer).await?,
      (1..=4).map(|id| vec![OwnedDatum::Int8(id)]).collect::<Vec<_>>()
    );
    let fk = observer
      .query_all(&SqlStmt::new(
        "SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conname = 'batch_fk' AND confdeltype = 'c'",
      ))
      .await?;
    assert_eq!(fk.row_li, vec![vec![OwnedDatum::Int8(1)]]);
    Ok(())
  }))
}

async fn batch_row_li(observer: &Binding) -> Result<Vec<Vec<OwnedDatum>>, WorkerErr> {
  Ok(
    observer
      .query_all(&SqlStmt::new("SELECT id FROM t_batch ORDER BY id"))
      .await?
      .row_li,
  )
}

// A successful batch must produce both row writes at one commit timestamp.
// Ignore catalog, lock and allocator records from the same in-memory backend.
async fn check_row_commit(writer: &Binding, expected: usize) -> TestRes {
  let probe = writer.engine.probe();
  let table = probe
    .dir
    .borrow()
    .table(
      OrgId::new(writer.identity.tenant_id.get()),
      PgDatabaseId::new(writer.identity.db_id.get()),
      "t_batch",
    )
    .ok_or("missing batch table")?
    .meta
    .phys_table_id;
  let prefix = table_prefix_with(table, 0);
  let mut cursor = CdcCursor::ZERO;
  let mut commit = None;
  let mut seen = 0;
  loop {
    let page = writer.engine.backend.poll_cdc(cursor, 128, None).await?;
    for change in page.event_li {
      if change.key.starts_with(&prefix) {
        assert_eq!(*commit.get_or_insert(change.commit_ts), change.commit_ts);
        seen += 1;
      }
    }
    if !page.has_more {
      break;
    }
    cursor = page.next_cursor;
  }
  assert_eq!(seen, expected);
  assert_eq!(writer.engine.backend.active_lock_cnt(), 0);
  Ok(())
}

fn insert(id: i64) -> SqlStmt {
  SqlStmt::new("INSERT INTO t_batch VALUES ($1)").with_param_li(vec![OwnedDatum::Int8(id)])
}

#[test]
fn if243_batch_failure_rolls_back_prior_writes() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    let err = writer
      .batch(&[
        SqlStmt::new("INSERT INTO t_batch VALUES (13)"),
        SqlStmt::new("INSERT INTO missing_batch_table VALUES (14)"),
      ])
      .await
      .expect_err("missing table must fail");
    assert!(
      matches!(err, WorkerErr::Db(ref msg) if msg.contains("42P01")),
      "{err:?}"
    );
    assert!(batch_row_li(&observer).await?.is_empty());
    let bad_param =
      SqlStmt::new("SELECT $1::text").with_param_li(vec![OwnedDatum::Text("bad\0value".into())]);
    assert!(matches!(
      writer.batch(&[insert(15), bad_param]).await,
      Err(WorkerErr::Db(_))
    ));
    assert!(batch_row_li(&observer).await?.is_empty());
    assert!(matches!(
      observer
        .batch(&[SqlStmt::new("SELECT 1"), insert(16)])
        .await,
      Err(WorkerErr::Db(_))
    ));
    assert!(batch_row_li(&observer).await?.is_empty());
    assert_eq!(writer.op_gate.active_cnt(), 0);
    assert_eq!(observer.op_gate.active_cnt(), 0);
    check_row_commit(&writer, 0).await
  }))
}

#[test]
fn if243_batch_rejects_embedded_transaction_control() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    for sql in [
      "COMMIT",
      "/* no early finish */ cOmMiT WORK",
      "SELECT 1; -- second command\n COMMIT",
      "ROLLBACK; INSERT INTO t_batch VALUES (42)",
      "BEGIN",
      "CREATE TABLE no_out_of_band_ddl (id bigint)",
    ] {
      let err = writer
        .batch(&[insert(13), SqlStmt::new(sql)])
        .await
        .expect_err(sql);
      assert!(matches!(err, WorkerErr::Db(_)), "{sql}: {err:?}");
      assert!(batch_row_li(&observer).await?.is_empty(), "{sql}");
      assert_eq!(writer.op_gate.active_cnt(), 0);
    }
    for stmt in [
      SqlStmt::new("SELECT $1::bigint; COMMIT").with_param_li(vec![OwnedDatum::Int8(1)]),
      SqlStmt::new("SELECT 1 + nextval('not_a_sequence')"),
      SqlStmt::new("SELECT pg_cancel_backend(0)"),
    ] {
      let err = writer
        .batch(&[insert(13), stmt])
        .await
        .expect_err("batch control");
      assert!(
        matches!(err, WorkerErr::Db(ref msg) if msg.contains("25001")),
        "{err:?}"
      );
    }
    let err = writer
      .batch(&[
        insert(13),
        SqlStmt::new("DELETE FROM anydb.cron_job WHERE job_id = 7"),
      ])
      .await
      .expect_err("independent control-plane transaction");
    assert!(
      matches!(err, WorkerErr::Db(ref msg) if msg.contains("25001") || msg.contains("42501")),
      "{err:?}"
    );
    #[cfg(feature = "role-cron")]
    for sql in [
      "SELECT cron.schedule('inside_batch', '* * * * *', 'SELECT 1')",
      "SELECT cron.schedule_in_database('inside_batch', '* * * * *', 'SELECT 1', 'appdb')",
      "SELECT cron.unschedule('inside_batch')",
    ] {
      let err = writer
        .batch(&[insert(13), SqlStmt::new(sql)])
        .await
        .expect_err(sql);
      assert!(
        matches!(err, WorkerErr::Db(ref msg) if msg.contains("25001")),
        "{sql}: {err:?}"
      );
      assert_eq!(writer.op_gate.active_cnt(), 0);
    }
    check_row_commit(&writer, 0).await
  }))
}

#[test]
fn worker_exec_cancel_marks_only_writable_autocommit_once() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    writer.exec(&insert(1)).await?;
    let stmt = SqlStmt::new("SELECT pg_sleep(30) FROM t_batch WHERE id = 1");
    for binding in [&writer, &observer] {
      let paused = sleep(Duration::from_millis(50));
      if let Either::Left(result) = select(binding.exec(&stmt), paused).await {
        return Err(format!("statement did not suspend: {result:?}").into());
      }
      assert_eq!(binding.op_gate.active_cnt(), 0);
      assert_eq!(binding.op_gate.take_commit_unknown(), !binding.read_only);
      assert!(!binding.op_gate.take_commit_unknown());
    }
    Ok(())
  }))
}

#[test]
fn if243_batch_cancel_drains_rollback_before_idle() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    let stmt_li = [
      insert(13),
      SqlStmt::new("SELECT pg_sleep(30) FROM t_batch WHERE id = 13"),
      insert(14),
    ];
    let inspect = async {
      sleep(Duration::from_millis(50)).await;
      assert_eq!(writer.op_gate.active_cnt(), 1);
      assert_ne!(writer.engine.oldest_active_start_ts(), 0);
      assert!(batch_row_li(&observer).await?.is_empty());
      Ok::<(), WorkerErr>(())
    };
    match select(writer.batch(&stmt_li), inspect).await {
      Either::Left(result) => return Err(format!("batch did not suspend: {result:?}").into()),
      Either::Right(result) => result?,
    }
    assert!(
      writer.op_gate.active_cnt() > 0,
      "cancelled rollback must keep the drain gate"
    );
    timeout(Duration::from_secs(5), writer.op_gate.wait_idle())
      .await
      .map_err(|_| "batch rollback did not drain")?;
    assert_eq!(writer.op_gate.active_cnt(), 0);
    assert!(!writer.op_gate.take_commit_unknown());
    assert_eq!(writer.engine.oldest_active_start_ts(), 0);
    assert!(batch_row_li(&observer).await?.is_empty());
    check_row_commit(&writer, 0).await
  }))
}

#[test]
fn if243_batch_reads_own_writes_preserves_order_and_commits_once() -> TestRes {
  runtime()?.block_on(Box::pin(async {
    let (writer, observer) = batch_binding().await?;
    assert!(writer.batch(&[]).await?.is_empty());
    let out = writer
      .batch(&[
        insert(13),
        SqlStmt::new("SELECT id, NULL::bigint AS empty_col, 'COMMIT;'::text AS note FROM t_batch"),
        insert(14),
        SqlStmt::new("SELECT id FROM t_batch ORDER BY id"),
      ])
      .await?;
    assert_eq!(out.len(), 4);
    assert_eq!(out[0].meta.changes, 1);
    assert!(out[0].row_li.is_empty());
    assert_eq!(
      out[1].row_li,
      vec![vec![
        OwnedDatum::Int8(13),
        OwnedDatum::Null,
        OwnedDatum::Text("COMMIT;".into())
      ]]
    );
    assert_eq!(out[2].meta.changes, 1);
    let expected = vec![vec![OwnedDatum::Int8(13)], vec![OwnedDatum::Int8(14)]];
    assert_eq!(out[3].row_li, expected);
    assert_eq!(batch_row_li(&observer).await?, expected);
    assert_eq!(writer.op_gate.active_cnt(), 0);
    let mut tx = writer.begin_tx().await?;
    tx.exec(&insert(15)).await?;
    assert_eq!(
      tx.query_all(&SqlStmt::new("SELECT id FROM t_batch WHERE id = 15"))
        .await?
        .row_li,
      vec![vec![OwnedDatum::Int8(15)]]
    );
    assert_eq!(batch_row_li(&observer).await?, expected);
    tx.rollback().await?;
    assert_eq!(batch_row_li(&observer).await?, expected);
    assert_eq!(writer.op_gate.active_cnt(), 0);
    assert!(!writer.op_gate.take_commit_unknown());
    check_row_commit(&writer, 2).await
  }))
}
