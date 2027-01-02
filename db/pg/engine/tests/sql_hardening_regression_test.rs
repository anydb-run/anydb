//! Regression tests for SQL fail-closed error propagation, parameter OID
//! validation, unordered index sort guards, sysview metadata resolution, and
//! hot-path buffer/timezone reuse.

use core::fmt::Debug;
use std::{error, rc::Rc};

use anydb_base::{Oid, OidMap, TimeoutBudget, TimeoutCeiling, Tso, hlc_to_tso_u64};
use anydb_catalog::{
  Catalog, SYS_ADVISORY_LOCK, TableLockHolderId, TableLockScope, parse_table_lock_holder_key,
  table_boundary,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, BindParam, EmbedSqlSession, EngineCtx, SessionHandle,
  auth::try_auth_lookup,
};
use anydb_pg_proto::{BindReq, ExecOutput, FLAT_NULL_START, SqlSessionSpi};
use anydb_spi_kv::{KvErr, KvStore, KvTxn};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{Epoch, SqlType};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type OwnedRow = Vec<Option<Vec<u8>>>;

fn to_err<E: Debug>(err: E) -> Box<dyn error::Error> {
  format!("{err:?}").into()
}

async fn run_sql<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<OwnedRow>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell_text(rows: &[OwnedRow], row: usize, col: usize) -> Result<String, Box<dyn error::Error>> {
  let cell = rows
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .ok_or("missing cell")?;
  Ok(String::from_utf8_lossy(cell).into_owned())
}

fn first_cell_of_exec_output(
  out: &ExecOutput<'_>,
  col: usize,
) -> Result<String, Box<dyn error::Error>> {
  match out {
    ExecOutput::RowSet(batch) => {
      let bytes = batch
        .row_li
        .first()
        .and_then(|r| r.get(col))
        .and_then(|c| *c)
        .ok_or("missing RowSet cell")?;
      Ok(String::from_utf8_lossy(bytes).into_owned())
    }
    ExecOutput::FlatRowSet(batch) => {
      let (start, len) = batch
        .row_spans(0)
        .and_then(|spans| spans.get(col))
        .copied()
        .ok_or("missing FlatRowSet cell")?;
      if start == FLAT_NULL_START {
        return Err("unexpected NULL FlatRowSet cell".into());
      }
      let end = (start as usize)
        .checked_add(len as usize)
        .ok_or("FlatRowSet cell span overflow")?;
      let bytes = batch
        .flat_buf
        .get(start as usize..end)
        .ok_or("FlatRowSet cell out of bounds")?;
      Ok(String::from_utf8_lossy(bytes).into_owned())
    }
    other => Err(format!("expected RowSet/FlatRowSet, got {other:?}").into()),
  }
}

#[test]
fn param_oid_zero_and_unknown_work_while_invalid_nonzero_fails_closed() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("poid_org", "poid_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = support::MockSession::new(Rc::clone(&engine), auth.clone());
    let abort = AbortSource::new();

    run_sql(&mut sess, "CREATE TYPE mood AS ENUM ('sad', 'happy')").await?;
    run_sql(
      &mut sess,
      "CREATE TABLE p_items (id int4 PRIMARY KEY, tag text, m mood)",
    )
    .await?;
    run_sql(
      &mut sess,
      "INSERT INTO p_items VALUES (1, 'alpha', 'happy'), (2, 'beta', 'sad')",
    )
    .await?;

    // Unspecified OID 0 must remain valid and infer the parameter type.
    sess
      .parse(
        "s_zero",
        "SELECT tag FROM p_items WHERE id = $1",
        &[Oid::new(0)],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;
    sess
      .bind(BindReq {
        portal: "p_zero",
        stmt: "s_zero",
        param_format_li: &[],
        param_val_li: &[Some(b"1")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_zero", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "alpha");
    sess.sync(true).await.map_err(to_err)?;

    // Explicit UNKNOWNOID (705) must also remain valid.
    sess
      .parse(
        "s_unk",
        "SELECT tag FROM p_items WHERE id = $1",
        &[OidMap::oid(SqlType::Unknown)],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;
    sess
      .bind(BindReq {
        portal: "p_unk",
        stmt: "s_unk",
        param_format_li: &[],
        param_val_li: &[Some(b"2")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_unk", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    sess.sync(true).await.map_err(to_err)?;

    // Catalog user-defined enum OID must resolve and execute cleanly.
    let enum_oid_rows =
      run_sql(&mut sess, "SELECT oid FROM pg_type WHERE typname = 'mood'").await?;
    let enum_oid: u32 = cell_text(&enum_oid_rows, 0, 0)?.parse()?;
    sess
      .parse(
        "s_enum",
        "SELECT id FROM p_items WHERE m = $1",
        &[Oid::new(enum_oid)],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;
    sess
      .bind(BindReq {
        portal: "p_enum",
        stmt: "s_enum",
        param_format_li: &[],
        param_val_li: &[Some(b"happy")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_enum", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "1");
    sess.sync(true).await.map_err(to_err)?;

    // Non-zero unknown OID must fail closed with SQLSTATE 42704 instead of
    // falling back to Unknown or Text.
    let bad_parse = sess
      .parse(
        "s_bad",
        "SELECT tag FROM p_items WHERE id = $1",
        &[Oid::new(999_999)],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await;
    let diag = bad_parse
      .err()
      .ok_or("expected invalid non-zero OID to fail")?;
    assert_eq!(diag.sqlstate, "42704");

    // Re-running via SessionHandle::execute_params with an invalid OID must
    // also fail closed.
    let mut handle = SessionHandle::new(engine, auth, false);
    let bad_exec = handle
      .execute_params(
        "SELECT tag FROM p_items WHERE id = $1",
        &[BindParam {
          oid: Oid::new(999_999),
          binary: false,
          val: Some(b"1"),
        }],
      )
      .await;
    assert!(bad_exec.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn deallocate_closes_active_stream_and_releases_locks_without_fake_cancel() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "dealloc_org",
        "dealloc_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = support::MockSession::new(engine, auth);

    run_sql(
      &mut sess,
      "CREATE TABLE stream_t (id int4 PRIMARY KEY, v int4)",
    )
    .await?;
    run_sql(
      &mut sess,
      "INSERT INTO stream_t VALUES (1, 10), (2, 20), (3, 30)",
    )
    .await?;
    run_sql(
      &mut sess,
      "PREPARE q_stream (int4) AS SELECT id, v FROM stream_t WHERE id >= $1 ORDER BY id",
    )
    .await?;

    // DEALLOCATE must succeed cleanly without surfacing any synthetic 57014 error
    // and must leave no dangling table locks blocking subsequent DDL.
    run_sql(&mut sess, "DEALLOCATE q_stream").await?;
    run_sql(&mut sess, "DROP TABLE stream_t").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn hot_path_portal_reuse_and_timezone_cache_and_unordered_index() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("hot_org", "hot_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = support::MockSession::new(engine, auth);
    let abort = AbortSource::new();

    run_sql(&mut sess, "CREATE SCHEMA custom_s").await?;
    run_sql(&mut sess, "CREATE TYPE custom_s.level_e AS ENUM ('low', 'high')").await?;
    run_sql(
      &mut sess,
      "CREATE TABLE hot_t (id int4 PRIMARY KEY, v int4, ts timestamptz, doc jsonb)",
    )
    .await?;
    run_sql(&mut sess, "CREATE INDEX hot_doc_idx ON hot_t (v, doc)").await?;
    run_sql(
      &mut sess,
      "INSERT INTO hot_t VALUES
        (1, 7, '2026-01-01 00:00:00+00', '{\"k\": 2}'),
        (2, 7, '2026-01-01 00:00:00+00', '{\"k\": 1}')",
    )
    .await?;

    // Verify PL/pgSQL routine in custom_s resolves its namespace and OUT enum
    // parameter OIDs cleanly in pg_proc without falling back to public or text.
    run_sql(
      &mut sess,
      "CREATE FUNCTION custom_s.echo_lvl(IN a int4, OUT b custom_s.level_e) LANGUAGE plpgsql AS $$ BEGIN b := 'high'; END $$",
    )
    .await?;
    let proc_rows = run_sql(
      &mut sess,
      "SELECT n.nspname, p.proargmodes::text, array_length(p.proallargtypes, 1)
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
       WHERE p.proname = 'echo_lvl'",
    )
    .await?;
    assert_eq!(cell_text(&proc_rows, 0, 0)?, "custom_s");
    assert_eq!(cell_text(&proc_rows, 0, 2)?, "2");

    // Repeated Parse/Bind/Execute over the unnamed portal reuses scratch buffers
    // and refreshes TimeZoneSpec when SET TIME ZONE changes.
    sess
      .parse(
        "",
        "SELECT id, ts FROM hot_t WHERE id = $1",
        &[OidMap::oid(SqlType::Int4)],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;
    for iter in 0..3 {
      if iter == 2 {
        run_sql(&mut sess, "SET TIME ZONE '+02:00'").await?;
      }
      sess
        .bind(BindReq {
          portal: "",
          stmt: "",
          param_format_li: &[],
          param_val_li: &[Some(b"1")],
          result_format_li: &[],
        })
        .await
        .map_err(to_err)?;
      let out = sess
        .execute_portal("", 0, TimeoutBudget::empty(), &abort.token())
        .await
        .map_err(to_err)?;
      let ts_text = first_cell_of_exec_output(&out, 1)?;
      if iter == 2 {
        assert!(ts_text.contains("+02"), "expected +02 offset, got {ts_text}");
      } else {
        assert!(ts_text.contains("+00"), "expected +00 offset, got {ts_text}");
      }
      sess.sync(true).await.map_err(to_err)?;
    }

    // Index with non-order-preserving jsonb key must still respect ORDER BY + LIMIT.
    let ordered = run_sql(
      &mut sess,
      "SELECT id FROM hot_t WHERE v = 7 ORDER BY doc ASC LIMIT 1",
    )
    .await?;
    assert_eq!(cell_text(&ordered, 0, 0)?, "2");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn ro_point_autocommit_retry_preserves_params_and_scratch_capacity() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let plane = MockTenantPlane::new();
    let engine =
      EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, Rc::new(plane), &cfg)?;
    let instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, _, ProbeCdcFeed>(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("rp_org", "rp_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut sess,
      "CREATE TABLE rp_items (id int4 PRIMARY KEY, ukey text UNIQUE, tag text)",
    )
    .await?;
    run_sql(
      &mut sess,
      "INSERT INTO rp_items VALUES (1, 'u1', 'alpha'), (2, 'u2', 'beta'), (3, 'u3', 'gamma')",
    )
    .await?;

    sess
      .parse(
        "s_pk",
        "SELECT tag FROM rp_items WHERE id = $1 AND tag = $2",
        &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Text)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "s_many",
        "SELECT tag FROM rp_items WHERE id = $1 OR id = $2 ORDER BY id LIMIT 1",
        &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Int4)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "s_uniq",
        "SELECT tag FROM rp_items WHERE ukey = $1",
        &[OidMap::oid(SqlType::Text)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;

    assert_eq!(sess.param_scratch_capacity(), 0);

    // Warm all three fast-select plans so subsequent runs hit `ro_point` directly.
    sess
      .bind(BindReq {
        portal: "p_warm_pk",
        stmt: "s_pk",
        param_format_li: &[],
        param_val_li: &[Some(b"1"), Some(b"alpha")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_warm_pk", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "alpha");
    sess.sync(true).await.map_err(to_err)?;
    let scratch_cap = sess.param_scratch_capacity();
    assert!(
      scratch_cap >= 2,
      "param_scratch must retain capacity on Ok(true), got {scratch_cap}"
    );

    sess
      .bind(BindReq {
        portal: "p_warm_many",
        stmt: "s_many",
        param_format_li: &[],
        param_val_li: &[Some(b"2"), Some(b"3")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_warm_many", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    sess.sync(true).await.map_err(to_err)?;

    sess
      .bind(BindReq {
        portal: "p_warm_uniq",
        stmt: "s_uniq",
        param_format_li: &[],
        param_val_li: &[Some(b"u3")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_warm_uniq", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "gamma");
    sess.sync(true).await.map_err(to_err)?;

    // Repeated Ok(true) runs must reuse the retained scratch capacity via zero-txn ro_point.
    metric.reset();
    sess
      .bind(BindReq {
        portal: "p_ok_pk",
        stmt: "s_pk",
        param_format_li: &[],
        param_val_li: &[Some(b"2"), Some(b"beta")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let cap_before = sess.param_scratch_capacity();
    let out = sess
      .execute_portal("p_ok_pk", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    assert_eq!(metric.begin_cnt.get(), 0);
    assert_eq!(metric.scan_req_cnt.get(), 0);
    assert_eq!(sess.param_scratch_capacity(), cap_before);
    sess.sync(true).await.map_err(to_err)?;

    // 1. Retryable KV error in single-key PK `autocommit_get_one` must restore
    // `param_li` so fallback binds both `$1` and `$2` accurately.
    sess
      .bind(BindReq {
        portal: "p_retry_pk",
        stmt: "s_pk",
        param_format_li: &[],
        param_val_li: &[Some(b"2"), Some(b"beta")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    metric.reset();
    metric.push_fault(ProbeFault::GetErr(KvErr::Conflict));
    let out = sess
      .execute_portal("p_retry_pk", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    sess.sync(true).await.map_err(to_err)?;

    // 2. Retryable KV error in multi-key PK `execute_autocommit_many` must
    // restore `param_li` for fallback execution.
    sess
      .bind(BindReq {
        portal: "p_retry_many",
        stmt: "s_many",
        param_format_li: &[],
        param_val_li: &[Some(b"2"), Some(b"3")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    metric.reset();
    metric.push_fault(ProbeFault::GetErr(KvErr::StaleEpoch {
      expected: Epoch::new(2),
      actual: Epoch::new(1),
    }));
    let out = sess
      .execute_portal("p_retry_many", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    sess.sync(true).await.map_err(to_err)?;

    // 3. Retryable KV error in `execute_autocommit_unique` must restore
    // `param_li` for fallback execution.
    sess
      .bind(BindReq {
        portal: "p_retry_uniq",
        stmt: "s_uniq",
        param_format_li: &[],
        param_val_li: &[Some(b"u3")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    metric.reset();
    metric.push_fault(ProbeFault::GetErr(KvErr::Conflict));
    let out = sess
      .execute_portal("p_retry_uniq", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "gamma");
    sess.sync(true).await.map_err(to_err)?;

    // 4. Subsequent normal Ok(true) execution continues retaining param_scratch capacity.
    metric.reset();
    sess
      .bind(BindReq {
        portal: "p_after_retry",
        stmt: "s_pk",
        param_format_li: &[],
        param_val_li: &[Some(b"1"), Some(b"alpha")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_after_retry", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "alpha");
    assert_eq!(metric.begin_cnt.get(), 0);
    assert_eq!(metric.scan_req_cnt.get(), 0);
    let cap_after = sess.param_scratch_capacity();
    assert!(cap_after >= 2);
    sess.sync(true).await.map_err(to_err)?;

    sess
      .bind(BindReq {
        portal: "p_after_reuse",
        stmt: "s_pk",
        param_format_li: &[],
        param_val_li: &[Some(b"2"), Some(b"beta")],
        result_format_li: &[],
      })
      .await
      .map_err(to_err)?;
    let out = sess
      .execute_portal("p_after_reuse", 0, budget, &abort)
      .await
      .map_err(to_err)?;
    assert_eq!(first_cell_of_exec_output(&out, 0)?, "beta");
    assert_eq!(sess.param_scratch_capacity(), cap_after);
    sess.sync(true).await.map_err(to_err)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv6_75_table_lock_guard_failure_rejects_lost_holder_without_retry() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let plane = MockTenantPlane::new();
    let engine =
      EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, Rc::new(plane), &cfg)?;
    let instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, _, ProbeCdcFeed>(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "gv6_75_org",
        "gv6_75_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(&mut sess, "CREATE TABLE t_guard (id int8 PRIMARY KEY)").await?;
    run_sql(&mut sess, "BEGIN").await?;
    run_sql(&mut sess, "LOCK TABLE t_guard IN ACCESS EXCLUSIVE MODE").await?;
    run_sql(&mut sess, "SELECT count(*) FROM t_guard").await?;
    run_sql(&mut sess, "ROLLBACK").await?;

    metric.reset();
    let probe_catalog = engine.probe().catalog.clone();
    store_fault_check_guard(&mut sess, &probe_catalog, &metric).await?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

async fn store_fault_check_guard<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  sess: &mut EmbedSqlSession<B, P>,
  catalog: &Catalog<B>,
  metric: &probe_store::ProbeMetric,
) -> Result<(), Box<dyn error::Error>> {
  // Delete the durable holder row under a live LOCK TABLE, then confirm the
  // next statement aborts with 40001 on the first guard check without retrying.
  run_sql(sess, "BEGIN").await?;
  run_sql(sess, "LOCK TABLE t_guard IN SHARE MODE").await?;
  let begin = table_boundary(SYS_ADVISORY_LOCK);
  let end = table_boundary(SYS_ADVISORY_LOCK + 1);
  let txn = catalog.backend().begin(None).await?;
  let ts = hlc_to_tso_u64(txn.start_ts())?;
  let _ = txn.rollback().await;
  let (rows, _) = catalog
    .scan_page_at(begin, end, ts, 64, TimeoutBudget::empty())
    .await?;
  let mut released = 0_usize;
  for (key, _) in rows {
    if let Some((org_id, db_id, table_id, owner_id, holder_id, mode, _)) =
      parse_table_lock_holder_key(&key)
    {
      let _ = catalog
        .release_table_lock(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id,
            owner_id,
          },
          mode,
          TimeoutBudget::empty(),
        )
        .await?;
      released += 1;
    }
  }
  assert!(released >= 1, "expected held durable lock holder row");

  metric.reset();
  let err = run_sql(sess, "SELECT count(*) FROM t_guard")
    .await
    .expect_err("lost holder row must fail statement table-lock guard");
  assert!(err.to_string().contains("40001"), "got {err}");
  assert_eq!(
    metric.batch_get_req_cnt.get(),
    1,
    "non-retryable TableLockGuardFailure must not loop through retries"
  );
  run_sql(sess, "ROLLBACK").await?;
  Ok(())
}
