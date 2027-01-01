//! Regression tests for Wave-2 PG simple-query single-parse / weak-lock bypass
//! and `ORDER BY pk [ASC|DESC] [LIMIT k]` routing into `ro_point` & `simple_stream`.

use core::mem::size_of_val;
use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::db_key;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SimpleStreamStart, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_err(diag: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", diag.message, diag.sqlstate).into()
}

fn map_pg<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

async fn run_stream_rows<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let start = session
    .execute_simple_stream(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag_err)?;
  let SimpleStreamStart::Buffered(out_li) = start else {
    return Err("expected Buffered output".into());
  };
  let Some(last) = out_li.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut rows = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      rows.push(
        row
          .iter()
          .map(|cell| {
            cell
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
              .unwrap_or_else(|| String::from("NULL"))
          })
          .collect(),
      );
    }
  }
  Ok(rows)
}

async fn run_explain<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_stream_rows(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

async fn run_simple_tag<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let start = session
    .execute_simple_stream(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag_err)?;
  let SimpleStreamStart::Buffered(out_li) = start else {
    return Err("expected Buffered output".into());
  };
  match out_li.into_iter().last() {
    Some(ExecOutput::Command { cmd_tag }) => Ok(cmd_tag.into_owned()),
    Some(ExecOutput::RowSet(batch)) => Ok(batch.cmd_tag.into_owned()),
    _ => Ok(String::new()),
  }
}

async fn setup_probe_session(
  org_name: &str,
  db_name: &str,
) -> Result<
  (
    MockKvCluster,
    AnyDbConfig,
    Rc<EngineCtx<ProbeStore, MockTenantPlane>>,
    Rc<ProbeMetric>,
    EmbedSqlSession<ProbeStore, MockTenantPlane>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default().validate()?;
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
  let (kv, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = MockTenantPlane::new();
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    kv,
    keyspace,
    Rc::new(plane),
    cfg.as_inner(),
  )?);
  engine.publish_node_lease(TimeoutBudget::empty()).await?;
  let (org, db, role) = engine
    .seed(org_name, db_name, "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((cluster, cfg.as_inner().clone(), engine, metric, session))
}

#[test]
fn simple_single_parse_weak_lock_skip_and_fallback_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_cluster, _cfg, _engine, metric, mut sess) =
      setup_probe_session("wave2_simple_org", "wave2_simple_db").await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    // Future size hard constraint (`<= 4096` bytes).
    {
      let f1 = sess.execute_simple_stream("SELECT 1", budget, &abort);
      assert!(size_of_val(&f1) <= 4096);
    }
    {
      let f2 = sess.execute_simple_stream_flat("SELECT 1", budget, &abort);
      assert!(size_of_val(&f2) <= 4096);
    }

    run_simple_tag(
      &mut sess,
      "CREATE TABLE items (id BIGINT PRIMARY KEY, v TEXT NOT NULL)",
    )
    .await?;
    assert_eq!(
      run_simple_tag(
        &mut sess,
        "INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')"
      )
      .await?,
      "INSERT 0 3"
    );
    assert_eq!(
      run_simple_tag(&mut sess, "UPDATE items SET v = 'a1' WHERE id = 1").await?,
      "UPDATE 1"
    );

    // Warm schema fence + plan cache once.
    assert_eq!(
      run_stream_rows(&mut sess, "SELECT v FROM items WHERE id = 1").await?,
      vec![vec![String::from("a1")]]
    );

    // Steady-state single-statement simple PK point select must skip txns, scans,
    // table lock rows, and SYS_META_OBJ gets.
    metric.reset();
    for id in [1, 2, 3, 1] {
      let rows =
        run_stream_rows(&mut sess, &format!("SELECT v FROM items WHERE id = {id}")).await?;
      assert_eq!(rows.len(), 1);
    }
    assert_eq!(metric.begin_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    assert_eq!(metric.lock_get_cnt.get(), 0);
    assert_eq!(metric.lock_scan_cnt.get(), 0);
    assert_eq!(metric.meta_obj_get_cnt.get(), 0);
    assert_eq!(
      *metric.get_read_ts_li.borrow(),
      vec![(1, None), (1, None), (1, None), (1, None)]
    );

    // Single-statement GUC, transaction control, syntax error (42601), FailedTransaction (25P02),
    // and multi-statement execution remain intact.
    assert_eq!(
      run_simple_tag(&mut sess, "SET TimeZone = 'UTC'").await?,
      "SET"
    );
    assert_eq!(
      run_stream_rows(&mut sess, "SHOW TimeZone").await?,
      vec![vec![String::from("UTC")]]
    );

    let syntax_err = sess
      .execute_simple_stream("SELECT FROM", budget, &abort)
      .await
      .err()
      .ok_or("expected 42601 syntax error")?;
    assert_eq!(syntax_err.sqlstate, "42601");

    assert_eq!(run_simple_tag(&mut sess, "BEGIN").await?, "BEGIN");
    let _ = sess
      .execute_simple_stream("SELECT FROM", budget, &abort)
      .await;
    let failed_err = sess
      .execute_simple_stream("SELECT 1", budget, &abort)
      .await
      .err()
      .ok_or("expected 25P02 in failed txn")?;
    assert_eq!(failed_err.sqlstate, "25P02");
    assert_eq!(run_simple_tag(&mut sess, "ROLLBACK").await?, "ROLLBACK");

    let multi = map_pg(
      sess
        .execute_simple(
          "SELECT v FROM items WHERE id = 1; SELECT v FROM items WHERE id = 2",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(multi.len(), 2);

    // Trailing comment after semicolon must remain a single statement with no extra Command output.
    let trailing_comment = map_pg(
      sess
        .execute_simple_stream("SELECT 1; -- trailing", budget, &abort)
        .await,
    )?;
    match trailing_comment {
      SimpleStreamStart::Buffered(out_li) => {
        assert_eq!(out_li.len(), 1);
        match &out_li[0] {
          ExecOutput::RowSet(batch) => {
            assert_eq!(batch.row_li.len(), 1);
            assert_eq!(batch.row_li[0][0], Some(&b"1"[..]));
          }
          other => return Err(format!("expected RowSet, got {other:?}").into()),
        }
      }
      SimpleStreamStart::Streaming { .. } => {
        return Err("expected Buffered output for trailing comment query".into());
      }
    }

    // Comment-only fragment between statements must be skipped without producing a blank Command.
    let mid_comment = map_pg(
      sess
        .execute_simple_stream("SELECT 1; /* c */ ; SELECT 2", budget, &abort)
        .await,
    )?;
    match mid_comment {
      SimpleStreamStart::Buffered(out_li) => {
        assert_eq!(out_li.len(), 2);
        for (idx, expected) in [&b"1"[..], &b"2"[..]].into_iter().enumerate() {
          match &out_li[idx] {
            ExecOutput::RowSet(batch) => {
              assert_eq!(batch.row_li.len(), 1);
              assert_eq!(batch.row_li[0][0], Some(expected));
            }
            other => return Err(format!("expected RowSet[{idx}], got {other:?}").into()),
          }
        }
      }
      SimpleStreamStart::Streaming { .. } => {
        return Err("expected Buffered output for multi-statement with comment".into());
      }
    }

    // Comment-only input must resolve to a single empty command without syntax error.
    for comment_sql in ["-- only comment", "/* only block */ ; -- line"] {
      let only_comment = map_pg(
        sess
          .execute_simple_stream(comment_sql, budget, &abort)
          .await,
      )?;
      match only_comment {
        SimpleStreamStart::Buffered(out_li) => {
          assert_eq!(out_li.len(), 1);
          match &out_li[0] {
            ExecOutput::Command { cmd_tag } => assert!(cmd_tag.is_empty()),
            other => return Err(format!("expected empty Command, got {other:?}").into()),
          }
        }
        SimpleStreamStart::Streaming { .. } => {
          return Err("expected Buffered output for comment-only query".into());
        }
      }
    }

    // Syntax-error fragments and unterminated block comments must not be dropped as trivia and must error 42601.
    for bad_sql in [
      "/* unterminated",
      "SELECT /* unterminated",
      "SELECT 1; /* unterminated",
      "SELECT 1; SELECT 'unterminated",
      "SELECT 1; SELECT /* unterminated",
    ] {
      let syntax_err = sess
        .execute_simple_stream(bad_sql, budget, &abort)
        .await
        .err()
        .ok_or_else(|| format!("expected 42601 for `{bad_sql}`"))?;
      assert_eq!(syntax_err.sqlstate, "42601");
    }

    Ok(())
  }))
}

#[test]
fn order_by_pk_limit_ro_point_positive_and_negative_cases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_cluster, cfg, _engine, metric, mut sess) =
      setup_probe_session("wave2_sort_org", "wave2_sort_db").await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    for ddl in [
      "CREATE TABLE t_int (id BIGINT PRIMARY KEY, email TEXT NOT NULL, v TEXT NOT NULL)",
      "CREATE UNIQUE INDEX idx_t_int_email ON t_int (email)",
      "INSERT INTO t_int VALUES (1, 'a@x', 'v1'), (2, 'b@x', 'v2'), (3, 'c@x', 'v3'), (4, 'd@x', 'v4')",
      "CREATE TABLE t_comp (k1 INT NOT NULL, k2 INT NOT NULL, v TEXT NOT NULL, PRIMARY KEY (k1, k2))",
      "INSERT INTO t_comp VALUES (1, 10, 'c11'), (1, 20, 'c12'), (2, 10, 'c21'), (2, 20, 'c22')",
      "CREATE TABLE t_txt (k TEXT PRIMARY KEY, v INT NOT NULL)",
      "INSERT INTO t_txt VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)",
    ] {
      run_simple_tag(&mut sess, ddl).await?;
    }

    // Warm schema proofs & plan caches.
    let _ = run_stream_rows(
      &mut sess,
      "SELECT id, v FROM t_int WHERE id IN (4, 1, 3, 2) ORDER BY id ASC LIMIT 2",
    )
    .await?;
    let _ = run_stream_rows(
      &mut sess,
      "SELECT v FROM t_int WHERE id IN (1, 2, 3, 4) ORDER BY id DESC LIMIT 2",
    )
    .await?;
    let _ = run_stream_rows(
      &mut sess,
      "SELECT id FROM t_int WHERE id IN (3, 1, 2) ORDER BY id DESC",
    )
    .await?;
    let _ = run_stream_rows(
      &mut sess,
      "SELECT k, v FROM t_txt WHERE k IN ('b', 'd', 'a', 'c') ORDER BY k DESC LIMIT 2",
    )
    .await?;

    // 1. Positive: `ORDER BY pk ASC LIMIT k`, `ORDER BY pk DESC LIMIT k` (PK absent from output),
    // `ORDER BY pk DESC` (without LIMIT), and binary-collation TEXT PK all hit zero-TSO `ro_point`.
    metric.reset();
    let asc_lim = run_stream_rows(
      &mut sess,
      "SELECT id, v FROM t_int WHERE id IN (4, 1, 3, 2) ORDER BY id ASC LIMIT 2",
    )
    .await?;
    assert_eq!(
      asc_lim,
      vec![
        vec![String::from("1"), String::from("v1")],
        vec![String::from("2"), String::from("v2")],
      ]
    );
    let desc_lim_proj = run_stream_rows(
      &mut sess,
      "SELECT v FROM t_int WHERE id IN (1, 2, 3, 4) ORDER BY id DESC LIMIT 2",
    )
    .await?;
    assert_eq!(
      desc_lim_proj,
      vec![vec![String::from("v4")], vec![String::from("v3")]]
    );
    let desc_all = run_stream_rows(
      &mut sess,
      "SELECT id FROM t_int WHERE id IN (3, 1, 2) ORDER BY id DESC",
    )
    .await?;
    assert_eq!(
      desc_all,
      vec![
        vec![String::from("3")],
        vec![String::from("2")],
        vec![String::from("1")],
      ]
    );
    let txt_desc = run_stream_rows(
      &mut sess,
      "SELECT k, v FROM t_txt WHERE k IN ('b', 'd', 'a', 'c') ORDER BY k DESC LIMIT 2",
    )
    .await?;
    assert_eq!(
      txt_desc,
      vec![
        vec![String::from("d"), String::from("4")],
        vec![String::from("c"), String::from("3")],
      ]
    );
    assert_eq!(metric.begin_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    assert_eq!(metric.lock_get_cnt.get(), 0);

    // 2. Positive (Extended protocol): `ORDER BY pk DESC LIMIT k` hits `ro_point` in `execute_portal`.
    map_pg(
      sess
        .parse(
          "ext_sort",
          "SELECT v FROM t_int WHERE id IN ($1, $2, $3) ORDER BY id DESC LIMIT 2",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    let text_fmt = [FormatCode::Text];
    let p_warm: [Option<&[u8]>; 3] = [Some(b"1"), Some(b"3"), Some(b"2")];
    map_pg(
      sess
        .bind(BindReq {
          portal: "pw",
          stmt: "ext_sort",
          param_format_li: &text_fmt,
          param_val_li: &p_warm,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let _ = map_pg(sess.execute_portal("pw", 0, budget, &abort).await)?;
    map_pg(sess.sync(true).await)?;

    metric.reset();
    map_pg(
      sess
        .bind(BindReq {
          portal: "p1",
          stmt: "ext_sort",
          param_format_li: &text_fmt,
          param_val_li: &p_warm,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let ext_rows: Vec<Vec<Option<Vec<u8>>>> = {
      let ext_out = map_pg(sess.execute_portal("p1", 0, budget, &abort).await)?;
      let ExecOutput::RowSet(batch) = ext_out else {
        return Err("expected RowSet for extended sort query".into());
      };
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(|b| b.to_vec())).collect())
        .collect()
    };
    map_pg(sess.sync(true).await)?;
    assert_eq!(ext_rows.len(), 2);
    assert_eq!(ext_rows[0][0].as_deref(), Some(&b"v3"[..]));
    assert_eq!(ext_rows[1][0].as_deref(), Some(&b"v2"[..]));
    assert_eq!(metric.begin_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);

    // 3. Negative: secondary unique index, mixed sort directions, and non-default NULLS order
    // must NOT enter PointGet / BatchPointGet fast path, yet must produce exact SQL results.
    let uq_explain = run_explain(
      &mut sess,
      "EXPLAIN SELECT id FROM t_int WHERE email IN ('a@x', 'b@x') ORDER BY email DESC LIMIT 1",
    )
    .await?;
    assert!(!uq_explain.contains("PointGet"), "got:\n{uq_explain}");
    let uq_pk_explain = run_explain(
      &mut sess,
      "EXPLAIN SELECT id FROM t_int WHERE email IN ('a@x', 'b@x') ORDER BY id DESC LIMIT 1",
    )
    .await?;
    assert!(!uq_pk_explain.contains("PointGet"), "got:\n{uq_pk_explain}");
    assert_eq!(
      run_stream_rows(
        &mut sess,
        "SELECT id FROM t_int WHERE email IN ('a@x', 'b@x') ORDER BY email DESC LIMIT 1",
      )
      .await?,
      vec![vec![String::from("2")]]
    );

    let mixed_explain = run_explain(
      &mut sess,
      "EXPLAIN SELECT v FROM t_comp WHERE k1 IN (1, 2) AND k2 IN (10, 20) ORDER BY k1 ASC, k2 DESC",
    )
    .await?;
    assert!(!mixed_explain.contains("PointGet"), "got:\n{mixed_explain}");
    assert_eq!(
      run_stream_rows(
        &mut sess,
        "SELECT v FROM t_comp WHERE k1 IN (1, 2) AND k2 IN (10, 20) ORDER BY k1 ASC, k2 DESC",
      )
      .await?,
      vec![
        vec![String::from("c12")],
        vec![String::from("c11")],
        vec![String::from("c22")],
        vec![String::from("c21")],
      ]
    );

    let nulls_first_explain = run_explain(
      &mut sess,
      "EXPLAIN SELECT id FROM t_int WHERE id IN (1, 2) ORDER BY id ASC NULLS FIRST LIMIT 1",
    )
    .await?;
    assert!(
      !nulls_first_explain.contains("PointGet"),
      "got:\n{nulls_first_explain}"
    );
    let nulls_last_explain = run_explain(
      &mut sess,
      "EXPLAIN SELECT id FROM t_int WHERE id IN (1, 2) ORDER BY id DESC NULLS LAST LIMIT 1",
    )
    .await?;
    assert!(
      !nulls_last_explain.contains("PointGet"),
      "got:\n{nulls_last_explain}"
    );

    // 4. Negative: non-binary database collation (`en_US.utf8`) must keep TEXT PK
    // `ORDER BY k LIMIT` off the binary `PointKeySet::sort` fast path.
    let cluster2 = MockKvCluster::new();
    let keyspace2 = support::resolve_keyspace(&cluster2, &cfg)?;
    let plane2 = Rc::new(MockTenantPlane::new());
    let (kv_seed, _m_seed) = ProbeStore::new(cluster2.scoped(keyspace2.clone()));
    let seed_engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      kv_seed,
      keyspace2.clone(),
      Rc::clone(&plane2),
      &cfg,
    )?);
    let (org2, mut db2, role2) = seed_engine
      .seed("wave2_coll_org", "wave2_coll_db", "alice", TimeoutCeiling::default())
      .await?;
    db2.collate = LocalHipStr::from("en_US.utf8");
    seed_engine
      .probe()
      .kv
      .put_raw_li(&[(db_key(org2.tenant_id, db2.db_id.get()), db2.encode()?)], budget)
      .await?;
    drop(seed_engine);

    let (kv_coll, metric_coll) = ProbeStore::new(cluster2.scoped(keyspace2.clone()));
    let engine_coll = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      kv_coll,
      keyspace2,
      plane2,
      &cfg,
    )?);
    engine_coll.publish_node_lease(budget).await?;
    let auth_coll = try_auth_lookup(org2, db2, role2)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess_coll = EmbedSqlSession::new(engine_coll, auth_coll);
    run_simple_tag(&mut sess_coll, "CREATE TABLE t_coll (k TEXT PRIMARY KEY, v INT)").await?;
    run_simple_tag(&mut sess_coll, "INSERT INTO t_coll VALUES ('a', 1), ('b', 2)").await?;
    let coll_explain = run_explain(
      &mut sess_coll,
      "EXPLAIN SELECT k FROM t_coll WHERE k IN ('a', 'b') ORDER BY k DESC LIMIT 1",
    )
    .await?;
    assert!(
      !coll_explain.contains("PointGet"),
      "non-binary collation must bypass PointGet sort fast path, got:\n{coll_explain}"
    );
    metric_coll.reset();
    let coll_rows = run_stream_rows(
      &mut sess_coll,
      "SELECT k FROM t_coll WHERE k IN ('a', 'b') ORDER BY k DESC LIMIT 1",
    )
    .await?;
    assert_eq!(coll_rows, vec![vec![String::from("b")]]);
    assert!(metric_coll.begin_cnt.get() > 0);

    Ok(())
  }))
}
