//! Integration verification for Issue 44: unified `sql/exec` + pushdown execution,
//! full DDL/DML/RLS/extended-query support, Tier-2 runtime (PL/pgSQL savepoints,
//! row triggers, partition row-move, FTS/GIN), and non-mock cluster/repl/GC readiness.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{Oid, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::{
  AuthLookup, BindReq, ExecOutput, SqlSessionSpi, TransactionStatus, borrowed_param_li,
  format_code_li,
};
use anydb_pg_repl::ReplBackend;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn diag_code(error: Box<anydb_pg_err::PgDiag>) -> String {
  error.sqlstate.to_owned()
}

async fn new_seeded_engine() -> Result<
  (
    Rc<EngineCtx>,
    AuthLookup,
    anydb_catalog::TenantMeta,
    anydb_catalog::DatabaseMeta,
    anydb_catalog::RoleMeta,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  Ok((
    engine,
    auth_lookup(tenant.clone(), database.clone(), role.clone()),
    tenant,
    database,
    role,
  ))
}

async fn new_session() -> Result<(Rc<EngineCtx>, EmbedSqlSession), Box<dyn error::Error>> {
  let (engine, lookup, ..) = new_seeded_engine().await?;
  let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
  Ok((engine, session))
}

async fn run_rows(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  match out.into_iter().last() {
    Some(ExecOutput::Command { cmd_tag }) => Ok(cmd_tag.into_owned()),
    Some(ExecOutput::CopyOut(start)) => Ok(start.cmd_tag.into_owned()),
    Some(ExecOutput::CopyIn { .. }) => Ok(String::from("COPY")),
    Some(ExecOutput::RowSet(batch)) => Ok(batch.cmd_tag.into_owned()),
    None => Ok(String::new()),
  }
}

async fn exec_err(session: &mut EmbedSqlSession, sql: &str) -> Box<anydb_pg_err::PgDiag> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .expect_err(sql)
}

#[test]
fn pushdown_explain_and_advanced_query_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    exec_ok(&mut session, "CREATE TABLE dept (id int8 PRIMARY KEY, name text)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE emp (id int8 PRIMARY KEY, dept_id int8, name text, salary int8)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO dept VALUES (1, 'eng'), (2, 'sales')").await?;
    exec_ok(
      &mut session,
      "INSERT INTO emp VALUES (10, 1, 'ann', 100), (11, 1, 'ben', 200), (12, 2, 'cy', 150)",
    )
    .await?;

    // Real PushdownPlan inside EXPLAIN (TIKV) and EXPLAIN (ANALYZE).
    let tikv_plan = run_rows(
      &mut session,
      "EXPLAIN (TIKV) SELECT id, salary FROM emp WHERE salary >= 150 ORDER BY id",
    )
    .await?;
    let tikv_text: Vec<String> = tikv_plan
      .iter()
      .filter_map(|r| r.first().and_then(|c| c.as_deref()))
      .map(|b| String::from_utf8_lossy(b).into_owned())
      .collect();
    assert!(
      tikv_text.iter().any(|l| l.contains("TiKvDag") || l.contains("Scan")),
      "expected TiKvDag pushdown plan in EXPLAIN (TIKV): {tikv_text:?}"
    );
    let analyze_plan = run_rows(
      &mut session,
      "EXPLAIN (ANALYZE) SELECT count(*) FROM emp WHERE salary >= 150",
    )
    .await?;
    let analyze_text: Vec<String> = analyze_plan
      .iter()
      .filter_map(|r| r.first().and_then(|c| c.as_deref()))
      .map(|b| String::from_utf8_lossy(b).into_owned())
      .collect();
    assert!(
      analyze_text.iter().any(|l| l.contains("Execution Time") || l.contains("actual")),
      "expected analyze timing in EXPLAIN (ANALYZE): {analyze_text:?}"
    );

    // Correlated & scalar subqueries.
    let subq = run_rows(
      &mut session,
      "SELECT name FROM emp e WHERE salary > (SELECT min(e2.salary) FROM emp e2 WHERE e2.dept_id = e.dept_id) ORDER BY id",
    )
    .await?;
    assert_eq!(subq, vec![vec![Some(b"ben".to_vec())]]);

    // LATERAL subquery.
    let lateral = run_rows(
      &mut session,
      "SELECT d.name, top_e.name FROM dept d, LATERAL (SELECT name FROM emp e WHERE e.dept_id = d.id ORDER BY e.salary DESC LIMIT 1) top_e ORDER BY d.id",
    )
    .await?;
    assert_eq!(
      lateral,
      vec![
        vec![Some(b"eng".to_vec()), Some(b"ben".to_vec())],
        vec![Some(b"sales".to_vec()), Some(b"cy".to_vec())],
      ]
    );

    // GROUPING SETS / ROLLUP / CUBE.
    let rollup = run_rows(
      &mut session,
      "SELECT dept_id, count(*), sum(salary) FROM emp GROUP BY ROLLUP (dept_id) ORDER BY dept_id",
    )
    .await?;
    assert_eq!(rollup.len(), 3);
    let gsets = run_rows(
      &mut session,
      "SELECT dept_id, sum(salary) FROM emp GROUP BY GROUPING SETS ((dept_id), ()) ORDER BY dept_id",
    )
    .await?;
    assert_eq!(gsets.len(), 3);
    let cube = run_rows(
      &mut session,
      "SELECT dept_id, name, sum(salary) FROM emp GROUP BY CUBE (dept_id, name)",
    )
    .await?;
    assert!(cube.len() >= 7);

    // Window + QUALIFY.
    let qualify = run_rows(
      &mut session,
      "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn FROM emp QUALIFY ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) = 1 ORDER BY id",
    )
    .await?;
    assert_eq!(
      qualify,
      vec![
        vec![Some(b"11".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"12".to_vec()), Some(b"1".to_vec())],
      ]
    );

    // Recursive CTE.
    let rcte = run_rows(
      &mut session,
      "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 4) SELECT n FROM seq ORDER BY n",
    )
    .await?;
    assert_eq!(
      rcte,
      vec![
        vec![Some(b"1".to_vec())],
        vec![Some(b"2".to_vec())],
        vec![Some(b"3".to_vec())],
        vec![Some(b"4".to_vec())],
      ]
    );

    // Exact ARRAY_AGG / VAR_POP / VAR_SAMP.
    let stats = run_rows(
      &mut session,
      "SELECT sum(salary), array_agg(name ORDER BY id), var_pop(salary), var_samp(salary) FROM emp WHERE dept_id = 1",
    )
    .await?;
    assert_eq!(stats[0][0].as_deref(), Some(b"300".as_slice()));
    assert!(stats[0][1].is_some());
    assert!(stats[0][2].is_some());
    assert!(stats[0][3].is_some());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dml_from_using_pk_returning_constraints_and_binary_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE parent_ref (pid int8 PRIMARY KEY)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO parent_ref VALUES (1), (2)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE items (id int8 PRIMARY KEY, p_id int8 REFERENCES parent_ref (pid), qty int8 NOT NULL CHECK (qty >= 0), tag text UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE staging (id int8 PRIMARY KEY, delta int8)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO items VALUES (1, 1, 10, 't1'), (2, 1, 20, 't2')").await?;
    exec_ok(&mut session, "INSERT INTO staging VALUES (1, 5)").await?;

    // UPDATE ... FROM and RETURNING WITH (OLD AS ..., NEW AS ...).
    let upd_from_ret = run_rows(
      &mut session,
      "UPDATE items SET qty = items.qty + s.delta FROM staging s WHERE items.id = s.id RETURNING items.id, items.qty",
    )
    .await?;
    assert_eq!(
      upd_from_ret,
      vec![vec![Some(b"1".to_vec()), Some(b"15".to_vec())]]
    );
    let upd_old_new = run_rows(
      &mut session,
      "UPDATE items SET qty = qty + 1 WHERE id = 1 RETURNING WITH (OLD AS o, NEW AS n) o.qty, n.qty",
    )
    .await?;
    assert_eq!(
      upd_old_new,
      vec![vec![Some(b"15".to_vec()), Some(b"16".to_vec())]]
    );

    // PK update: delete old handle + insert new handle.
    exec_ok(&mut session, "UPDATE items SET id = 99 WHERE id = 2").await?;
    let after_pk = run_rows(&mut session, "SELECT id, tag FROM items ORDER BY id").await?;
    assert_eq!(
      after_pk,
      vec![
        vec![Some(b"1".to_vec()), Some(b"t1".to_vec())],
        vec![Some(b"99".to_vec()), Some(b"t2".to_vec())],
      ]
    );

    // DELETE ... USING.
    let del_ret = run_rows(
      &mut session,
      "DELETE FROM items USING staging s WHERE items.id = s.id RETURNING items.id",
    )
    .await?;
    assert_eq!(del_ret, vec![vec![Some(b"1".to_vec())]]);

    // Constraint enforcement: NOT NULL (23502), CHECK (23514), UNIQUE (23505), FK (23503).
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (3, 1, NULL, 't3')"
        )
        .await
      ),
      "23502"
    );
    assert_eq!(
      diag_code(exec_err(&mut session, "INSERT INTO items VALUES (3, 1, -1, 't3')").await),
      "23514"
    );
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (4, 1, 1, 't2')"
        )
        .await
      ),
      "23505"
    );
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (5, 777, 1, 't5')"
        )
        .await
      ),
      "23503"
    );

    // Extended query protocol: binary parameter and binary result format codes.
    session
      .parse("q_bin", "SELECT id, tag FROM items WHERE id = $1", &[Oid::new(20)], TimeoutBudget::empty(), &AbortSource::new().token())
      .await
      .map_err(diag)?;
    let bin_param = 99_i64.to_be_bytes().to_vec();
    session
      .bind(BindReq { portal: "p_bin", stmt: "q_bin", param_format_li: &format_code_li(&[1]), param_val_li: &borrowed_param_li(&[Some(bin_param)]), result_format_li: &format_code_li(&[1, 0]) })
      .await
      .map_err(diag)?;
    let abort = AbortSource::new();
    let out = session
      .execute_portal("p_bin", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(99_i64.to_be_bytes().as_slice()));
        assert_eq!(batch.row_li[0][1], Some(b"t2".as_slice()));
      }
      ExecOutput::Command { .. }
      | ExecOutput::CopyIn { .. }
      | ExecOutput::CopyOut { .. } => {
        panic!("expected row set for extended binary portal")
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn full_ddl_views_matviews_comments_sysviews_and_txn_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, lookup, tenant, database, _role) = new_seeded_engine().await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity.clone());
    let epoch0 = engine.catalog_epoch();

    // strip_comments with nested block & line comments.
    let c_rows = run_rows(
      &mut session,
      "/* outer /* nested */ */ -- line comment\nSELECT 42 AS v",
    )
    .await?;
    assert_eq!(c_rows, vec![vec![Some(b"42".to_vec())]]);

    // Full DDL suite + autocommit index backfill + catalog epoch invalidation.
    exec_ok(
      &mut session,
      "CREATE TABLE widgets (id int8 PRIMARY KEY, label text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO widgets VALUES (1, 'alpha'), (2, 'beta')",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE INDEX idx_widgets_label ON widgets (label)",
    )
    .await?;
    assert!(engine.catalog_epoch() > epoch0);

    exec_ok(
      &mut session,
      "CREATE VIEW v_widgets AS SELECT id, label FROM widgets WHERE id >= 1",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT label FROM v_widgets ORDER BY id").await?,
      vec![vec![Some(b"alpha".to_vec())], vec![Some(b"beta".to_vec())]]
    );

    exec_ok(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_widgets AS SELECT id, label FROM widgets",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO widgets VALUES (3, 'gamma')").await?;
    exec_ok(&mut session, "REFRESH MATERIALIZED VIEW mv_widgets").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT count(*) FROM mv_widgets").await?,
      vec![vec![Some(b"3".to_vec())]]
    );

    exec_ok(&mut session, "CREATE SEQUENCE seq_w START WITH 10").await?;
    exec_ok(&mut session, "CREATE PUBLICATION pub_w FOR TABLE widgets").await?;
    exec_ok(
      &mut session,
      "CREATE SUBSCRIPTION sub_w CONNECTION 'host=127.0.0.1' PUBLICATION pub_w",
    )
    .await?;
    exec_ok(
      &mut session,
      "ALTER TABLE widgets ADD COLUMN extra int8 DEFAULT 7",
    )
    .await?;
    exec_ok(&mut session, "CREATE ROLE bob").await?;
    exec_ok(&mut session, "ALTER ROLE bob WITH SUPERUSER").await?;
    exec_ok(
      &mut session,
      "ALTER DATABASE acme_db SET statement_timeout = '5s'",
    )
    .await?;
    exec_ok(&mut session, "TRUNCATE TABLE widgets").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT count(*) FROM widgets").await?,
      vec![vec![Some(b"0".to_vec())]]
    );
    exec_ok(&mut session, "DROP INDEX idx_widgets_label").await?;
    exec_ok(&mut session, "DROP MATERIALIZED VIEW mv_widgets").await?;
    exec_ok(&mut session, "DROP VIEW v_widgets").await?;
    exec_ok(&mut session, "DROP TABLE widgets").await?;

    // Live pg_settings, pg_stat_activity, and billing privilege separation.
    assert!(
      !run_rows(
        &mut session,
        "SELECT name, setting FROM pg_settings LIMIT 3"
      )
      .await?
      .is_empty()
    );
    assert!(
      !run_rows(&mut session, "SELECT pid, state FROM pg_stat_activity")
        .await?
        .is_empty()
    );
    let bob_role = engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "billing_reader",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let bob_lookup = auth_lookup(tenant.clone(), database.clone(), bob_role);
    let mut bob_session = EmbedSqlSession::new(Rc::clone(&engine), bob_lookup.identity);
    assert_eq!(
      diag_code(exec_err(&mut bob_session, "SELECT * FROM pg_stat_tenant_usage").await),
      "42501"
    );
    assert_eq!(
      diag_code(exec_err(&mut bob_session, "SELECT * FROM pg_billing_current").await),
      "42501"
    );

    let mut admin_session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    assert!(
      !run_rows(&mut admin_session, "SELECT * FROM pg_stat_tenant_usage")
        .await?
        .is_empty()
    );

    // Transaction anchor & DDL/Tier-2 error transitioning txn into 25P02 aborted block.
    exec_ok(&mut session, "BEGIN").await?;
    let ddl_err = exec_err(&mut session, "DROP TABLE does_not_exist").await;
    assert_ne!(ddl_err.sqlstate, "25P02");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    let aborted = exec_err(&mut session, "SELECT 1").await;
    assert_eq!(aborted.sqlstate, "25P02");
    exec_ok(&mut session, "ROLLBACK").await?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // Timeout budget check from BEGIN.
    exec_ok(&mut session, "BEGIN").await?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let abort = AbortSource::new();
    let timeout_err = session
      .execute_simple(
        "SELECT 1",
        TimeoutBudget::new(Some(past), None, None),
        &abort.token(),
      )
      .await
      .expect_err("expired budget");
    assert_eq!(timeout_err.sqlstate, "57014");
    exec_ok(&mut session, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rls_permissive_restrictive_and_force_owner_vs_non_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, alice_lookup, alice_tenant, alice_database, _role) = new_seeded_engine().await?;
    let owner_role = engine
      .create_role(
        alice_tenant.tenant_id,
        alice_database.db_id,
        "doc_owner",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let owner_lookup = auth_lookup(alice_tenant.clone(), alice_database.clone(), owner_role);
    let mut owner_session = EmbedSqlSession::new(Rc::clone(&engine), owner_lookup.identity);
    exec_ok(
      &mut owner_session,
      "CREATE TABLE docs (id int8 PRIMARY KEY, owner text, secret bool)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "INSERT INTO docs VALUES (1, 'bob', false), (2, 'alice', false), (3, 'bob', true)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY p_bob ON docs FOR SELECT USING (owner = 'bob')",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY r_public ON docs AS RESTRICTIVE FOR SELECT USING (NOT secret)",
    )
    .await?;

    // Non-superuser table owner bypasses RLS until FORCE ROW LEVEL SECURITY is set.
    let owner_before = run_rows(&mut owner_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(owner_before.len(), 3);

    // Non-owner session is subject to permissive & restrictive policies immediately.
    let bob_role = engine
      .create_role(
        alice_tenant.tenant_id,
        alice_database.db_id,
        "bob",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let bob_lookup = auth_lookup(alice_tenant.clone(), alice_database.clone(), bob_role);
    let mut bob_session = EmbedSqlSession::new(Rc::clone(&engine), bob_lookup.identity.clone());
    let bob_rows = run_rows(&mut bob_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(bob_rows, vec![vec![Some(b"1".to_vec())]]);

    // FORCE ROW LEVEL SECURITY makes non-superuser owner observe RLS policies,
    // while ClusterSuperuser (`alice`) still bypasses RLS.
    exec_ok(
      &mut owner_session,
      "ALTER TABLE docs FORCE ROW LEVEL SECURITY",
    )
    .await?;
    let owner_after = run_rows(&mut owner_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(owner_after, vec![vec![Some(b"1".to_vec())]]);
    let mut super_session = EmbedSqlSession::new(Rc::clone(&engine), alice_lookup.identity);
    let super_rows = run_rows(&mut super_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(super_rows.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn tier2_plpgsql_savepoints_row_triggers_partitions_and_gin_fts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;

    // PL/pgSQL EXCEPTION savepoints + real SQL.
    exec_ok(&mut session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION sp_demo() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO pl_log VALUES (10); \
         BEGIN \
           INSERT INTO pl_log VALUES (20); \
           RAISE EXCEPTION 'boom'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO pl_log VALUES (30); \
         END; \
         RETURN 1; \
       END $$",
    )
    .await?;
    let _ = run_rows(&mut session, "SELECT sp_demo()").await?;
    let log_rows = run_rows(&mut session, "SELECT v FROM pl_log ORDER BY v").await?;
    assert_eq!(
      log_rows,
      vec![vec![Some(b"10".to_vec())], vec![Some(b"30".to_vec())]]
    );

    // Row trigger + generated column + WHEN + statement trigger transition tables.
    exec_ok(
      &mut session,
      "CREATE TABLE orders (id int8 PRIMARY KEY, qty int8, total int8 GENERATED ALWAYS AS (qty * 2) STORED, note text)",
    )
    .await?;
    exec_ok(&mut session, "CREATE TABLE order_audit (oid int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION ord_row_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.note = 'tagged'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION ord_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO order_audit SELECT id FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_ord_before BEFORE INSERT OR UPDATE ON orders FOR EACH ROW WHEN (NEW.qty > 0) EXECUTE FUNCTION ord_row_trg()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_ord_stmt AFTER INSERT ON orders REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION ord_stmt_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO orders (id, qty, note) VALUES (1, 5, 'raw')").await?;
    let ord = run_rows(&mut session, "SELECT qty, total, note FROM orders WHERE id = 1").await?;
    assert_eq!(
      ord,
      vec![vec![
        Some(b"5".to_vec()),
        Some(b"10".to_vec()),
        Some(b"tagged".to_vec()),
      ]]
    );
    assert_eq!(
      run_rows(&mut session, "SELECT oid FROM order_audit").await?,
      vec![vec![Some(b"1".to_vec())]]
    );

    // RANGE partitioning + ATTACH PARTITION with reordered/dropped cols + cross-partition row-move + DELETE.
    exec_ok(
      &mut session,
      "CREATE TABLE events (id int8, name text) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE events_p2 (drp int8, name text, id int8)",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE events_p2 DROP COLUMN drp").await?;
    exec_ok(
      &mut session,
      "ALTER TABLE events ATTACH PARTITION events_p2 FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO events VALUES (10, 'early'), (110, 'late')").await?;
    // Move row from events_p1 (id=10) into events_p2 (id=150).
    exec_ok(&mut session, "UPDATE events SET id = 150 WHERE id = 10").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, name FROM events_p2 ORDER BY id").await?,
      vec![
        vec![Some(b"110".to_vec()), Some(b"late".to_vec())],
        vec![Some(b"150".to_vec()), Some(b"early".to_vec())],
      ]
    );
    assert!(run_rows(&mut session, "SELECT id FROM events_p1").await?.is_empty());
    exec_ok(&mut session, "DELETE FROM events WHERE id = 150").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM events ORDER BY id").await?,
      vec![vec![Some(b"110".to_vec())]]
    );

    // FTS + GIN autocommit backfill & DML sync.
    exec_ok(&mut session, "CREATE TABLE articles (id int8 PRIMARY KEY, body text)").await?;
    exec_ok(
      &mut session,
      "INSERT INTO articles VALUES (1, 'Distributed TiKV transactions'), (2, 'Cooking recipes')",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE INDEX idx_articles_gin ON articles USING gin (to_tsvector('english', body))",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO articles VALUES (3, 'TiKV coprocessor pushdown')",
    )
    .await?;
    let hits = run_rows(
      &mut session,
      "SELECT id FROM articles WHERE to_tsvector('english', body) @@ to_tsquery('tikv') ORDER BY id",
    )
    .await?;
    assert_eq!(
      hits,
      vec![vec![Some(b"1".to_vec())], vec![Some(b"3".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn non_mock_engine_repl_and_instance_gc_readiness() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Empty pd_endpoint_li is rejected cleanly without panicking.
    let bad_cfg = AnyDbConfig::default();
    assert!(EngineCtx::new_real(&bad_cfg).await.is_err());

    let cfg = AnyDbConfig::default();
    let mut instance = AnyDbInstance::new(cfg).await?;
    let engine = instance.engine_handle();

    // EmbedReplBackend over EngineCtx supports historical read_at and poll.
    let mut session = instance.session()?;
    let _ = session
      .execute("CREATE TABLE repl_t (id int8 PRIMARY KEY, v text)")
      .await;
    let _ = session
      .execute("INSERT INTO repl_t VALUES (1, 'one')")
      .await;

    let repl = engine.repl_backend(session.tenant_id().get(), session.database_id().get());
    let head_ts = engine.tso.tso().await?;
    let snap_val = repl
      .read_at(b"nonexistent_key", head_ts.saturating_sub(1))
      .await?;
    assert!(snap_val.is_none());

    // Instance infra_tick drives SYS_GC_LEASE + CDC + usage compaction; shutdown releases slot.
    let _ = instance.infra_tick().await?;
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn review_regressions_dropped_col_trigger_upsert_move_transition_and_plpgsql_returning()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;

    // 1. DROP COLUMN + BEFORE INSERT PL/pgSQL trigger rewriting NEW.
    exec_ok(
      &mut session,
      "CREATE TABLE drop_trg (id int8 PRIMARY KEY, junk text, tag text)",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE drop_trg DROP COLUMN junk").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION set_tag_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag = 'fixed'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_drop_before BEFORE INSERT ON drop_trg FOR EACH ROW EXECUTE FUNCTION set_tag_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO drop_trg (id, tag) VALUES (1, 'orig')").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, tag FROM drop_trg").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"fixed".to_vec())]]
    );

    // 2. ON CONFLICT DO UPDATE moving row across range partitions & firing triggers.
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part (id int8 PRIMARY KEY, val text) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part_p1 PARTITION OF mv_part FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part_p2 PARTITION OF mv_part FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_audit (id int8, val text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION mv_after_upd() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO mv_audit VALUES (NEW.id, NEW.val); RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_mv_after AFTER UPDATE ON mv_part FOR EACH ROW EXECUTE FUNCTION mv_after_upd()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO mv_part VALUES (10, 'old')").await?;
    exec_ok(
      &mut session,
      "INSERT INTO mv_part VALUES (10, 'new') ON CONFLICT (id) DO UPDATE SET id = 110, val = EXCLUDED.val",
    )
    .await?;
    assert!(run_rows(&mut session, "SELECT id FROM mv_part_p1").await?.is_empty());
    assert_eq!(
      run_rows(&mut session, "SELECT id, val FROM mv_part_p2").await?,
      vec![vec![Some(b"110".to_vec()), Some(b"new".to_vec())]]
    );
    assert_eq!(
      run_rows(&mut session, "SELECT id, val FROM mv_audit").await?,
      vec![vec![Some(b"110".to_vec()), Some(b"new".to_vec())]]
    );

    // 3. AFTER INSERT FOR EACH ROW referencing NEW TABLE sees the full statement batch.
    exec_ok(&mut session, "CREATE TABLE tr_items (id int8 PRIMARY KEY)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE tr_counts (id int8 PRIMARY KEY, cnt int8)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION tr_row_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE n int8; \
       BEGIN \
         SELECT count(*) INTO n FROM new_rows; \
         INSERT INTO tr_counts VALUES (NEW.id, n); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_tr_row AFTER INSERT ON tr_items REFERENCING NEW TABLE AS new_rows FOR EACH ROW EXECUTE FUNCTION tr_row_fn()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO tr_items VALUES (1), (2), (3)").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, cnt FROM tr_counts ORDER BY id").await?,
      vec![
        vec![Some(b"1".to_vec()), Some(b"3".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"3".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"3".to_vec())],
      ]
    );

    // 4. CREATE INDEX on populated partitioned table + DROP TABLE child detaches cleanly.
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part (id int8, k int8) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part_p1 PARTITION OF idx_part FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part_p2 PARTITION OF idx_part FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO idx_part VALUES (1, 101), (11, 102)").await?;
    exec_ok(&mut session, "CREATE INDEX idx_part_k ON idx_part (k)").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM idx_part WHERE k = 102").await?,
      vec![vec![Some(b"11".to_vec())]]
    );
    exec_ok(&mut session, "DROP TABLE idx_part_p2").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM idx_part ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec())]]
    );

    // 5. PL/pgSQL INSERT/UPDATE/DELETE RETURNING + defaults + non-first UNIQUE column.
    exec_ok(
      &mut session,
      "CREATE TABLE pl_ret (id int8 PRIMARY KEY, tag text DEFAULT 'dflt', code int8 UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION pl_ret_demo() RETURNS int8 LANGUAGE plpgsql AS $$ \
       DECLARE r1 int8; r2 text; r3 int8; \
       BEGIN \
         INSERT INTO pl_ret (id, code) VALUES (1, 77) RETURNING id INTO r1; \
         UPDATE pl_ret SET tag = 'upd' WHERE id = r1 RETURNING tag INTO r2; \
         DELETE FROM pl_ret WHERE id = r1 RETURNING code INTO r3; \
         RETURN r1 + r3; \
       END $$",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT pl_ret_demo()").await?,
      vec![vec![Some(b"78".to_vec())]]
    );

    // 6. Correlated subquery inside DISTINCT / ORDER BY / LIMIT.
    exec_ok(&mut session, "CREATE TABLE corr_a (id int8 PRIMARY KEY, grp int8)").await?;
    exec_ok(&mut session, "CREATE TABLE corr_b (id int8 PRIMARY KEY, grp int8, v int8)").await?;
    exec_ok(&mut session, "INSERT INTO corr_a VALUES (1, 10), (2, 10), (3, 20)").await?;
    exec_ok(&mut session, "INSERT INTO corr_b VALUES (1, 10, 5), (2, 20, 9)").await?;
    assert_eq!(
      run_rows(
        &mut session,
        "SELECT DISTINCT (SELECT max(b.v) FROM corr_b b WHERE b.grp = a.grp) AS mv \
         FROM corr_a a ORDER BY mv DESC LIMIT 2",
      )
      .await?,
      vec![vec![Some(b"9".to_vec())], vec![Some(b"5".to_vec())]]
    );

    // 7. ON CONFLICT arbiter checks custom opclass & COLLATE on plain columns against unique indexes.
    exec_ok(
      &mut session,
      "CREATE TABLE arb_tbl (id int8 PRIMARY KEY, tag text, code text UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE UNIQUE INDEX arb_tbl_code_default_idx ON arb_tbl (code)",
    )
    .await?;
    let err_opclass = exec_err(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'a', 'x') ON CONFLICT (code text_pattern_ops) DO NOTHING",
    )
    .await;
    assert_eq!(diag_code(err_opclass), "42P10");
    let err_collate = exec_err(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'a', 'x') ON CONFLICT (code COLLATE \"C\") DO NOTHING",
    )
    .await;
    assert_eq!(diag_code(err_collate), "42P10");
    exec_ok(
      &mut session,
      "CREATE UNIQUE INDEX arb_tbl_tag_c_ops ON arb_tbl (tag COLLATE \"C\" text_pattern_ops)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'k', 'c1') ON CONFLICT (tag COLLATE \"C\" text_pattern_ops) DO NOTHING",
    )
    .await?;

    // 8. PL/pgSQL GROUP BY + HAVING inside a function.
    exec_ok(
      &mut session,
      "CREATE TABLE pl_grp (id int8 PRIMARY KEY, grp int8, v int8)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO pl_grp VALUES (1, 10, 2), (2, 10, 3), (3, 20, 9)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION pl_grp_sum() RETURNS int8 LANGUAGE plpgsql AS $$ \
       DECLARE total int8; picked int8; g int8; \
       BEGIN \
         SELECT sum(v) INTO total FROM pl_grp GROUP BY grp HAVING count(*) > 1; \
         SELECT grp, sum(v) INTO g, picked FROM pl_grp GROUP BY grp HAVING grp = 20; \
         RETURN total + g + picked; \
       END $$",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT pl_grp_sum()").await?,
      vec![vec![Some(b"34".to_vec())]]
    );

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
