//! Real parser/plan/exec pipeline: joins, filters, DML, catalogs and portals.

use std::{
  error,
  rc::Rc,
  str::from_utf8,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{Oid, RoleScope, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{
  BindReq, ExecOutput, SqlSessionSpi, TransactionStatus, borrowed_param_li, format_code_li,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_session() -> Result<(Rc<EngineCtx>, EmbedSqlSession), Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session))
}

async fn run_sql<'a>(
  session: &'a mut EmbedSqlSession,
  text: &str,
  budget: TimeoutBudget,
) -> Result<Vec<ExecOutput<'a>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, budget, &abort.token())
    .await
    .map_err(diag)
}

#[test]
fn filter_join_update_delete_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE dept (id int8, name text)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE emp (id int8, dept_id int8, name text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO dept (id, name) VALUES (1, 'eng')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO dept (id, name) VALUES (2, 'ops')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO emp (id, dept_id, name) VALUES (1, 1, 'alice')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO emp (id, dept_id, name) VALUES (2, 2, 'bob')")
        .await,
    )?;

    let filtered = sql(session.execute("SELECT name FROM emp WHERE id = 1").await)?;
    assert_eq!(filtered.row_li, vec![vec![Some(b"alice".to_vec())]]);

    let joined = sql(
      session
        .execute(
          "SELECT emp.name, dept.name FROM emp JOIN dept ON emp.dept_id = dept.id ORDER BY emp.id",
        )
        .await,
    )?;
    assert_eq!(
      joined.row_li,
      vec![
        vec![Some(b"alice".to_vec()), Some(b"eng".to_vec())],
        vec![Some(b"bob".to_vec()), Some(b"ops".to_vec())],
      ]
    );

    sql(
      session
        .execute("UPDATE emp SET name = 'carol' WHERE id = 2")
        .await,
    )?;
    let updated = sql(session.execute("SELECT name FROM emp WHERE id = 2").await)?;
    assert_eq!(updated.row_li, vec![vec![Some(b"carol".to_vec())]]);

    sql(session.execute("DELETE FROM emp WHERE id = 1").await)?;
    let left = sql(session.execute("SELECT id FROM emp").await)?;
    assert_eq!(left.row_li, vec![vec![Some(b"2".to_vec())]]);

    let catalog = sql(
      session
        .execute("SELECT relname FROM pg_catalog.pg_class")
        .await,
    )?;
    assert!(
      catalog
        .row_li
        .iter()
        .any(|row| { row.first().and_then(|value| value.as_deref()) == Some(b"emp".as_slice()) })
    );

    let explained = sql(session.execute("EXPLAIN SELECT * FROM emp").await)?;
    assert!(!explained.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_transaction_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'keep')")
        .await,
    )?;
    sql(session.execute("ROLLBACK").await)?;
    let empty = sql(session.execute("SELECT * FROM t").await)?;
    assert!(empty.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn extended_query_parameter_binds_text_value() -> TestResult {
  use std::rc::Rc;

  use anydb::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
  use anydb_base::TimeoutCeiling;
  use anydb_pg_proto::SqlSessionSpi;
  use hio_sync::AbortSource;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    sql(
      session
        .execute_simple(
          "CREATE TABLE t (id int8, v text)",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    sql(
      session
        .execute_simple(
          "INSERT INTO t (id, v) VALUES (1, 'x')",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "s",
          "SELECT v FROM t WHERE id = $1",
          &[Oid::new(20)],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &format_code_li(&[]),
          param_val_li: &borrowed_param_li(&[Some(b"1".to_vec())]),
          result_format_li: &format_code_li(&[]),
        })
        .await,
    )?;
    let out = sql(
      session
        .execute_portal("p", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(b"x".as_slice()));
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_returning_dml_reports_the_affected_row_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    let inserted = sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'a')")
        .await,
    )?;
    assert_eq!(inserted.tag, "INSERT 0 1");
    let updated = sql(session.execute("UPDATE t SET v = 'b' WHERE id = 1").await)?;
    assert_eq!(updated.tag, "UPDATE 1");
    let deleted = sql(session.execute("DELETE FROM t WHERE id = 1").await)?;
    assert_eq!(deleted.tag, "DELETE 1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_update_preserves_unmentioned_columns_and_resolves_excluded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 PRIMARY KEY, a int8, b int8)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (id, a, b) VALUES (1, 10, 100)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO t (id, a, b) VALUES (1, 5, 999) \
           ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a + t.a",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, a, b FROM t").await)?;
    assert_eq!(
      out.row_li,
      vec![vec![
        Some(b"1".to_vec()),
        Some(b"15".to_vec()),
        Some(b"100".to_vec())
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deferred_identity_is_not_consumed_by_a_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 GENERATED ALWAYS AS IDENTITY, email text UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("SET anydb.on_conflict_defer_autoid = 'on'")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('a@x')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('a@x') ON CONFLICT (email) DO NOTHING")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('b@x')")
        .await,
    )?;
    let out = sql(session.execute("SELECT id, email FROM t ORDER BY id").await)?;
    assert_eq!(
      out.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"a@x".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b@x".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_statement_simple_query_runs_every_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    let out = run_sql(
      &mut session,
      "INSERT INTO t (id, v) VALUES (1, 'a'); \
       INSERT INTO t (id, v) VALUES (2, 'b'); \
       SELECT id FROM t ORDER BY id",
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(out.len(), 3);
    match out.get(2) {
      Some(ExecOutput::RowSet(batch)) => {
        assert_eq!(batch.row_li.len(), 2);
        assert_eq!(batch.row_li[1][0], Some(b"2".as_slice()));
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_statement_error_rolls_back_the_explicit_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8 PRIMARY KEY, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    run_sql(&mut session, "BEGIN", TimeoutBudget::empty()).await?;
    let err = run_sql(
      &mut session,
      "INSERT INTO t (id, v) VALUES (3, 'c'); \
       INSERT INTO t (id, v) VALUES (3, 'dup')",
      TimeoutBudget::empty(),
    )
    .await
    .expect_err("the duplicate key must abort the batch");
    assert!(err.to_string().contains("23505"));
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    run_sql(&mut session, "ROLLBACK", TimeoutBudget::empty()).await?;
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM t",
      TimeoutBudget::empty(),
    )
    .await?;
    match out.last() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"0".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn suspended_portal_never_replays_the_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    let abort = AbortSource::new();
    session
      .parse(
        "s",
        "INSERT INTO t (id, v) VALUES (1, 'a') RETURNING id",
        &[],
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &format_code_li(&[]),
        param_val_li: &borrowed_param_li(&[]),
        result_format_li: &format_code_li(&[]),
      })
      .await
      .map_err(diag)?;
    let first = session
      .execute_portal("p", 1, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match first {
      ExecOutput::RowSet(batch) => assert_eq!(batch.row_li.len(), 1),
      other => panic!("expected a row set, got {other:?}"),
    }
    let second = session
      .execute_portal("p", 1, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match second {
      ExecOutput::RowSet(batch) => assert!(batch.row_li.is_empty()),
      other => panic!("expected an exhausted row set, got {other:?}"),
    }
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM t",
      TimeoutBudget::empty(),
    )
    .await?;
    match out.last() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"1".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn portal_timeout_is_checked_before_binding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let abort = AbortSource::new();
    session
      .parse(
        "s",
        "SELECT 1",
        &[],
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &format_code_li(&[]),
        param_val_li: &borrowed_param_li(&[]),
        result_format_li: &format_code_li(&[]),
      })
      .await
      .map_err(diag)?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let expired = TimeoutBudget::new(Some(past), None, None);
    let err = session
      .execute_portal("p", 0, expired, &abort.token())
      .await
      .expect_err("an expired budget must reject the execution");
    assert_eq!(err.sqlstate, "57014");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn statement_timeout_rolls_back_an_explicit_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8)",
      TimeoutBudget::empty(),
    )
    .await?;
    run_sql(&mut session, "BEGIN", TimeoutBudget::empty()).await?;
    run_sql(
      &mut session,
      "INSERT INTO t (id) VALUES (1)",
      TimeoutBudget::empty(),
    )
    .await?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let expired = TimeoutBudget::new(Some(past), None, None);
    let err = run_sql(&mut session, "SELECT 1", expired)
      .await
      .expect_err("the statement must time out");
    assert!(err.to_string().contains("57014"));
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    run_sql(&mut session, "ROLLBACK", TimeoutBudget::empty()).await?;
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM t",
      TimeoutBudget::empty(),
    )
    .await?;
    match out.last() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"0".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_merge_and_copy_execute() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'a')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (2, 'b')")
        .await,
    )?;
    let window = sql(
      session
        .execute("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t ORDER BY id")
        .await,
    )?;
    assert_eq!(
      window.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"2".to_vec())],
      ]
    );
    sql(
      session
        .execute(
          "MERGE INTO t USING (VALUES (1, 'x'), (3, 'z')) AS s(id, v) ON t.id = s.id \
           WHEN MATCHED THEN UPDATE SET v = s.v \
           WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
        )
        .await,
    )?;
    let merged = sql(session.execute("SELECT id, v FROM t ORDER BY id").await)?;
    assert_eq!(
      merged.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"x".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"z".to_vec())],
      ]
    );
    let copied = sql(session.execute("COPY t TO STDOUT").await)?;
    assert_eq!(copied.tag, "COPY 3");
    assert_eq!(copied.row_li.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_and_on_conflict_enforce_rls_filters_and_checks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let alice_auth = auth_lookup(tenant.clone(), database.clone(), role)
      .identity
      .clone();
    let mut alice = EmbedSqlSession::new(Rc::clone(&engine), alice_auth);
    for stmt in [
      "CREATE TABLE rls_items (id int8 PRIMARY KEY, owner text, val int8)",
      "INSERT INTO rls_items VALUES (1, 'alice', 25), (2, 'bob', 25), (3, 'bob', 15)",
      "ALTER TABLE rls_items ENABLE ROW LEVEL SECURITY",
      "CREATE POLICY p_sel ON rls_items FOR SELECT USING (owner = 'bob')",
      "CREATE POLICY p_ins ON rls_items FOR INSERT WITH CHECK (owner = 'bob')",
      "CREATE POLICY p_upd ON rls_items FOR UPDATE USING (val >= 20) WITH CHECK (val <= 50)",
    ] {
      run_sql(&mut alice, stmt, TimeoutBudget::empty()).await?;
    }

    let bob_role = engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "bob",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant, database, bob_role).identity.clone(),
    );
    let abort = AbortSource::new();

    // ON CONFLICT DO UPDATE rejects existing row violating UPDATE USING policy with 42501.
    let err = bob
      .execute_simple(
        "INSERT INTO rls_items VALUES (3, 'bob', 30) ON CONFLICT (id) DO UPDATE SET val = 30",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("ON CONFLICT DO UPDATE on row violating UPDATE USING must fail");
    assert_eq!(err.sqlstate, "42501", "{}", err.message);

    // MERGE UPDATE violating UPDATE WITH CHECK raises 42501.
    let err = bob
      .execute_simple(
        "MERGE INTO rls_items USING (VALUES (2, 60)) AS s(id, val) ON rls_items.id = s.id \
         WHEN MATCHED THEN UPDATE SET val = s.val",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("MERGE UPDATE violating WITH CHECK must fail");
    assert_eq!(err.sqlstate, "42501", "{}", err.message);

    // MERGE skips target row hidden by SELECT policy (`id = 1`) and updates allowed row (`id = 2`).
    run_sql(
      &mut bob,
      "MERGE INTO rls_items USING (VALUES (1, 'bob', 30), (2, 'bob', 40)) AS s(id, owner, val) \
       ON rls_items.id = s.id AND rls_items.owner = s.owner \
       WHEN MATCHED THEN UPDATE SET val = s.val",
      TimeoutBudget::empty(),
    )
    .await?;
    let check = run_sql(
      &mut alice,
      "SELECT id, val FROM rls_items ORDER BY id",
      TimeoutBudget::empty(),
    )
    .await?;
    let ExecOutput::RowSet(batch) = &check[0] else {
      return Err("expected rows from rls_items".into());
    };
    let mut got = Vec::with_capacity(batch.row_li.len());
    for row in &batch.row_li {
      got.push(
        row
          .iter()
          .map(|c| c.as_deref().map(<[u8]>::to_vec))
          .collect::<Vec<_>>(),
      );
    }
    assert_eq!(
      got,
      vec![
        vec![Some(b"1".to_vec()), Some(b"25".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"40".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"15".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn create_unique_index_duplicate_fails_cleanly_and_respects_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE u_idx_t (id int8 PRIMARY KEY, tag text, k2 text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_idx_t VALUES (1, 'dup', NULL), (2, 'dup', NULL)")
        .await,
    )?;
    let dup_err = session
      .execute("CREATE UNIQUE INDEX u_idx_bad ON u_idx_t (tag)")
      .await
      .expect_err("duplicate values must reject CREATE UNIQUE INDEX");
    assert_eq!(dup_err.sqlstate, "23505", "{}", dup_err.message);

    // Previous failed CREATE UNIQUE INDEX did not leave catalog metadata behind.
    sql(session.execute("DELETE FROM u_idx_t WHERE id = 2").await)?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX u_idx_bad ON u_idx_t (tag)")
        .await,
    )?;

    sql(
      session
        .execute("INSERT INTO u_idx_t VALUES (2, 'uniq', NULL)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX u_null_ok ON u_idx_t (k2)")
        .await,
    )?;
    let null_dup_err = session
      .execute("CREATE UNIQUE INDEX u_null_nnd ON u_idx_t (k2) NULLS NOT DISTINCT")
      .await
      .expect_err("NULLS NOT DISTINCT must reject duplicate NULLs");
    assert_eq!(null_dup_err.sqlstate, "23505", "{}", null_dup_err.message);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pkless_and_composite_pk_rows_stay_distinct_across_dml_and_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // PK-less table with multiple NULLs and duplicate values in column 0.
    sql(
      session
        .execute("CREATE TABLE pkless_t (a int4, b int4, tag text)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO pkless_t VALUES (NULL, 1, 'n1'), (NULL, 2, 'n2'), (5, 1, 'd1'), (5, 2, 'd2')",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT COUNT(*) FROM pkless_t").await)?;
    assert_eq!(row_text_li(&out.row_li), vec![vec![Some("4".to_owned())]]);

    sql(
      session
        .execute("UPDATE pkless_t SET tag = 'n2_upd' WHERE b = 2 AND a IS NULL")
        .await,
    )?;
    let after_upd = sql(
      session
        .execute("SELECT tag FROM pkless_t WHERE a IS NULL ORDER BY b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&after_upd.row_li),
      vec![
        vec![Some("n1".to_owned())],
        vec![Some("n2_upd".to_owned())],
      ]
    );

    sql(
      session
        .execute("CREATE INDEX pkless_b_idx ON pkless_t (b)")
        .await,
    )?;
    sql(session.execute("DELETE FROM pkless_t WHERE a = 5 AND b = 1").await)?;
    let after_del = sql(
      session
        .execute("SELECT a, b, tag FROM pkless_t ORDER BY a NULLS FIRST, b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&after_del.row_li),
      vec![
        vec![None, Some("1".to_owned()), Some("n1".to_owned())],
        vec![None, Some("2".to_owned()), Some("n2_upd".to_owned())],
        vec![Some("5".to_owned()), Some("2".to_owned()), Some("d2".to_owned())],
      ]
    );
    sql(session.execute("TRUNCATE pkless_t").await)?;
    let after_trunc = sql(session.execute("SELECT COUNT(*) FROM pkless_t").await)?;
    assert_eq!(
      row_text_li(&after_trunc.row_li),
      vec![vec![Some("0".to_owned())]]
    );

    // Composite primary key sharing column 0.
    sql(
      session
        .execute("CREATE TABLE comp_pk_t (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_pk_t VALUES (1, 1, 'x'), (1, 2, 'y')")
        .await,
    )?;
    sql(
      session
        .execute("UPDATE comp_pk_t SET v = 'y2' WHERE a = 1 AND b = 2")
        .await,
    )?;
    sql(
      session
        .execute("DELETE FROM comp_pk_t WHERE a = 1 AND b = 1")
        .await,
    )?;
    let comp_out = sql(
      session
        .execute("SELECT a, b, v FROM comp_pk_t ORDER BY a, b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&comp_out.row_li),
      vec![vec![Some("1".to_owned()), Some("2".to_owned()), Some("y2".to_owned())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

type RawRow = Vec<Option<Vec<u8>>>;

fn row_text_li(raw_li: &[RawRow]) -> Vec<Vec<Option<String>>> {
  raw_li
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .as_deref()
            .map(|byte_li| String::from_utf8_lossy(byte_li).into_owned())
        })
        .collect()
    })
    .collect()
}

#[test]
fn pg19_sys_functions_regclass_and_catalog_metadata_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE compat_items (id int8 PRIMARY KEY, name varchar, ok bool)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE VIEW compat_items_v AS SELECT id, name FROM compat_items")
        .await,
    )?;

    let ident_out = sql(
      session
        .execute(
          "SELECT version(), current_database(), current_schema(), current_user, session_user, current_catalog",
        )
        .await,
    )
    .map_err(|err| format!("ident_out: {err}"))?;
    let ident_row_li = row_text_li(&ident_out.row_li);
    let ident_row = &ident_row_li[0];
    assert!(
      ident_row[0]
        .as_deref()
        .is_some_and(|s| s.contains("PostgreSQL 19.0")),
      "{ident_row:?}"
    );
    assert_eq!(ident_row[1].as_deref(), Some("anydb"));
    assert_eq!(ident_row[2].as_deref(), Some("public"));
    assert_eq!(ident_row[3].as_deref(), Some("anydb"));
    assert_eq!(ident_row[4].as_deref(), Some("anydb"));
    assert_eq!(ident_row[5].as_deref(), Some("anydb"));

    let show_num = sql(session.execute("SHOW server_version_num").await)
      .map_err(|err| format!("show_num: {err}"))?;
    assert_eq!(
      row_text_li(&show_num.row_li),
      vec![vec![Some("190000".to_owned())]]
    );
    let settings_num = sql(
      session
        .execute("SELECT setting FROM pg_settings WHERE name = 'server_version_num'")
        .await,
    )
    .map_err(|err| format!("settings_num: {err}"))?;
    assert_eq!(
      row_text_li(&settings_num.row_li),
      vec![vec![Some("190000".to_owned())]]
    );

    let attr_out = sql(
      session
        .execute(
          "SELECT a.attname, format_type(a.atttypid, a.atttypmod), pg_get_expr(d.adbin, d.adrelid) \
           FROM pg_attribute a \
           LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
           WHERE a.attrelid = 'public.compat_items'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
           ORDER BY a.attnum",
        )
        .await,
    )
    .map_err(|err| format!("attr_out: {err}"))?;
    assert_eq!(
      row_text_li(&attr_out.row_li),
      vec![
        vec![Some("id".to_owned()), Some("bigint".to_owned()), None],
        vec![
          Some("name".to_owned()),
          Some("character varying".to_owned()),
          None
        ],
        vec![Some("ok".to_owned()), Some("boolean".to_owned()), None],
      ]
    );

    let idx_out = sql(
      session
        .execute(
          "SELECT ic.relname, i.indisprimary, pg_get_indexdef(i.indexrelid) \
           FROM pg_index i \
           JOIN pg_class ic ON ic.oid = i.indexrelid \
           WHERE i.indrelid = 'public.compat_items'::regclass",
        )
        .await,
    )
    .map_err(|err| format!("idx_out: {err}"))?;
    let idx_row_li = row_text_li(&idx_out.row_li);
    assert_eq!(idx_row_li.len(), 1, "{idx_row_li:?}");
    assert_eq!(idx_row_li[0][0].as_deref(), Some("compat_items_pkey"));
    assert_eq!(idx_row_li[0][1].as_deref(), Some("t"));
    assert!(
      idx_row_li[0][2]
        .as_deref()
        .is_some_and(|s| s.contains("CREATE UNIQUE INDEX") && s.contains("compat_items")),
      "{idx_row_li:?}"
    );

    let view_out = sql(
      session
        .execute(
          "SELECT c.relname, pg_get_viewdef(c.oid), obj_description(c.oid, 'pg_class'), pg_table_size(c.oid), pg_size_pretty(pg_total_relation_size(c.oid)) \
           FROM pg_class c \
           WHERE c.relname = 'compat_items_v'",
        )
        .await,
    )
    .map_err(|err| format!("view_out: {err}"))?;
    let view_row_li = row_text_li(&view_out.row_li);
    assert_eq!(view_row_li.len(), 1, "{view_row_li:?}");
    assert!(
      view_row_li[0][1]
        .as_deref()
        .is_some_and(|s| s.to_ascii_lowercase().contains("select")),
      "{view_row_li:?}"
    );
    assert_eq!(view_row_li[0][2], None);
    assert!(view_row_li[0][4].is_some());

    let info_out = sql(
      session
        .execute(
          "SELECT column_name, data_type, udt_name \
           FROM information_schema.columns \
           WHERE table_name = 'compat_items' \
           ORDER BY ordinal_position",
        )
        .await,
    )?;
    assert_eq!(
      row_text_li(&info_out.row_li),
      vec![
        vec![
          Some("id".to_owned()),
          Some("bigint".to_owned()),
          Some("int8".to_owned())
        ],
        vec![
          Some("name".to_owned()),
          Some("character varying".to_owned()),
          Some("varchar".to_owned())
        ],
        vec![
          Some("ok".to_owned()),
          Some("boolean".to_owned()),
          Some("bool".to_owned())
        ],
      ]
    );

    let sys_view_col_out = sql(
      session
        .execute(
          "SELECT a.attname FROM pg_attribute a \
           WHERE a.attrelid = 'pg_catalog.pg_user'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
           ORDER BY a.attnum",
        )
        .await,
    )
    .map_err(|err| format!("sys_view_col_out: {err}"))?;
    let pg_user_col_li: Vec<Option<String>> = row_text_li(&sys_view_col_out.row_li)
      .into_iter()
      .map(|row| row.into_iter().next().flatten())
      .collect();
    assert!(
      pg_user_col_li.contains(&Some("usename".to_owned()))
        && pg_user_col_li.contains(&Some("usesysid".to_owned())),
      "{pg_user_col_li:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn extended_param_inference_and_dml_text_literal_coercion_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(
      &mut session,
      "CREATE TABLE tpcc_ts (k VARCHAR(32) PRIMARY KEY, ts TIMESTAMP, note TEXT)",
      budget,
    )
    .await?;

    sql(
      session
        .parse("ins_stmt", "INSERT INTO tpcc_ts (k, ts) VALUES ($1, $2)", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("ins_stmt").await)?;
    let (ins_oid_li, ins_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      ins_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Timestamp)]
    );
    assert!(ins_col_li.is_empty());

    sql(
      session
        .parse("sel_stmt", "SELECT k, ts FROM tpcc_ts WHERE k = $1 LIMIT $2", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("sel_stmt").await)?;
    let (sel_oid_li, sel_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      sel_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)]
    );
    assert_eq!(sel_col_li.len(), 2);

    run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts, note) VALUES ('a', '2026-01-02 03:04:05', 'x'), ('b', NULL, '2026-01-03 04:05:06')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "UPDATE tpcc_ts SET ts = '2026-01-04 05:06:07' WHERE k = 'b'",
      budget,
    )
    .await?;

    let check = run_sql(
      &mut session,
      "SELECT k, ts::text FROM tpcc_ts ORDER BY k",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(batch)) = check.first() else {
      return Err("expected RowSet".into());
    };
    assert_eq!(batch.row_li.len(), 2);

    // Typed non-literal text columns in `INSERT ... SELECT` must still respect assignment rules.
    let typed_select = run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts) SELECT k, note FROM tpcc_ts WHERE k = 'a'",
      budget,
    )
    .await;
    assert!(typed_select.is_err());

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parameterized_pk_point_get_range_limit_and_batch_values_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();

    run_sql(
      &mut session,
      "CREATE TABLE kv_users (k VARCHAR(64) PRIMARY KEY, v VARCHAR(64))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO kv_users (k, v) VALUES \
       ('user0001', 'a'), ('user0002', 'b'), ('user0003', 'c'), ('user0004', 'd'), ('user0005', 'e')",
      budget,
    )
    .await?;

    sql(
      session
        .parse("pk_sel", "SELECT k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sel", stmt: "pk_sel", param_format_li: &format_code_li(&[0]), param_val_li: &borrowed_param_li(&[Some(b"user0003".to_vec())]), result_format_li: &format_code_li(&[0, 0]) })
        .await,
    )?;
    let sel_out = sql(session.execute_portal("p_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(batch) = sel_out else {
      return Err("expected RowSet from point select".into());
    };
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0][0], Some(b"user0003".as_slice()));
    assert_eq!(batch.row_li[0][1], Some(b"c".as_slice()));

    sql(
      session
        .parse("pk_sys_sel", "SELECT tableoid, xmin, k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sys_sel", stmt: "pk_sys_sel", param_format_li: &format_code_li(&[0]), param_val_li: &borrowed_param_li(&[Some(b"user0003".to_vec())]), result_format_li: &format_code_li(&[0, 0, 0, 0]) })
        .await,
    )?;
    let sys_out = sql(session.execute_portal("p_sys_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(sys_batch) = sys_out else {
      return Err("expected RowSet from system-col point select".into());
    };
    assert_eq!(sys_batch.row_li.len(), 1);
    let tableoid = sys_batch.row_li[0][0]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u32>().ok())
      .unwrap_or(0);
    let xmin = sys_batch.row_li[0][1]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u64>().ok())
      .unwrap_or(0);
    assert!(tableoid > 0, "expected positive tableoid");
    assert!(xmin > 0, "expected positive xmin");
    assert_eq!(sys_batch.row_li[0][2], Some(b"user0003".as_slice()));

    sql(
      session
        .parse("pk_upd", "UPDATE kv_users SET v = $1 WHERE k = $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_upd", stmt: "pk_upd", param_format_li: &format_code_li(&[0, 0]), param_val_li: &borrowed_param_li(&[Some(b"c2".to_vec()), Some(b"user0003".to_vec())]), result_format_li: &format_code_li(&[]) })
        .await,
    )?;
    let upd_out = sql(session.execute_portal("p_upd", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = upd_out else {
      return Err("expected Command from update".into());
    };
    assert_eq!(cmd_tag, "UPDATE 1");

    sql(
      session
        .parse("pk_rng", "SELECT k, v FROM kv_users WHERE k >= $1 LIMIT $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_rng", stmt: "pk_rng", param_format_li: &format_code_li(&[0, 0]), param_val_li: &borrowed_param_li(&[Some(b"user0003".to_vec()), Some(b"2".to_vec())]), result_format_li: &format_code_li(&[0, 0]) })
        .await,
    )?;
    let rng_out = sql(session.execute_portal("p_rng", 0, budget, &token).await)?;
    let ExecOutput::RowSet(rng_batch) = rng_out else {
      return Err("expected RowSet from range limit".into());
    };
    assert_eq!(rng_batch.row_li.len(), 2);
    assert_eq!(
      rng_batch.row_li[0][0],
      Some(b"user0003".as_slice())
    );
    assert_eq!(rng_batch.row_li[0][1], Some(b"c2".as_slice()));

    sql(
      session
        .parse("pk_del", "DELETE FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_del", stmt: "pk_del", param_format_li: &format_code_li(&[0]), param_val_li: &borrowed_param_li(&[Some(b"user0004".to_vec())]), result_format_li: &format_code_li(&[]) })
        .await,
    )?;
    let del_out = sql(session.execute_portal("p_del", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = del_out else {
      return Err("expected Command from delete".into());
    };
    assert_eq!(cmd_tag, "DELETE 1");

    // Composite PK point lookup, update and delete.
    run_sql(
      &mut session,
      "CREATE TABLE comp_pt (a int4, b varchar(16), v text, PRIMARY KEY (a, b))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO comp_pt VALUES (1, 'k1', 'one'), (1, 'k2', 'two')",
      budget,
    )
    .await?;
    let cp_sel = run_sql(
      &mut session,
      "SELECT v FROM comp_pt WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(cp_batch)) = cp_sel.first() else {
      return Err("expected RowSet from composite point select".into());
    };
    assert_eq!(cp_batch.row_li[0][0], Some(b"two".as_slice()));
    run_sql(
      &mut session,
      "UPDATE comp_pt SET v = 'two_new' WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "DELETE FROM comp_pt WHERE a = 1 AND b = 'k1'",
      budget,
    )
    .await?;
    let cp_after = run_sql(&mut session, "SELECT a, b, v FROM comp_pt", budget).await?;
    let Some(ExecOutput::RowSet(cp_after_batch)) = cp_after.first() else {
      return Err("expected RowSet after composite DML".into());
    };
    assert_eq!(cp_after_batch.row_li.len(), 1);
    assert_eq!(
      cp_after_batch.row_li[0][2],
      Some(b"two_new".as_slice())
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn date_cast_extract_group_by_and_comma_join_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut session,
      "CREATE TABLE events (id int4 PRIMARY KEY, region int4, url text, d date, ts timestamp, val int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO events VALUES
         (1, 10, 'https://a', '2013-07-15', '2013-07-15 12:34:56', 5),
         (2, 20, 'https://b', '2013-07-02', '2013-07-02 01:02:03', 7),
         (3, 10, 'https://a', '2013-06-20', '2013-06-20 08:34:00', 9)",
      budget,
    )
    .await?;

    // BUG-1 & BUG-4: Date round-trip + cast + untyped text literal comparison,
    // while keeping strict text column vs date column rejection.
    let date_res = run_sql(
      &mut session,
      "SELECT id, d::text, ts::text FROM events WHERE d >= '2013-07-01' AND ts < '2013-07-15 12:35:00' ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(date_batch)) = date_res.first() else {
      return Err("expected RowSet for date/ts filter".into());
    };
    assert_eq!(date_batch.row_li.len(), 2);
    assert_eq!(date_batch.row_li[0][1], Some(b"2013-07-15".as_slice()));
    assert_eq!(
      date_batch.row_li[0][2],
      Some(b"2013-07-15T12:34:56Z".as_slice())
    );
    assert_eq!(date_batch.row_li[1][1], Some(b"2013-07-02".as_slice()));
    let mismatch_err = run_sql(
      &mut session,
      "SELECT id FROM events WHERE url = d",
      budget,
    )
    .await;
    assert!(mismatch_err.is_err());

    // BUG-3: EXTRACT(field FROM source) on timestamp and date.
    let ext_res = run_sql(
      &mut session,
      "SELECT EXTRACT(minute FROM ts), EXTRACT(year FROM d) FROM events WHERE id = 1",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ext_batch)) = ext_res.first() else {
      return Err("expected RowSet for extract".into());
    };
    assert_eq!(ext_batch.row_li[0][0], Some(b"34.0".as_slice()));
    assert_eq!(ext_batch.row_li[0][1], Some(b"2013.0".as_slice()));

    // BUG-2: GROUP BY on non-leading columns, reversed order, expression key,
    // arithmetic over group key, and HAVING on non-0 group slot.
    let grp_res = run_sql(
      &mut session,
      "SELECT url, region - 1, SUM(val), COUNT(*) FROM events GROUP BY region, url HAVING region >= 10 ORDER BY region",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(grp_batch)) = grp_res.first() else {
      return Err("expected RowSet for non-leading GROUP BY".into());
    };
    assert_eq!(grp_batch.row_li.len(), 2);
    assert_eq!(grp_batch.row_li[0][0], Some(b"https://a".as_slice()));
    assert_eq!(grp_batch.row_li[0][1], Some(b"9".as_slice()));
    assert_eq!(grp_batch.row_li[0][2], Some(b"14".as_slice()));
    assert_eq!(grp_batch.row_li[0][3], Some(b"2".as_slice()));
    assert_eq!(grp_batch.row_li[1][0], Some(b"https://b".as_slice()));

    let ext_grp = run_sql(
      &mut session,
      "SELECT EXTRACT(minute FROM ts) AS m, COUNT(*) FROM events GROUP BY m ORDER BY m",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ext_grp_batch)) = ext_grp.first() else {
      return Err("expected RowSet for expression GROUP BY".into());
    };
    assert_eq!(ext_grp_batch.row_li.len(), 2);
    assert_eq!(ext_grp_batch.row_li[0][0], Some(b"2.0".as_slice()));
    assert_eq!(ext_grp_batch.row_li[1][0], Some(b"34.0".as_slice()));
    assert_eq!(ext_grp_batch.row_li[1][1], Some(b"2".as_slice()));

    // OPT-4: Sparse scan decoding preserves exact aggregate output when 0/1 columns referenced.
    let cnt_res = run_sql(&mut session, "SELECT COUNT(*) FROM events", budget).await?;
    let Some(ExecOutput::RowSet(cnt_batch)) = cnt_res.first() else {
      return Err("expected RowSet for count(*)".into());
    };
    assert_eq!(cnt_batch.row_li[0][0], Some(b"3".as_slice()));

    // BUG-5: 2-way and 3-way comma-join with pushed-down WHERE filters and equi-join keys.
    run_sql(
      &mut session,
      "CREATE TABLE regions (rid int4 PRIMARY KEY, name text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO regions VALUES (10, 'east'), (20, 'west')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE tags (tid int4 PRIMARY KEY, label text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO tags VALUES (1, 't1'), (2, 't2')",
      budget,
    )
    .await?;
    let join_res = run_sql(
      &mut session,
      "SELECT events.id, regions.name, tags.label FROM events, regions, tags WHERE events.region = regions.rid AND events.id = tags.tid AND regions.name = 'west'",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(join_batch)) = join_res.first() else {
      return Err("expected RowSet for 3-way comma-join".into());
    };
    assert_eq!(join_batch.row_li.len(), 1);
    assert_eq!(join_batch.row_li[0][0], Some(b"2".as_slice()));
    assert_eq!(join_batch.row_li[0][1], Some(b"west".as_slice()));
    assert_eq!(join_batch.row_li[0][2], Some(b"t2".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tuple_in_multi_point_get_and_decorrelation_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut session,
      "CREATE TABLE stock_kv (s_w_id int4, s_i_id int4, s_qty int4, PRIMARY KEY (s_w_id, s_i_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO stock_kv VALUES (1, 10, 50), (1, 20, 60), (2, 10, 70), (2, 30, 80)",
      budget,
    )
    .await?;

    // Tuple IN (routes to multi-key composite PK PointGet) + tuple NOT IN + NULL 3VL semantics.
    let in_res = run_sql(
      &mut session,
      "SELECT s_w_id, s_i_id, s_qty FROM stock_kv WHERE (s_w_id, s_i_id) IN ((1, 10), (2, 30)) ORDER BY s_w_id, s_i_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(in_batch)) = in_res.first() else {
      return Err("expected RowSet for tuple IN".into());
    };
    assert_eq!(in_batch.row_li.len(), 2);
    assert_eq!(in_batch.row_li[0][2], Some(b"50".as_slice()));
    assert_eq!(in_batch.row_li[1][2], Some(b"80".as_slice()));

    let or_res = run_sql(
      &mut session,
      "SELECT s_i_id, s_qty FROM stock_kv WHERE s_w_id = 1 AND (s_i_id = 10 OR s_i_id = 20) ORDER BY s_i_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(or_batch)) = or_res.first() else {
      return Err("expected RowSet for composite OR PointGet".into());
    };
    assert_eq!(or_batch.row_li.len(), 2);
    assert_eq!(or_batch.row_li[1][1], Some(b"60".as_slice()));

    let null_in = run_sql(
      &mut session,
      "SELECT (1, NULL) IN ((1, 2), (3, 4)), (1, NULL) IN ((2, 3), (4, 5)), (1, 2) NOT IN ((1, NULL)), (5, 6) NOT IN ((1, NULL))",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(null_batch)) = null_in.first() else {
      return Err("expected RowSet for 3VL tuple IN".into());
    };
    assert_eq!(null_batch.row_li[0][0], None);
    assert_eq!(null_batch.row_li[0][1], Some(b"f".as_slice()));
    assert_eq!(null_batch.row_li[0][2], None);
    assert_eq!(null_batch.row_li[0][3], Some(b"t".as_slice()));

    // Tuple = and <> including 3VL NULLs.
    let cmp_res = run_sql(
      &mut session,
      "SELECT (1, 2) = (1, 2), (1, NULL) = (2, 3), (1, NULL) = (1, 3), (1, NULL) <> (2, 3), (1, NULL) <> (1, 3)",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(cmp_batch)) = cmp_res.first() else {
      return Err("expected RowSet for tuple = / <>".into());
    };
    assert_eq!(cmp_batch.row_li[0][0], Some(b"t".as_slice()));
    assert_eq!(cmp_batch.row_li[0][1], Some(b"f".as_slice()));
    assert_eq!(cmp_batch.row_li[0][2], None);
    assert_eq!(cmp_batch.row_li[0][3], Some(b"t".as_slice()));
    assert_eq!(cmp_batch.row_li[0][4], None);

    // Correlated scalar SUM / COUNT / AVG / MAX + empty group + inner comma-join (TPC-C 3.3.2.10/12).
    run_sql(
      &mut session,
      "CREATE TABLE cust (c_w_id int4, c_d_id int4, c_id int4, PRIMARY KEY (c_w_id, c_d_id, c_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO cust VALUES (1, 1, 100), (1, 1, 200), (1, 2, 300)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ord (o_w_id int4, o_d_id int4, o_id int4, o_c_id int4, PRIMARY KEY (o_w_id, o_d_id, o_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ord VALUES (1, 1, 10, 100), (1, 1, 11, 100)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ord_line (ol_w_id int4, ol_d_id int4, ol_o_id int4, ol_num int4, ol_amount int4, ol_delivered bool, PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_num))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ord_line VALUES (1, 1, 10, 1, 25, true), (1, 1, 10, 2, 15, true), (1, 1, 11, 1, 99, false)",
      budget,
    )
    .await?;

    let corr_agg = run_sql(
      &mut session,
      "SELECT c.c_id, \
       (SELECT SUM(ol_amount) FROM ord, ord_line WHERE ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id AND ol_delivered = true AND o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT COUNT(*) FROM ord WHERE o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT MAX(o_id) FROM ord WHERE o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT AVG(ol_amount) FROM ord, ord_line WHERE ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id AND ol_delivered = true AND o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id) \
       FROM cust c WHERE c.c_w_id = 1 ORDER BY c.c_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(corr_batch)) = corr_agg.first() else {
      return Err("expected RowSet for correlated scalar aggregates".into());
    };
    assert_eq!(corr_batch.row_li.len(), 3);
    assert_eq!(corr_batch.row_li[0][1], Some(b"40".as_slice()));
    assert_eq!(corr_batch.row_li[0][2], Some(b"2".as_slice()));
    assert_eq!(corr_batch.row_li[0][3], Some(b"11".as_slice()));
    assert_eq!(
      corr_batch.row_li[0][4],
      Some(b"20.0000000000000000".as_slice())
    );
    assert_eq!(corr_batch.row_li[1][1], None);
    assert_eq!(corr_batch.row_li[1][2], Some(b"0".as_slice()));
    assert_eq!(corr_batch.row_li[1][3], None);
    assert_eq!(corr_batch.row_li[1][4], None);

    // Correlated EXISTS / NOT EXISTS including NULL correlation keys.
    run_sql(
      &mut session,
      "CREATE TABLE ex_outer (id int4 PRIMARY KEY, k int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ex_outer VALUES (1, 10), (2, 20), (3, NULL)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ex_inner (id int4 PRIMARY KEY, k int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ex_inner VALUES (1, 10), (2, NULL)",
      budget,
    )
    .await?;
    let ex_res = run_sql(
      &mut session,
      "SELECT id FROM ex_outer o WHERE EXISTS (SELECT 1 FROM ex_inner i WHERE i.k = o.k) ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ex_batch)) = ex_res.first() else {
      return Err("expected RowSet for correlated EXISTS".into());
    };
    assert_eq!(ex_batch.row_li.len(), 1);
    assert_eq!(ex_batch.row_li[0][0], Some(b"1".as_slice()));

    let not_ex_res = run_sql(
      &mut session,
      "SELECT id FROM ex_outer o WHERE NOT EXISTS (SELECT 1 FROM ex_inner i WHERE i.k = o.k) ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(not_ex_batch)) = not_ex_res.first() else {
      return Err("expected RowSet for correlated NOT EXISTS".into());
    };
    assert_eq!(not_ex_batch.row_li.len(), 2);
    assert_eq!(not_ex_batch.row_li[0][0], Some(b"2".as_slice()));
    assert_eq!(not_ex_batch.row_li[1][0], Some(b"3".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gin_pushdown_handles_negative_sparse_text_pk_and_stored_tsvector() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    // Negative + sparse integer PK with GIN pushdown.
    run_sql(
      &mut session,
      "CREATE TABLE gin_int (id int4 PRIMARY KEY, body text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX idx_gin_int ON gin_int USING GIN (body)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO gin_int VALUES (-100, 'quick brown fox'), (100000, 'lazy dog jumps')",
      budget,
    )
    .await?;
    let neg_res = run_sql(
      &mut session,
      "SELECT id FROM gin_int WHERE to_tsvector('english', body) @@ to_tsquery('english', 'fox')",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(neg_batch)) = neg_res.first() else {
      return Err("expected RowSet for negative/sparse PK GIN search".into());
    };
    assert_eq!(neg_batch.row_li.len(), 1);
    assert_eq!(neg_batch.row_li[0][0], Some(b"-100".as_slice()));

    // Text PK with stored tsvector column GIN pushdown.
    run_sql(
      &mut session,
      "CREATE TABLE gin_txt (slug varchar PRIMARY KEY, doc_vec tsvector)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX idx_gin_txt ON gin_txt USING GIN (doc_vec)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO gin_txt VALUES ('post-a', to_tsvector('english', 'distributed tikv storage')), ('post-b', to_tsvector('english', 'standalone engine'))",
      budget,
    )
    .await?;
    let txt_res = run_sql(
      &mut session,
      "SELECT slug FROM gin_txt WHERE doc_vec @@ to_tsquery('english', 'tikv & storage')",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(txt_batch)) = txt_res.first() else {
      return Err("expected RowSet for stored tsvector GIN search".into());
    };
    assert_eq!(txt_batch.row_li.len(), 1);
    assert_eq!(txt_batch.row_li[0][0], Some(b"post-a".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
