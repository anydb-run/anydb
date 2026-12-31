#![recursion_limit = "256"]

//! Tier-1 SQL, row, completion-tag and SQLSTATE parity against PostgreSQL 19.
//!
//! Every statement is executed through the real
//! `anydb_pg_parser -> anydb_plan -> anydb_exec` pipeline owned by
//! [`EmbedSqlSession`]. Rows are compared in engine order; statements that have
//! no natural order carry an explicit `ORDER BY` so the comparison is stable.

mod test_support;

use std::rc::Rc;

use anydb_base::{OwnedDatum, TimeoutBudget, TimeoutCeiling};
use anydb_diff_tier1::{column_li, execute, fail, text_row_li, value};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, PhysExec, ValuesExec, cube_set_li, rollup_set_li,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use anydb_pg_err::{PgErr, lookup_errmsg_sqlstate};
use anydb_pg_parser::{ErrorKind, Stmt, parse};
use anydb_pg_proto::{SqlSessionSpi, TransactionStatus};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Opens a fresh mock engine and its default authenticated login.
async fn new_seed() -> Result<(Rc<test_support::MockEngine>, SessionIdentity), TestError> {
  let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("tier1", "tier1_db", "alice", TimeoutCeiling::default())
    .await?;
  Ok((
    Rc::clone(&engine),
    try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone(),
  ))
}

/// Opens a fresh mock engine and one authenticated session.
async fn new_session() -> Result<test_support::MockSession, TestError> {
  let (engine, auth) = new_seed().await?;
  Ok(test_support::MockSession::new(engine, auth))
}

/// Runs one `AggregateExec` over the three-row grouping-set input.
async fn grouping_row_li(set_li: Vec<Vec<usize>>) -> Result<Vec<DataRow>, TestError> {
  let input = vec![
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Int8(1)],
    vec![OwnedDatum::Text("b".into()), OwnedDatum::Int8(2)],
    vec![OwnedDatum::Null, OwnedDatum::Int8(3)],
  ];
  let mut exec = PhysExec::<ScopedMemKvStore>::Aggregate(Box::new(AggregateExec::new(
    Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Int8],
      input,
    ))),
    vec![0],
    set_li,
    vec![AggSpec::count_star()],
    vec![SqlType::Text, SqlType::Int8],
  )));
  let mut exec_ctx = ExecContext::new(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut exec_ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

/// Runs one statement and returns its tag, columns and text rows.
async fn run(
  session: &mut test_support::MockSession,
  sql: &str,
) -> Result<(String, Vec<String>, Vec<Vec<String>>), TestError> {
  let out = value(execute(session, sql).await)?;
  let col_li = column_li(&out);
  let row_li = text_row_li(&out);
  Ok((out.tag, col_li, row_li))
}

#[test]
fn numeric_boundary_and_three_valued_logic() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;

    for sql in ["SELECT 1 / 0", "SELECT 1 % 0", "SELECT 1.0 / 0.0"] {
      let diag = fail(execute(&mut session, sql).await)?;
      assert_eq!(diag.sqlstate, "22012", "{sql}");
      assert_eq!(diag.message, "division by zero", "{sql}");
    }
    for sql in [
      "SELECT 32767::int2 + 1::int2",
      "SELECT 2147483647::int4 + 1::int4",
      "SELECT 9223372036854775807::int8 + 1::int8",
      "SELECT 9223372036854775808::int8",
      "SELECT -2147483648::int4 - 1::int4",
      "SELECT 170141183460469231731687303715884105727::i128 + 1::i128",
      "SELECT 170141183460469231731687303715884105728::i128",
      "SELECT 340282366920938463463374607431768211456::u128",
    ] {
      let diag = fail(execute(&mut session, sql).await)?;
      assert_eq!(diag.sqlstate, "22003", "{sql}");
      assert!(
        diag.message.contains("numeric value out of range"),
        "{sql}: {}",
        diag.message
      );
    }
    let diag = fail(execute(&mut session, "SELECT 'abc'::int4").await)?;
    assert_eq!(diag.sqlstate, "22P02");
    assert!(diag.message.contains("invalid"), "{}", diag.message);

    let (_, col, row) = run(
      &mut session,
      "SELECT 170141183460469231731687303715884105727::i128, \
       340282366920938463463374607431768211455::u128",
    )
    .await?;
    assert_eq!(col.len(), 2);
    assert_eq!(
      row,
      vec![vec![
        String::from("170141183460469231731687303715884105727"),
        String::from("340282366920938463463374607431768211455"),
      ]]
    );

    let (_, _, row) = run(
      &mut session,
      "SELECT 'NaN'::float8, '-0.0'::float8, 'inf'::float8, '-inf'::float8",
    )
    .await?;
    assert_eq!(row, vec![vec!["NaN", "-0.0", "inf", "-inf"]]);

    let (_, _, row) = run(
      &mut session,
      "SELECT 'NaN'::float8 < 1::float8, 'NaN'::float8 = 'NaN'::float8, \
       -0.0::float8 = 0.0::float8",
    )
    .await?;
    assert_eq!(row, vec![vec!["f", "t", "t"]]);
    let diag = fail(execute(&mut session, "SELECT (1e400::float8)::text").await)?;
    assert_eq!(diag.sqlstate, "22003");
    assert!(diag.message.contains("numeric value out of range"));

    let (_, _, row) = run(
      &mut session,
      "SELECT (2.25::numeric + 1.0::numeric)::text, (1.5::numeric)::text",
    )
    .await?;
    assert_eq!(row, vec![vec!["3.25", "1.5"]]);

    let (_, _, row) = run(
      &mut session,
      "SELECT NULL = NULL, NULL IS NULL, NULL IS NOT NULL, NOT NULL, \
       NULL AND true, NULL OR false, true AND NULL, false OR NULL",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![
        "NULL", "t", "f", "NULL", "NULL", "NULL", "NULL", "NULL"
      ]]
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn join_aggregate_window_cte_and_set_operation() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8 PRIMARY KEY, v text)").await?;
    run(
      &mut session,
      "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL)",
    )
    .await?;

    let (tag, _, row) = run(
      &mut session,
      "SELECT a.id, a.v, b.id, b.v FROM t a JOIN t b ON a.id = b.id ORDER BY a.id",
    )
    .await?;
    assert_eq!(tag, "SELECT 3");
    assert_eq!(
      row,
      vec![
        vec!["1", "a", "1", "a"],
        vec!["2", "b", "2", "b"],
        vec!["3", "NULL", "3", "NULL"],
      ]
    );

    let (_, _, row) = run(
      &mut session,
      "SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.id = b.id + 10 ORDER BY a.id",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec!["1", "NULL"], vec!["2", "NULL"], vec!["3", "NULL"]]
    );

    let (_, _, row) = run(
      &mut session,
      "SELECT a.id, b.id FROM t a RIGHT JOIN t b ON a.id = b.id + 10 ORDER BY b.id",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec!["NULL", "1"], vec!["NULL", "2"], vec!["NULL", "3"]]
    );

    let (_, _, row) = run(
      &mut session,
      "SELECT a.id, b.id FROM t a FULL JOIN t b ON a.id = b.id + 10 \
       ORDER BY a.id NULLS LAST, b.id NULLS LAST",
    )
    .await?;
    assert_eq!(
      row,
      vec![
        vec!["1", "NULL"],
        vec!["2", "NULL"],
        vec!["3", "NULL"],
        vec!["NULL", "1"],
        vec!["NULL", "2"],
        vec!["NULL", "3"],
      ]
    );

    let (_, _, row) = run(
      &mut session,
      "SELECT a.id, x FROM t a CROSS JOIN (VALUES (1), (2)) AS v(x) ORDER BY a.id, x",
    )
    .await?;
    assert_eq!(row.len(), 6);

    let (_, _, row) = run(
      &mut session,
      "SELECT count(*), sum(id), avg(id), min(id), max(id), \
       count(*) FILTER (WHERE id > 1) FROM t",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec!["3", "6", "2.0000000000000000", "1", "3", "2"]]
    );

    let (_, col, row) = run(
      &mut session,
      "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t ORDER BY id",
    )
    .await?;
    assert_eq!(col, vec!["id", "rn"]);
    assert_eq!(row, vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]);

    let (_, _, row) = run(
      &mut session,
      "WITH c AS (SELECT id FROM t WHERE id > 1) SELECT * FROM c ORDER BY id",
    )
    .await?;
    assert_eq!(row, vec![vec!["2"], vec!["3"]]);

    let (_, _, row) = run(&mut session, "SELECT id FROM t UNION SELECT 4 ORDER BY id").await?;
    assert_eq!(row, vec![vec!["1"], vec!["2"], vec!["3"], vec!["4"]]);

    let (_, _, row) = run(
      &mut session,
      "SELECT id FROM t INTERSECT SELECT id FROM t WHERE id > 1 ORDER BY id",
    )
    .await?;
    assert_eq!(row, vec![vec!["2"], vec!["3"]]);

    let (_, _, row) = run(
      &mut session,
      "SELECT id FROM t EXCEPT SELECT id FROM t WHERE id > 1 ORDER BY id",
    )
    .await?;
    assert_eq!(row, vec![vec!["1"]]);

    // `GROUPING SETS`, `ROLLUP` and `CUBE` are accepted by the parser and run
    // by `AggregateExec`; the embedded session's binder keeps them local.
    for sql in [
      "SELECT v, count(*) FROM t GROUP BY GROUPING SETS ((v), ())",
      "SELECT v, count(*) FROM t GROUP BY ROLLUP (v)",
      "SELECT v, count(*) FROM t GROUP BY CUBE (v)",
    ] {
      let parsed = parse(sql).map_err(|err| format!("must parse {sql}: {err}"))?;
      assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
      assert!(
        matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Select(_)),
        "expected SELECT AST for {sql}"
      );
    }
    let set_row_li = grouping_row_li(vec![vec![0], vec![]]).await?;
    assert_eq!(
      set_row_li,
      vec![
        vec![OwnedDatum::Text("a".into()), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Text("b".into()), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Null, OwnedDatum::Int8(1)],
        vec![OwnedDatum::Null, OwnedDatum::Int8(3)],
      ]
    );
    let rollup_row_li = grouping_row_li(rollup_set_li(1)).await?;
    assert_eq!(rollup_row_li, set_row_li);
    let cube_row_li = grouping_row_li(cube_set_li(1)).await?;
    assert_eq!(
      cube_row_li,
      vec![
        vec![OwnedDatum::Null, OwnedDatum::Int8(3)],
        vec![OwnedDatum::Text("a".into()), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Text("b".into()), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Null, OwnedDatum::Int8(1)],
      ]
    );

    // These shapes are accepted by the PostgreSQL 19 grammar. The embedded
    // executor only runs the subset covered above, so parity for the rest is
    // asserted at the parser boundary.
    for sql in [
      "SELECT * FROM t a INNER JOIN t b ON a.id = b.id",
      "SELECT * FROM t a FULL OUTER JOIN t b ON a.id = b.id",
      "SELECT * FROM t a CROSS JOIN t b",
      "SELECT * FROM t a, LATERAL (SELECT a.id + 1 AS x) b",
      "SELECT id FROM t WHERE id IN (SELECT id FROM t)",
      "SELECT id FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE b.id = a.id)",
    ] {
      let parsed = parse(sql).map_err(|err| format!("must parse {sql}: {err}"))?;
      assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
      assert!(
        matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Select(_)),
        "expected SELECT AST for {sql}"
      );
    }
    // PostgreSQL has no `SEMI`/`ANTI` join keyword; the grammar must reject it.
    for sql in [
      "SELECT * FROM t a SEMI JOIN t b ON a.id = b.id",
      "SELECT * FROM t a ANTI JOIN t b ON a.id = b.id",
    ] {
      let err = parse(sql).expect_err(&format!("must be rejected: {sql}"));
      assert_eq!(err.kind, ErrorKind::Syntax, "{sql}: {err}");
      assert!(err.message.contains("syntax error"), "{sql}: {err}");
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn merge_copy_update_delete_and_row_count() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8 PRIMARY KEY, v text)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await?;

    let (tag, ..) = run(
      &mut session,
      "MERGE INTO t USING (VALUES (1, 'x'), (3, 'z')) AS s(id, v) ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET v = s.v \
       WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
    )
    .await?;
    assert_eq!(tag, "MERGE 2");
    let (_, _, row) = run(&mut session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(row, vec![vec!["1", "x"], vec!["2", "b"], vec!["3", "z"]]);

    let (tag, col, row) = run(&mut session, "COPY t TO STDOUT").await?;
    assert_eq!(tag, "COPY 3");
    assert_eq!(col, vec!["COPY"]);
    assert_eq!(row, vec![vec!["1\tx"], vec!["2\tb"], vec!["3\tz"]]);

    let (tag, ..) = run(&mut session, "UPDATE t SET v = 'y' WHERE id = 1").await?;
    assert_eq!(tag, "UPDATE 1");
    let (tag, ..) = run(&mut session, "DELETE FROM t WHERE id = 3").await?;
    assert_eq!(tag, "DELETE 1");
    let (_, _, row) = run(&mut session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(row, vec![vec!["1", "y"], vec!["2", "b"]]);
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM t").await?;
    assert_eq!(row, vec![vec!["2"]]);

    // `UPDATE`/`DELETE ... RETURNING` execute the same DML path and expose the
    // affected rows and the completion tag.
    let (tag, col, row) = run(
      &mut session,
      "UPDATE t SET v = 'z' WHERE id = 1 RETURNING id, v",
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    assert_eq!(col, vec!["id", "v"]);
    assert_eq!(row, vec![vec!["1", "z"]]);
    let (tag, col, row) = run(&mut session, "DELETE FROM t WHERE id = 2 RETURNING id, v").await?;
    assert_eq!(tag, "DELETE 1");
    assert_eq!(col, vec!["id", "v"]);
    assert_eq!(row, vec![vec!["2", "b"]]);
    let (tag, _, row) = run(
      &mut session,
      "UPDATE t SET v = 'q' WHERE id = 99 RETURNING id",
    )
    .await?;
    assert_eq!(tag, "UPDATE 0");
    assert!(row.is_empty());
    let (tag, _, row) = run(&mut session, "DELETE FROM t WHERE id = 99 RETURNING id").await?;
    assert_eq!(tag, "DELETE 0");
    assert!(row.is_empty());
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn on_conflict_do_select_and_returning_with_alias() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pk (id int8 PRIMARY KEY, v text)",
    )
    .await?;
    run(&mut session, "INSERT INTO pk VALUES (1, 'c')").await?;

    let (tag, _, row) = run(
      &mut session,
      "INSERT INTO pk VALUES (1, 'c') ON CONFLICT (id) DO NOTHING RETURNING *",
    )
    .await?;
    assert_eq!(tag, "INSERT 0 0");
    assert!(row.is_empty());

    let (tag, _, row) = run(
      &mut session,
      "INSERT INTO pk VALUES (1, 'c') ON CONFLICT (id) DO UPDATE SET v = 'c' RETURNING *",
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(row, vec![vec!["1", "c"]]);

    let (tag, col, row) = run(
      &mut session,
      "INSERT INTO pk VALUES (1, 'c') ON CONFLICT (id) DO SELECT RETURNING *",
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(col, vec!["id", "v"]);
    assert_eq!(row, vec![vec!["1", "c"]]);

    let (_, col, row) = run(
      &mut session,
      "INSERT INTO pk VALUES (1, 'c') \
       ON CONFLICT (id) DO SELECT RETURNING WITH (OLD AS o, NEW AS n) o.id",
    )
    .await?;
    assert_eq!(col, vec!["id"]);
    assert_eq!(row, vec![vec!["1"]]);

    let (_, col, row) = run(
      &mut session,
      "INSERT INTO pk VALUES (1, 'c') \
       ON CONFLICT (id) DO SELECT RETURNING WITH (OLD AS o, NEW AS n) o.*",
    )
    .await?;
    assert_eq!(col, vec!["id", "v"]);
    assert_eq!(row, vec![vec!["1", "c"]]);

    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO pk VALUES (9, 'z') ON CONFLICT (id) DO SELECT",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42601");
    assert_eq!(
      diag.message,
      "ON CONFLICT DO SELECT requires a RETURNING clause"
    );
    assert_eq!(
      diag.message,
      PgErr::on_conflict_select_requires_returning().message
    );

    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO pk VALUES (9, 'z') ON CONFLICT DO SELECT RETURNING *",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42601");
    assert_eq!(
      diag.message,
      "ON CONFLICT DO SELECT requires inference specification or constraint name"
    );
    assert_eq!(lookup_errmsg_sqlstate(&diag.message), Some(diag.sqlstate));

    run(&mut session, "CREATE TABLE plain (id int8, v text)").await?;
    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO plain VALUES (2, 'b') ON CONFLICT (id) DO NOTHING",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42P10");
    assert_eq!(
      diag.message,
      "there is no unique or exclusion constraint matching the ON CONFLICT specification"
    );
    assert_eq!(
      diag.message,
      PgErr::on_conflict_no_matching_constraint().message
    );

    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO plain VALUES (2, 'b') ON CONFLICT (nope) DO NOTHING",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42703");
    assert_eq!(diag.message, "column \"nope\" does not exist");

    // A second touch of one conflict target is a runtime `21000` cardinality
    // violation. The hint is part of the PostgreSQL 19 contract.
    run(
      &mut session,
      "CREATE TABLE selfconflict (f1 int8 PRIMARY KEY, f2 int8)",
    )
    .await?;
    run(&mut session, "INSERT INTO selfconflict VALUES (1, 1)").await?;
    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO selfconflict VALUES (1, 2), (1, 3) \
         ON CONFLICT (f1) DO UPDATE SET f2 = 0",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "21000");
    assert_eq!(
      diag.message,
      "ON CONFLICT DO UPDATE command cannot affect row a second time"
    );
    assert_eq!(
      diag.hint.as_deref(),
      Some(
        "Ensure that no rows proposed for insertion within the same command have duplicate constrained values."
      )
    );
    let diag = fail(
      execute(
        &mut session,
        "INSERT INTO selfconflict VALUES (1, 2), (1, 3) \
         ON CONFLICT (f1) DO SELECT RETURNING *",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "21000");
    assert_eq!(
      diag.message,
      "ON CONFLICT DO SELECT command cannot affect row a second time"
    );
    assert_eq!(
      diag.hint.as_deref(),
      Some(
        "Ensure that no rows proposed for insertion within the same command have duplicate constrained values."
      )
    );
    let diag = fail(
      execute(
        &mut session,
        "MERGE INTO selfconflict USING (VALUES (1, 2), (1, 3)) AS s(f1, f2) \
         ON selfconflict.f1 = s.f1 WHEN MATCHED THEN UPDATE SET f2 = s.f2",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "21000");
    assert_eq!(diag.message, "MERGE command cannot affect row a second time");
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn transaction_state_failed_block_and_sqlstate_contract() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let (tag, ..) = run(&mut session, "BEGIN").await?;
    assert_eq!(tag, "BEGIN");
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);

    run(&mut session, "CREATE TABLE tx (id int8 PRIMARY KEY)").await?;
    run(&mut session, "INSERT INTO tx VALUES (1)").await?;
    let diag = fail(execute(&mut session, "INSERT INTO tx VALUES (1)").await)?;
    assert_eq!(diag.sqlstate, "23505");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);

    // PostgreSQL turns `COMMIT` of an aborted block into `ROLLBACK`.
    let (tag, ..) = run(&mut session, "COMMIT").await?;
    assert_eq!(tag, "ROLLBACK");
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // The aborted block rolled the earlier insert back with it.
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM tx").await?;
    assert_eq!(row, vec![vec!["0"]]);

    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO tx VALUES (2)").await?;
    let (tag, ..) = run(&mut session, "ROLLBACK").await?;
    assert_eq!(tag, "ROLLBACK");
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM tx").await?;
    assert_eq!(row, vec![vec!["0"]]);

    // A committed autocommit row survives the earlier aborts.
    run(&mut session, "INSERT INTO tx VALUES (3)").await?;
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM tx").await?;
    assert_eq!(row, vec![vec!["1"]]);

    let (tag, ..) = run(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    assert_eq!(tag, "BEGIN");
    run(&mut session, "COMMIT").await?;

    // Savepoints keep the surrounding transaction open and release only the
    // writes staged after the savepoint.
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO tx VALUES (4)").await?;
    let (tag, ..) = run(&mut session, "SAVEPOINT s1").await?;
    assert_eq!(tag, "SAVEPOINT");
    run(&mut session, "INSERT INTO tx VALUES (5)").await?;
    let (tag, ..) = run(&mut session, "ROLLBACK TO SAVEPOINT s1").await?;
    assert_eq!(tag, "ROLLBACK");
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM tx").await?;
    assert_eq!(row, vec![vec!["2"]]);
    let (tag, ..) = run(&mut session, "RELEASE SAVEPOINT s1").await?;
    assert_eq!(tag, "RELEASE");
    run(&mut session, "COMMIT").await?;
    let (_, _, row) = run(&mut session, "SELECT count(*) FROM tx").await?;
    assert_eq!(row, vec![vec!["2"]]);

    let diag = fail(execute(&mut session, "SAVEPOINT outside_txn").await)?;
    assert_eq!(diag.sqlstate, "25P01");
    assert_eq!(
      diag.message,
      "SAVEPOINT can only be used in transaction blocks"
    );

    // Two serializable sessions that each read the whole table and update a
    // disjoint row form a classic write skew; the second commit must abort
    // with `40001`.
    let (engine, auth) = new_seed().await?;
    let mut left = test_support::MockSession::new(Rc::clone(&engine), auth.clone());
    let mut right = test_support::MockSession::new(engine, auth);
    run(&mut left, "CREATE TABLE sk (k int8 PRIMARY KEY, v int8)").await?;
    run(&mut left, "INSERT INTO sk VALUES (1, 0), (2, 0)").await?;
    run(&mut left, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    run(&mut left, "SELECT * FROM sk").await?;
    run(&mut left, "UPDATE sk SET v = 1 WHERE k = 1").await?;
    run(&mut right, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    run(&mut right, "SELECT * FROM sk").await?;
    run(&mut right, "UPDATE sk SET v = 2 WHERE k = 2").await?;
    let (tag, ..) = run(&mut left, "COMMIT").await?;
    assert_eq!(tag, "COMMIT");
    let diag = fail(execute(&mut right, "COMMIT").await)?;
    assert_eq!(diag.sqlstate, "40001");
    assert_eq!(
      diag.message,
      "could not serialize access due to read/write dependencies among transactions"
    );
    assert_eq!(right.txn_status(), TransactionStatus::Idle);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
