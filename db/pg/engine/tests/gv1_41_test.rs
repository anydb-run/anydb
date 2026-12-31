//! Regression tests for GV1_41: EngineCtx-scoped table locks, batched guard_commit,
//! lexical DDL identifier parsing, strict partition modulus/bytea/decimal handling.

use core::str::from_utf8;
use std::{error::Error, rc::Rc};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_partition::{DecimalKey, PartValue};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgRoleRecord,
  auth::try_auth_lookup,
  tier2::{DecimalKeyErr, parse_decimal_key, try_datum_to_part_value, try_parse_decimal_key},
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

async fn exec_sql(
  sess: &mut support::MockSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn Error>> {
  let abort = AbortSource::new();
  let out_li = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        let mut parsed = Vec::with_capacity(row.len());
        for cell in row.iter() {
          let val = cell
            .as_ref()
            .and_then(|raw| from_utf8(raw).ok())
            .map(str::to_owned);
          parsed.push(val);
        }
        rows.push(parsed);
      }
    }
  }
  Ok(rows)
}

async fn exec_err(sess: &mut support::MockSession, sql: &str) -> Result<String, Box<dyn Error>> {
  let abort = AbortSource::new();
  match sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected SQL failure for: {sql}").into()),
    Err(diag) => Ok(format!("{} ({})", diag.message, diag.sqlstate)),
  }
}

async fn open_session(
  engine: &Rc<support::MockEngine>,
  name: &str,
) -> Result<(support::MockSession, TenantMeta, DatabaseMeta, PgRoleRecord), Box<dyn Error>> {
  let (org, db, role) = engine
    .seed(name, name, "postgres", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())?.identity;
  let mut sess = EmbedSqlSession::new(Rc::clone(engine), auth);
  sess.set_backend_pid(1);
  Ok((sess, org, db, role))
}

#[test]
fn gv1_41_decimal_key_and_datum_conversion_reject_oversized_explicitly() -> TestResult {
  assert_eq!(
    parse_decimal_key("-12.340"),
    Some(DecimalKey::new(-1234, 2))
  );
  assert_eq!(
    try_parse_decimal_key("1.000000000000000000000000000000000000000000"),
    Ok(DecimalKey::new(1, 0))
  );
  assert_eq!(try_parse_decimal_key("1e4"), Ok(DecimalKey::new(10_000, 0)));
  assert_eq!(
    try_parse_decimal_key("abc"),
    Err(DecimalKeyErr::InvalidSyntax)
  );
  let huge = "9".repeat(45);
  assert_eq!(try_parse_decimal_key(&huge), Err(DecimalKeyErr::OutOfRange));

  let big_num: SqlDecimal = huge.parse()?;
  let datum_big = OwnedDatum::Numeric(big_num);
  let err = try_datum_to_part_value(&datum_big).expect_err("oversized decimal must fail");
  assert!(err.to_string().contains("128-bit DecimalKey"));

  let err_nan =
    try_datum_to_part_value(&OwnedDatum::Numeric(SqlDecimal::NaN)).expect_err("NaN must fail");
  assert!(err_nan.to_string().contains("non-finite"));

  let small_neg_scale = OwnedDatum::Numeric(SqlDecimal::small(42, -3));
  assert_eq!(
    try_datum_to_part_value(&small_neg_scale)?,
    PartValue::Decimal(DecimalKey::new(42_000, 0))
  );
  Ok(())
}

#[test]
fn gv1_41_ddl_generated_ident_lexing_and_partition_validation() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (mut sess, ..) = open_session(&engine, "gv1_41_ddl").await?;

    // String literal mentioning another generated column name must be allowed,
    // while an actual identifier reference still rejects with 42P17.
    exec_sql(
      &mut sess,
      "CREATE TABLE gen_lit (a int, g1 int GENERATED ALWAYS AS (a + 1) STORED, \
       g2 text GENERATED ALWAYS AS ('g1') STORED);",
    )
    .await?;
    let bad_gen = exec_err(
      &mut sess,
      "CREATE TABLE gen_ref (a int, g1 int GENERATED ALWAYS AS (a + 1) STORED, \
       g2 int GENERATED ALWAYS AS (g1 + 1) STORED);",
    )
    .await?;
    assert!(bad_gen.contains("42P17"), "unexpected error: {bad_gen}");

    // LIKE copying generated expression preserves string literals matching source table name.
    exec_sql(
      &mut sess,
      "CREATE TABLE like_src (a int, tag text GENERATED ALWAYS AS ('like_src') STORED); \
       CREATE TABLE like_dst (LIKE like_src INCLUDING GENERATED);",
    )
    .await?;
    exec_sql(&mut sess, "INSERT INTO like_dst (a) VALUES (7);").await?;
    let rows = exec_sql(&mut sess, "SELECT tag FROM like_dst;").await?;
    assert_eq!(rows, vec![vec![Some(String::from("like_src"))]]);

    // Illegal hash partition modulus/remainder must error rather than degrade silently.
    let bad_mod = exec_err(
      &mut sess,
      "CREATE TABLE p_bad_mod (id int) PARTITION BY HASH (id) PARTITIONS 0;",
    )
    .await?;
    assert!(bad_mod.contains("22023"), "unexpected error: {bad_mod}");

    exec_sql(
      &mut sess,
      "CREATE TABLE p_hash (id int) PARTITION BY HASH (id);",
    )
    .await?;
    let bad_rem = exec_err(
      &mut sess,
      "CREATE TABLE p_hash_bad PARTITION OF p_hash FOR VALUES WITH (MODULUS 2, REMAINDER 2);",
    )
    .await?;
    assert!(bad_rem.contains("22023"), "unexpected error: {bad_rem}");

    // Bytea partition bounds decode hex via pg_bytea and route accurately.
    exec_sql(
      &mut sess,
      "CREATE TABLE p_bytes (k bytea, v int) PARTITION BY LIST (k); \
       CREATE TABLE p_bytes_ab PARTITION OF p_bytes FOR VALUES IN (E'\\\\xdeadbeef');",
    )
    .await?;
    exec_sql(
      &mut sess,
      "INSERT INTO p_bytes VALUES (E'\\\\xdeadbeef', 99);",
    )
    .await?;
    let routed = exec_sql(&mut sess, "SELECT v FROM p_bytes_ab;").await?;
    assert_eq!(routed, vec![vec![Some(String::from("99"))]]);

    // Whitespace between complete hex pairs is accepted in partition bounds.
    exec_sql(
      &mut sess,
      "CREATE TABLE p_bytes_spaced (k bytea, v int) PARTITION BY LIST (k); \
       CREATE TABLE p_bytes_spaced_dead PARTITION OF p_bytes_spaced FOR VALUES IN (E'\\\\xde ad\\tbe\\r\\n ef');",
    )
    .await?;
    exec_sql(
      &mut sess,
      "INSERT INTO p_bytes_spaced VALUES (E'\\\\xdeadbeef', 100);",
    )
    .await?;
    let spaced = exec_sql(&mut sess, "SELECT v FROM p_bytes_spaced_dead;").await?;
    assert_eq!(spaced, vec![vec![Some(String::from("100"))]]);
    let bad_spaced = exec_err(
      &mut sess,
      "CREATE TABLE p_bytes_bad PARTITION OF p_bytes_spaced FOR VALUES IN (E'\\\\xd eadbeef');",
    )
    .await?;
    assert!(bad_spaced.contains("22023"), "unexpected error: {bad_spaced}");

    // Oversized decimal partition bound fails deterministically with 22003.
    exec_sql(
      &mut sess,
      "CREATE TABLE p_dec (d numeric) PARTITION BY LIST (d);",
    )
    .await?;
    let huge = "9".repeat(45);
    let bad_dec = exec_err(
      &mut sess,
      &format!("CREATE TABLE p_dec_huge PARTITION OF p_dec FOR VALUES IN ({huge});"),
    )
    .await?;
    assert!(bad_dec.contains("22003"), "unexpected error: {bad_dec}");
    Ok(())
  }))
}

#[test]
fn gv1_41_engine_ctx_table_locks_isolated_and_batched_commit() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let e1 = Rc::new(support::mock_engine(&cfg)?);
    let e2 = Rc::new(support::mock_engine(&cfg)?);
    let (mut s1, org1, db1, role1) = open_session(&e1, "gv1_41_l1").await?;
    let (mut s2, ..) = open_session(&e2, "gv1_41_l2").await?;

    exec_sql(&mut s1, "CREATE TABLE t1 (id int PRIMARY KEY);").await?;
    exec_sql(&mut s1, "CREATE TABLE t2 (id int PRIMARY KEY);").await?;
    exec_sql(&mut s2, "CREATE TABLE t1 (id int PRIMARY KEY);").await?;

    let auth1b = try_auth_lookup(org1, db1, role1)?.identity;
    let mut s1b = EmbedSqlSession::new(Rc::clone(&e1), auth1b);
    s1b.set_backend_pid(2);

    // Both engines share session pid=1; locking in e1 must conflict with sibling
    // session s1b on e1 while staying completely isolated from e2 (also pid=1).
    exec_sql(&mut s1, "BEGIN;").await?;
    exec_sql(&mut s1, "LOCK TABLE t1 IN SHARE MODE;").await?;
    exec_sql(&mut s1, "LOCK TABLE t2 IN EXCLUSIVE MODE;").await?;

    exec_sql(&mut s1b, "BEGIN;").await?;
    let conflict_t1 = exec_err(&mut s1b, "LOCK TABLE t1 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    assert!(
      conflict_t1.contains("55P03"),
      "expected lock conflict on t1 within e1: {conflict_t1}"
    );
    exec_sql(&mut s1b, "ROLLBACK;").await?;

    // ACCESS SHARE does not conflict with EXCLUSIVE, so it must succeed and be
    // released by ROLLBACK before probing the conflicting ROW SHARE mode.
    exec_sql(&mut s1b, "BEGIN;").await?;
    exec_sql(&mut s1b, "LOCK TABLE t2 IN ACCESS SHARE MODE NOWAIT;").await?;
    exec_sql(&mut s1b, "ROLLBACK;").await?;

    exec_sql(&mut s1b, "BEGIN;").await?;
    let conflict_t2 = exec_err(&mut s1b, "LOCK TABLE t2 IN ROW SHARE MODE NOWAIT;").await?;
    assert!(
      conflict_t2.contains("55P03"),
      "expected lock conflict on t2 within e1: {conflict_t2}"
    );
    exec_sql(&mut s1b, "ROLLBACK;").await?;

    exec_sql(&mut s2, "BEGIN;").await?;
    exec_sql(&mut s2, "LOCK TABLE t1 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    exec_sql(&mut s2, "COMMIT;").await?;

    exec_sql(&mut s1, "INSERT INTO t1 VALUES (1);").await?;
    exec_sql(&mut s1, "INSERT INTO t2 VALUES (2);").await?;
    exec_sql(&mut s1, "COMMIT;").await?;

    assert_eq!(
      exec_sql(&mut s1b, "SELECT id FROM t1;").await?,
      vec![vec![Some(String::from("1"))]]
    );
    assert_eq!(
      exec_sql(&mut s1b, "SELECT id FROM t2;").await?,
      vec![vec![Some(String::from("2"))]]
    );
    exec_sql(&mut s1b, "BEGIN;").await?;
    exec_sql(&mut s1b, "LOCK TABLE t1 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    exec_sql(&mut s1b, "LOCK TABLE t2 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    exec_sql(&mut s1b, "COMMIT;").await?;

    // Dropping an active lock holder cleans up its table locks in e1 so s1b can lock immediately.
    exec_sql(&mut s1, "BEGIN;").await?;
    exec_sql(&mut s1, "LOCK TABLE t1 IN SHARE MODE;").await?;
    exec_sql(&mut s1b, "BEGIN;").await?;
    let pre_drop = exec_err(&mut s1b, "LOCK TABLE t1 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    assert!(
      pre_drop.contains("55P03"),
      "expected active s1 lock to block s1b before drop: {pre_drop}"
    );
    exec_sql(&mut s1b, "ROLLBACK;").await?;
    drop(s1);

    exec_sql(&mut s1b, "BEGIN;").await?;
    exec_sql(&mut s1b, "LOCK TABLE t1 IN ACCESS EXCLUSIVE MODE NOWAIT;").await?;
    exec_sql(&mut s1b, "COMMIT;").await?;
    drop(s1b);
    drop(s2);
    Ok(())
  }))
}
