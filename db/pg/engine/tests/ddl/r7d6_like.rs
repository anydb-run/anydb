//! Regression coverage for card `fd1_11`: `CREATE TABLE ... (LIKE source)`
//! column placement, option copying and failure isolation.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{boxed, exec, expect_sqlstate, text_li};
use crate::support::{self, MockEngine, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn setup(
  org: &str,
  db: &str,
) -> Result<(Rc<MockEngine>, MockSession, OrgId, DatabaseId), Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org_meta, db_meta, role) = engine
    .seed(org, db, "alice", TimeoutCeiling::default())
    .await
    .map_err(boxed)?;
  let org_id = OrgId::new(org_meta.tenant_id);
  let db_id = db_meta.db_id;
  let auth = try_auth_lookup(org_meta, db_meta, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((
    Rc::clone(&engine),
    EmbedSqlSession::new(engine, auth),
    org_id,
    db_id,
  ))
}

async fn scalar(session: &mut MockSession, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let mut value_li = text_li(session, sql).await?;
  value_li
    .pop()
    .ok_or_else(|| format!("{sql} returned no row").into())
}

async fn expect_state(
  session: &mut MockSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected SQLSTATE failure for {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

fn attribute_sql(table: &str, column: &str) -> String {
  format!(
    "SELECT {column} FROM pg_attribute \
     WHERE attrelid = '{table}'::regclass AND attnum > 0 AND NOT attisdropped \
     ORDER BY attnum"
  )
}

#[test]
fn like_columns_keep_declaration_position_and_resolution_rules() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut s, _org, _db) = setup("r7d6_like_pos_org", "r7d6_like_pos_db").await?;
    exec(&mut s, "CREATE TABLE p (a int, b text NOT NULL)").await?;
    exec(&mut s, "CREATE TABLE lk_only (LIKE p)").await?;
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_only", "attname")).await?,
      vec![String::from("a"), String::from("b")]
    );
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_only", "attnum")).await?,
      vec![String::from("1"), String::from("2")]
    );

    // A `LIKE` element keeps its own declaration position.
    exec(&mut s, "CREATE TABLE lk_mid (head text, LIKE p, tail int)").await?;
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_mid", "attname")).await?,
      vec![
        String::from("head"),
        String::from("a"),
        String::from("b"),
        String::from("tail")
      ]
    );
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_mid", "attnum")).await?,
      vec![
        String::from("1"),
        String::from("2"),
        String::from("3"),
        String::from("4")
      ]
    );

    // Two `LIKE` elements may reference different sources.
    exec(&mut s, "CREATE TABLE p2 (c int)").await?;
    exec(&mut s, "CREATE TABLE lk_pair (LIKE p, LIKE p2)").await?;
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_pair", "attname")).await?,
      vec![String::from("a"), String::from("b"), String::from("c")]
    );
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_pair", "attnum")).await?,
      vec![String::from("1"), String::from("2"), String::from("3")]
    );

    // The statement search path resolves the source schema.
    exec(&mut s, "CREATE SCHEMA srcs").await?;
    exec(&mut s, "CREATE TABLE srcs.sp (x int)").await?;
    exec(&mut s, "SET search_path TO srcs, public").await?;
    exec(&mut s, "CREATE TABLE public.lk_schema (LIKE sp)").await?;
    exec(&mut s, "SET search_path TO public").await?;
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_schema", "attname")).await?,
      vec![String::from("x")]
    );

    // A missing source relation and a view source keep their own diagnostics.
    exec(&mut s, "CREATE VIEW lv AS SELECT 1 AS v").await?;
    expect_sqlstate(
      &mut s,
      "CREATE TABLE lk_missing (LIKE no_such_src)",
      "42P01",
    )
    .await?;
    expect_sqlstate(&mut s, "CREATE TABLE lk_view (LIKE lv)", "42809").await?;
    for name in ["lk_missing", "lk_view"] {
      assert_eq!(
        scalar(
          &mut s,
          &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'")
        )
        .await?,
        "0",
        "{name} must not publish a relation"
      );
    }

    // A repeated source column is a duplicate column error.
    expect_sqlstate(&mut s, "CREATE TABLE lk_dup (a int, LIKE p)", "42701").await?;
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_class WHERE relname = 'lk_dup'"
      )
      .await?,
      "0"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn like_options_control_defaults_constraints_generated_identity_and_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut s, _org, _db) = setup("r7d6_like_opt_org", "r7d6_like_opt_db").await?;
    exec(
      &mut s,
      "CREATE TABLE ls (\
         id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,\
         u int UNIQUE,\
         n int NOT NULL DEFAULT 5,\
         g int GENERATED ALWAYS AS (n * 2) STORED,\
         c int CHECK (c > 0))",
    )
    .await?;
    exec(&mut s, "CREATE UNIQUE INDEX ls_n_idx ON ls (n)").await?;

    // Without any option only the column shape and `NOT NULL` are copied.
    exec(&mut s, "CREATE TABLE lk_plain (LIKE ls)").await?;
    assert_eq!(
      text_li(
        &mut s,
        "SELECT attname FROM pg_attribute \
         WHERE attrelid = 'lk_plain'::regclass AND attnum > 0 AND NOT attisdropped \
         AND attnotnull ORDER BY attnum"
      )
      .await?,
      vec![String::from("id"), String::from("n")]
    );
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_attrdef WHERE adrelid = 'lk_plain'::regclass"
      )
      .await?,
      "0"
    );
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_index WHERE indrelid = 'lk_plain'::regclass"
      )
      .await?,
      "0"
    );
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_constraint \
         WHERE conrelid = 'lk_plain'::regclass AND contype = 'c'"
      )
      .await?,
      "0"
    );
    exec(
      &mut s,
      "INSERT INTO lk_plain VALUES (1, 7, 5, 10, -1), (2, 7, 5, 11, -2)",
    )
    .await?;
    assert_eq!(scalar(&mut s, "SELECT count(*) FROM lk_plain").await?, "2");

    // `INCLUDING INDEXES` copies both unique indexes and the primary key.
    exec(&mut s, "CREATE TABLE lk_idx (LIKE ls INCLUDING INDEXES)").await?;
    exec(&mut s, "INSERT INTO lk_idx VALUES (1, 7, 5, 10, 1)").await?;
    for sql in [
      "INSERT INTO lk_idx VALUES (2, 7, 6, 11, 1)",
      "INSERT INTO lk_idx VALUES (3, 8, 5, 12, 1)",
      "INSERT INTO lk_idx VALUES (1, 9, 7, 13, 1)",
    ] {
      assert_eq!(
        expect_state(&mut s, sql).await?,
        "23505",
        "INCLUDING INDEXES must copy {sql}"
      );
    }

    // Every implemented inclusion option copies its catalog detail.
    exec(
      &mut s,
      "CREATE TABLE lk_all (\
         LIKE ls INCLUDING DEFAULTS INCLUDING CONSTRAINTS \
         INCLUDING GENERATED INCLUDING IDENTITY)",
    )
    .await?;
    exec(&mut s, "INSERT INTO lk_all (u, n, c) VALUES (7, 3, 1)").await?;
    assert_eq!(
      scalar(&mut s, "SELECT id FROM lk_all WHERE u = 7").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut s, "SELECT g FROM lk_all WHERE u = 7").await?,
      "6"
    );
    exec(&mut s, "INSERT INTO lk_all (u, c) VALUES (8, 1)").await?;
    assert_eq!(
      scalar(&mut s, "SELECT n FROM lk_all WHERE u = 8").await?,
      "5"
    );
    assert_eq!(
      scalar(&mut s, "SELECT g FROM lk_all WHERE u = 8").await?,
      "10"
    );
    assert_eq!(
      expect_state(&mut s, "INSERT INTO lk_all (u, n, c) VALUES (9, 3, -1)").await?,
      "23514"
    );
    exec(&mut s, "INSERT INTO lk_all (u, n, c) VALUES (7, 4, 1)").await?;
    assert_eq!(
      scalar(&mut s, "SELECT count(*) FROM lk_all WHERE u = 7").await?,
      "2"
    );

    // Unsupported copy options are rejected before anything is published.
    for (sql, name) in [
      (
        "CREATE TABLE lk_comments (LIKE ls INCLUDING COMMENTS)",
        "lk_comments",
      ),
      (
        "CREATE TABLE lk_compression (LIKE ls INCLUDING COMPRESSION)",
        "lk_compression",
      ),
      (
        "CREATE TABLE lk_statistics (LIKE ls INCLUDING STATISTICS)",
        "lk_statistics",
      ),
      (
        "CREATE TABLE lk_storage (LIKE ls INCLUDING STORAGE)",
        "lk_storage",
      ),
    ] {
      expect_sqlstate(&mut s, sql, "0A000").await?;
      assert_eq!(
        scalar(
          &mut s,
          &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'")
        )
        .await?,
        "0",
        "{name} must leave no relation behind"
      );
    }
    exec(&mut s, "CREATE TABLE lk_comments (LIKE ls)").await?;
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_attribute \
         WHERE attrelid = 'lk_comments'::regclass AND attnum > 0 AND NOT attisdropped"
      )
      .await?,
      "5"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn like_target_stays_independent_after_source_alter_and_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut s, org_id, db_id) = setup("r7d6_like_ind_org", "r7d6_like_ind_db").await?;
    exec(&mut s, "CREATE TABLE lp (a int NOT NULL, b text)").await?;
    exec(&mut s, "CREATE TABLE lk (LIKE lp)").await?;
    exec(&mut s, "ALTER TABLE lp ADD COLUMN c int").await?;

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(boxed)?;
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk", "attname")).await?,
      vec![String::from("a"), String::from("b")]
    );
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk", "attnum")).await?,
      vec![String::from("1"), String::from("2")]
    );
    assert_eq!(
      text_li(&mut s, &attribute_sql("lp", "attname")).await?,
      vec![String::from("a"), String::from("b"), String::from("c")]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT attnotnull FROM pg_attribute \
         WHERE attrelid = 'lk'::regclass AND attname = 'a'"
      )
      .await?,
      vec![String::from("t")]
    );

    // A duplicate column across two `LIKE` elements leaves no relation behind.
    exec(&mut s, "CREATE TABLE lk_src (a int)").await?;
    expect_sqlstate(
      &mut s,
      "CREATE TABLE lk_dup (LIKE lp, LIKE lk_src)",
      "42701",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_class WHERE relname = 'lk_dup'"
      )
      .await?,
      "0"
    );
    expect_sqlstate(
      &mut s,
      "CREATE TABLE lk_dup (LIKE lp, LIKE lk_src, LIKE no_such_src)",
      "42P01",
    )
    .await?;

    // A failed create inside a transaction can be rebuilt after `ROLLBACK`.
    exec(&mut s, "BEGIN").await?;
    expect_sqlstate(&mut s, "CREATE TABLE lk_rb (LIKE missing_src)", "42P01").await?;
    exec(&mut s, "ROLLBACK").await?;
    assert_eq!(
      scalar(
        &mut s,
        "SELECT count(*) FROM pg_class WHERE relname = 'lk_rb'"
      )
      .await?,
      "0"
    );
    exec(&mut s, "CREATE TABLE lk_rb (LIKE lp)").await?;
    exec(&mut s, "INSERT INTO lk_rb VALUES (1, 'x', 2)").await?;

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(boxed)?;
    assert_eq!(scalar(&mut s, "SELECT count(*) FROM lk_rb").await?, "1");
    assert_eq!(
      text_li(&mut s, &attribute_sql("lk_rb", "attnum")).await?,
      vec![String::from("1"), String::from("2"), String::from("3")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
