//! Unique marker layout regression tests (`r8p7`) through the PostgreSQL engine.
//!
//! A unique integer handle value whose leading byte is `0x02` must still be
//! validated as strict in autocommit, explicit transactions and partition
//! attach checks.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, QueryOutcome, SessionHandle};
use anydb_pg_proto::PgResult;
use hio::MockRuntime;

use crate::support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  sql(session.execute(text).await)
}

async fn err_state(
  session: &mut SessionHandle<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let err = session
    .execute(text)
    .await
    .expect_err("statement must fail");
  Ok(err.sqlstate.into())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn row_count(
  session: &mut SessionHandle<ScopedMemKvStore, support::TestPlane>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql_text).await?;
  Ok(cell(&out, 0, 0))
}

#[test]
fn r8p7_explicit_txn_first_byte_matrix_rejects_duplicate_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_r (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;

    let cases = [
      (1_i64, 2_i64),
      (72_057_594_037_927_936_i64, 72_057_594_037_927_937_i64),
      (144_115_188_075_855_872_i64, 144_115_188_075_855_873_i64),
      (216_172_782_113_783_808_i64, 216_172_782_113_783_809_i64),
      (-72_057_594_037_927_936_i64, -72_057_594_037_927_935_i64),
    ];
    for (first, second) in cases {
      exec(&mut session, "DELETE FROM r8p7_r").await?;
      exec(
        &mut session,
        &format!("INSERT INTO r8p7_r VALUES ({first}, 9), ({second}, 9)"),
      )
      .await?;
      exec(&mut session, "BEGIN").await?;
      assert_eq!(
        err_state(&mut session, "CREATE UNIQUE INDEX r8p7_r_k ON r8p7_r(k)").await?,
        "23505"
      );
      exec(&mut session, "ROLLBACK").await?;
      assert_eq!(
        row_count(&mut session, "SELECT count(*) FROM r8p7_r WHERE k = 9").await?,
        "2"
      );
      assert_eq!(
        row_count(
          &mut session,
          "SELECT count(*) FROM pg_class WHERE relname = 'r8p7_r_k'"
        )
        .await?,
        "0"
      );
    }

    // A failed build leaves no metadata blocking a later valid build.
    exec(&mut session, "DELETE FROM r8p7_r").await?;
    exec(&mut session, "INSERT INTO r8p7_r VALUES (1, 9)").await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE UNIQUE INDEX r8p7_r_k ON r8p7_r(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_r WHERE k = 9").await?,
      "1"
    );
    exec(&mut session, "DROP TABLE r8p7_r").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_04_unique_nulls_not_distinct_declarations_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    let org_id = OrgId::new(session.auth().tenant_id.get());
    let db_id = DatabaseId::new(session.auth().db_id.get());

    exec(
      &mut session,
      "CREATE TABLE fd1_04_tbl (id bigint PRIMARY KEY, k bigint, UNIQUE NULLS NOT DISTINCT (k))",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE fd1_04_col (id bigint PRIMARY KEY, k bigint UNIQUE NULLS NOT DISTINCT)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE fd1_04_plain (id bigint PRIMARY KEY, k bigint, UNIQUE (k))",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE fd1_04_distinct (id bigint PRIMARY KEY, k bigint, UNIQUE NULLS DISTINCT (k))",
    )
    .await?;

    let case_li = [
      ("fd1_04_tbl", true),
      ("fd1_04_col", true),
      ("fd1_04_plain", false),
      ("fd1_04_distinct", false),
    ];
    for (table, want) in case_li {
      {
        let dir = instance.engine().probe().dir.borrow();
        let entry = dir
          .table(org_id, db_id, table)
          .ok_or_else(|| format!("{table} is missing from the directory"))?;
        let flagged_cnt = entry
          .meta
          .index_li
          .iter()
          .filter(|index| index.unique && index.nulls_not_distinct)
          .count();
        // The integer primary key is the row handle, synthesized in pg_index.
        assert!(
          entry.meta.pk_col_li()?.is_some(),
          "{table} must keep its primary key"
        );
        assert_eq!(
          flagged_cnt,
          usize::from(want),
          "{table} must keep exactly one unique index with the declared null policy"
        );
      }
      assert_eq!(
        row_count(
          &mut session,
          &format!(
            "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid \
             WHERE c.relname = '{table}' AND i.indisunique"
          ),
        )
        .await?,
        "2",
        "{table} must expose both the primary key and the declared unique index"
      );
      let out = exec(
        &mut session,
        &format!(
          "SELECT i.indnullsnotdistinct::text FROM pg_index i \
           JOIN pg_class c ON c.oid = i.indrelid \
           WHERE c.relname = '{table}' AND i.indisunique AND NOT i.indisprimary"
        ),
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), want.to_string(), "{table}");
    }

    // `NULLS NOT DISTINCT` treats two `NULL` keys as duplicates; the default
    // and the explicit `NULLS DISTINCT` forms both accept repeated `NULL`.
    for table in ["fd1_04_tbl", "fd1_04_col"] {
      exec(
        &mut session,
        &format!("INSERT INTO {table} (id, k) VALUES (1, NULL)"),
      )
      .await?;
      assert_eq!(
        err_state(
          &mut session,
          &format!("INSERT INTO {table} (id, k) VALUES (2, NULL)")
        )
        .await?,
        "23505",
        "{table} must reject a second NULL key"
      );
      assert_eq!(
        row_count(&mut session, &format!("SELECT count(*) FROM {table}")).await?,
        "1",
        "{table} must keep exactly one NULL row"
      );
    }
    for table in ["fd1_04_plain", "fd1_04_distinct"] {
      exec(
        &mut session,
        &format!("INSERT INTO {table} (id, k) VALUES (1, NULL), (2, NULL)"),
      )
      .await?;
      assert_eq!(
        row_count(&mut session, &format!("SELECT count(*) FROM {table}")).await?,
        "2",
        "{table} must accept two NULL keys"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_04_unique_nulls_not_distinct_composite_update_and_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let instance = support::new_instance(cfg.clone()).await?;
    let mut setup = instance.session()?;
    exec(
      &mut setup,
      "CREATE TABLE fd1_04_comp (a int, b int, UNIQUE NULLS NOT DISTINCT (a, b))",
    )
    .await?;

    // A single session rejects a repeated `(7, NULL)` composite key.
    exec(&mut setup, "INSERT INTO fd1_04_comp VALUES (7, NULL)").await?;
    assert_eq!(
      err_state(&mut setup, "INSERT INTO fd1_04_comp VALUES (7, NULL)").await?,
      "23505"
    );

    // Two sessions: the committed key rejects the peer insert with `23505`.
    let mut left = instance.session()?;
    let mut right = instance.session()?;
    exec(&mut left, "BEGIN").await?;
    exec(&mut left, "INSERT INTO fd1_04_comp VALUES (8, NULL)").await?;
    exec(&mut left, "COMMIT").await?;
    assert_eq!(
      err_state(&mut right, "INSERT INTO fd1_04_comp VALUES (8, NULL)").await?,
      "23505"
    );

    // A rolled-back key leaves nothing behind, so the peer session succeeds.
    exec(&mut left, "BEGIN").await?;
    exec(&mut left, "INSERT INTO fd1_04_comp VALUES (9, NULL)").await?;
    exec(&mut left, "ROLLBACK").await?;
    exec(&mut right, "INSERT INTO fd1_04_comp VALUES (9, NULL)").await?;
    assert_eq!(
      row_count(&mut setup, "SELECT count(*) FROM fd1_04_comp WHERE a = 9").await?,
      "1"
    );

    // An update into an existing `(7, NULL)` key must be rejected.
    exec(&mut setup, "INSERT INTO fd1_04_comp VALUES (7, 5)").await?;
    assert_eq!(
      err_state(
        &mut setup,
        "UPDATE fd1_04_comp SET b = NULL WHERE a = 7 AND b = 5"
      )
      .await?,
      "23505"
    );
    assert_eq!(
      row_count(
        &mut setup,
        "SELECT count(*) FROM fd1_04_comp WHERE a = 7 AND b = 5"
      )
      .await?,
      "1"
    );

    // A rolled-back collision keeps the previous row value as well.
    exec(&mut setup, "INSERT INTO fd1_04_comp VALUES (11, 6)").await?;
    exec(&mut setup, "BEGIN").await?;
    // Create the conflicting key inside the transaction so rollback removes it.
    exec(&mut setup, "INSERT INTO fd1_04_comp VALUES (11, NULL)").await?;
    assert_eq!(
      err_state(
        &mut setup,
        "UPDATE fd1_04_comp SET b = NULL WHERE a = 11 AND b = 6"
      )
      .await?,
      "23505"
    );
    exec(&mut setup, "ROLLBACK").await?;
    assert_eq!(
      row_count(
        &mut setup,
        "SELECT count(*) FROM fd1_04_comp WHERE a = 11 AND b = 6"
      )
      .await?,
      "1"
    );
    assert_eq!(
      row_count(
        &mut setup,
        "SELECT count(*) FROM fd1_04_comp WHERE b IS NULL"
      )
      .await?,
      "3"
    );

    // Reopening the database on a sibling node keeps both the catalog flag and
    // the uniqueness of a repeated `NULL` composite key.
    let reopened = Rc::new(instance.engine().clone_node(&cfg)?);
    let mut cold = SessionHandle::new(Rc::clone(&reopened), setup.auth().clone(), false);
    let out = exec(
      &mut cold,
      "SELECT i.indnullsnotdistinct::text FROM pg_index i \
       JOIN pg_class c ON c.oid = i.indrelid \
       WHERE c.relname = 'fd1_04_comp' AND i.indisunique",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "true");
    assert_eq!(
      err_state(&mut cold, "INSERT INTO fd1_04_comp VALUES (7, NULL)").await?,
      "23505"
    );
    assert_eq!(
      row_count(
        &mut cold,
        "SELECT count(*) FROM fd1_04_comp WHERE b IS NULL"
      )
      .await?,
      "3"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r8p7_autocommit_include_nulls_and_common_handle_reject_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_auto (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_auto VALUES (144115188075855872, 9), (144115188075855873, 9)",
    )
    .await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_auto_k ON r8p7_auto(k)"
      )
      .await?,
      "23505"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_auto WHERE k = 9").await?,
      "2"
    );

    exec(
      &mut session,
      "CREATE TABLE r8p7_inc (id bigint PRIMARY KEY, k bigint, payload text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_inc VALUES (144115188075855872, 9, 'a'), (144115188075855873, 9, 'b')",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_inc_k ON r8p7_inc(k) INCLUDE (payload)",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_nulls (id bigint PRIMARY KEY, k bigint, payload text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_nulls VALUES (1, NULL, 'a'), (2, NULL, 'b')",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(
      &mut session,
      "CREATE UNIQUE INDEX r8p7_nulls_distinct ON r8p7_nulls(k) INCLUDE (payload)",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_nulls_not_distinct ON r8p7_nulls(k) NULLS NOT DISTINCT",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_common (a text, b bigint, k bigint, PRIMARY KEY (a, b))",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_common VALUES ('x', 1, 9), ('x', 2, 9)",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_common_k ON r8p7_common(k)",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_common WHERE k = 9").await?,
      "2"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r8p7_attach_partition_rejects_first_byte_02_unique_duplicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_parent (id bigint, k bigint, UNIQUE (k)) PARTITION BY RANGE (k)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_child (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_child VALUES (144115188075855872, 9), (144115188075855873, 9)",
    )
    .await?;
    assert_eq!(
      err_state(
        &mut session,
        "ALTER TABLE r8p7_parent ATTACH PARTITION r8p7_child FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23505"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_parent").await?,
      "0"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_child").await?,
      "2"
    );

    // A valid child still attaches after the rejected one.
    exec(
      &mut session,
      "CREATE TABLE r8p7_child_ok (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_child_ok VALUES (144115188075855874, 11)",
    )
    .await?;
    exec(
      &mut session,
      "ALTER TABLE r8p7_parent ATTACH PARTITION r8p7_child_ok FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_parent").await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
