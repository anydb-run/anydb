//! Point read/write fast paths: statement snapshots and single-key updates.

use std::error;

use anydb::{AnyDbConfig, AnyDbInstance, QueryOutcome};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn autocommit_read_committed_sees_the_latest_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE snap_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO snap_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let first = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE snap_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // Each autocommit statement pins the timestamp of the transaction it just
    // opened, so the next statement observes the concurrent commit.
    let second = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn explicit_read_committed_refreshes_at_each_statement_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE stmt_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO stmt_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(reader.execute("BEGIN").await)?;
    let first = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE stmt_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // The statement snapshot ends with the previous statement, so the next
    // one reads the latest commit inside the same transaction.
    let second = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    sql(reader.execute("COMMIT").await)?;
    Ok(())
  })
}

#[test]
fn point_select_applies_the_full_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE point_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO point_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let hit = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'alpha'")
        .await,
    )?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");
    assert_eq!(cell(&hit, 0, 1), "alpha");

    let miss = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert!(miss.row_li.is_empty());
    Ok(())
  })
}

#[test]
fn point_update_lock_and_refresh_keeps_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE lock_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_probe VALUES (1, 'alpha'), (2, 'keep')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE lock_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");

    let row = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");

    // A predicate that does not hold on the locked row must update nothing.
    let skipped = sql(
      session
        .execute("UPDATE lock_probe SET v = 'gamma' WHERE id = 2 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let kept = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 2")
        .await,
    )?;
    assert_eq!(cell(&kept, 0, 0), "keep");
    Ok(())
  })
}
