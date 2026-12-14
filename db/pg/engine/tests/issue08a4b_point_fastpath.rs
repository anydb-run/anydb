//! Point read/write fast paths: statement snapshots and single-key updates.

mod support;
use std::error;

use anydb_kv::KvError;
use anydb_pg_engine::QueryOutcome;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use support::SimEngine;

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
    let instance = support::new_instance(AnyDbConfig::default()).await?;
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
    let instance = support::new_instance(AnyDbConfig::default()).await?;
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
    let instance = support::new_instance(AnyDbConfig::default()).await?;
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
fn point_select_in_list_limit_and_projection_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE multi_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO multi_probe VALUES (1, 10), (2, 20), (3, 30)")
        .await,
    )?;

    // An `IN` list resolves to several points, `LIMIT 1` truncates the result
    // and the arithmetic projection is evaluated against each decoded row.
    let limited = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 2) LIMIT 1")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 1);
    assert_eq!(cell(&limited, 0, 0), "11");

    let all = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 3)")
        .await,
    )?;
    assert_eq!(all.row_li.len(), 2);
    assert_eq!(cell(&all, 0, 0), "11");
    assert_eq!(cell(&all, 1, 0), "33");
    Ok(())
  })
}

#[test]
fn composite_primary_key_point_update_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE comp_probe (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_probe VALUES (1, 1, 'alpha'), (2, 2, 'other')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE comp_probe SET v = 'beta' WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM comp_probe WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn duplicate_insert_in_one_transaction_reports_unique_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE dupe_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO dupe_probe VALUES (1, 'alpha')")
        .await,
    )?;
    // The second insert collides with this transaction's own overlay, so the
    // fast path rejects it without a remote conflict probe.
    let err = session
      .execute("INSERT INTO dupe_probe VALUES (1, 'beta')")
      .await
      .err()
      .ok_or_else(|| String::from("duplicate insert must fail"))?;
    assert_eq!(err.sqlstate, "23505");
    sql(session.execute("ROLLBACK").await)?;
    Ok(())
  })
}

#[test]
fn point_update_autocommit_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE fast_update (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO fast_update VALUES (1, 'alpha')")
        .await,
    )?;

    let prewrite_before = instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .prewrite_call_cnt();
    let commit_before = instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .commit_call_cnt();
    let updated = sql(
      session
        .execute("UPDATE fast_update SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // One optimistic prewrite with `try_one_pc` and no second phase proves the
    // hot path used a single TSO and two storage round trips.
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .prewrite_call_cnt()
        - prewrite_before,
      1
    );
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .commit_call_cnt()
        - commit_before,
      0
    );

    let row = sql(
      session
        .execute("SELECT v FROM fast_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_rejects_a_not_null_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE not_null_probe (id int4 PRIMARY KEY, v text NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO not_null_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let err = session
      .execute("UPDATE not_null_probe SET v = NULL WHERE id = 1")
      .await
      .err()
      .ok_or_else(|| String::from("UPDATE NULL should fail"))?;
    assert_eq!(err.sqlstate, "23502");
    let row = sql(
      session
        .execute("SELECT v FROM not_null_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "alpha");
    Ok(())
  })
}

#[test]
fn point_update_predicate_mismatch_updates_zero_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE update_miss (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO update_miss VALUES (1, 'keep')")
        .await,
    )?;

    let skipped = sql(
      session
        .execute("UPDATE update_miss SET v = 'ignored' WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let row = sql(
      session
        .execute("SELECT v FROM update_miss WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "keep");
    Ok(())
  })
}

#[test]
fn point_update_explicit_transaction_locks_and_commits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE explicit_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO explicit_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(session.execute("BEGIN").await)?;
    let updated = sql(
      session
        .execute("UPDATE explicit_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let inside = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&inside, 0, 0), "beta");
    sql(session.execute("COMMIT").await)?;

    let after = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&after, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_a_prewrite_conflict_pessimistically() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE conflict_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO conflict_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The first optimistic prewrite conflicts; the pessimistic retry then
    // locks the row and commits, so the statement still reports one row.
    instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .inject_prewrite_conflict();
    let prewrite_before = instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .prewrite_call_cnt();
    let updated = sql(
      session
        .execute("UPDATE conflict_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // The conflicted optimistic prewrite and the pessimistic retry each send
    // one prewrite, so the fallback is observable without losing the update.
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .prewrite_call_cnt()
        - prewrite_before,
      2
    );

    let row = sql(
      session
        .execute("SELECT v FROM conflict_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_transient_conflicts_without_losing_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE retry_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO retry_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The optimistic attempt and the first two pessimistic attempts fail, so
    // the bounded retry loop must recover and still apply exactly one update.
    for _ in 0..3 {
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .inject_prewrite_error(KvError::Deadlock);
    }
    let deadlock = sql(
      session
        .execute("UPDATE retry_probe SET v = 'deadlock' WHERE id = 1")
        .await,
    )?;
    assert_eq!(deadlock.tag, "UPDATE 1");
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .lock_cnt(),
      0
    );

    for _ in 0..3 {
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .inject_prewrite_error(KvError::CommitTsExpired);
    }
    let expired = sql(
      session
        .execute("UPDATE retry_probe SET v = 'expired' WHERE id = 1")
        .await,
    )?;
    assert_eq!(expired.tag, "UPDATE 1");
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .lock_cnt(),
      0
    );

    // A conflict surfaces as `Serialization` from the optimistic commit.
    for _ in 0..3 {
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .inject_prewrite_error(KvError::Conflict);
    }
    let serialization = sql(
      session
        .execute("UPDATE retry_probe SET v = 'serialization' WHERE id = 1")
        .await,
    )?;
    assert_eq!(serialization.tag, "UPDATE 1");
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .lock_cnt(),
      0
    );

    let row = sql(
      session
        .execute("SELECT v FROM retry_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "serialization");
    Ok(())
  })
}

#[test]
fn point_update_lock_and_refresh_keeps_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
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
