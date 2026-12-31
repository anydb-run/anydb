//! Point read/write fast paths: statement snapshots and single-key updates.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, QueryOutcome, SessionHandle, auth::try_auth_lookup};
use anydb_spi_kv::KvErr;
use hio::MockRuntime;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Phase of one commit reaching [`ProbeStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitPhase {
  /// Catalog mutation, including durable table-lock acquire and release.
  TableLock,
  /// Data transaction commit.
  Data,
}

fn take_phase_li(metric: &ProbeMetric) -> Vec<CommitPhase> {
  metric
    .commit_is_table_lock_li
    .borrow_mut()
    .drain(..)
    .map(|is_lock| {
      if is_lock {
        CommitPhase::TableLock
      } else {
        CommitPhase::Data
      }
    })
    .collect()
}

/// Builds one single-core engine over [`ProbeStore`] so a test can fail data
/// commits without consuming durable table-lock retries.
async fn probe_session_factory() -> Result<
  (
    Rc<ProbeMetric>,
    impl Fn() -> SessionHandle<ProbeStore, MockTenantPlane>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(MockTenantPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    client, keyspace, plane, &cfg,
  )?);
  let (org, db, role) = engine
    .seed("r7e28_org", "r7e28_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let bypass_rls = auth.is_superuser;
  Ok((metric, move || {
    SessionHandle::new(Rc::clone(&engine), auth.clone(), bypass_rls)
  }))
}

async fn warm_lease_retry_session()
-> Result<(Rc<ProbeMetric>, SessionHandle<ProbeStore, MockTenantPlane>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(MockTenantPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    client, keyspace, plane, &cfg,
  )?);
  let (org, db, role) = engine
    .seed("r7e28_org", "r7e28_db", "alice", TimeoutCeiling::default())
    .await?;
  engine.publish_node_lease(TimeoutBudget::empty()).await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let bypass_rls = auth.is_superuser;
  let session = SessionHandle::new(engine, auth, bypass_rls);
  Ok((metric, session))
}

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
fn unique_index_and_row_share_snapshot() -> TestResult {
  use std::{future::poll_fn, pin::pin, task::Poll};

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, open) = probe_session_factory().await?;
    let mut reader = open();
    let mut writer = open();
    for stmt in [
      "CREATE TABLE snap_email (id BIGINT PRIMARY KEY, email TEXT NOT NULL, note TEXT)",
      "CREATE UNIQUE INDEX idx_snap ON snap_email (email)",
      "INSERT INTO snap_email VALUES (1, 'X', 'old')",
    ] {
      sql(writer.execute(stmt).await)?;
    }
    let query = "SELECT id, note FROM snap_email WHERE email = 'X'";
    let before = sql(reader.execute(query).await)?;
    assert_eq!(cell(&before, 0, 1), "old");

    // Stop between the two reads, independently of catalog lookups.
    metric.reset();
    metric.yield_each_call.set(true);
    let during = {
      let mut pending = pin!(reader.execute(query));
      poll_fn(|cx| {
        assert!(
          pending.as_mut().poll(cx).is_pending(),
          "query completed before the intervening commit"
        );
        let key_li = metric.get_key_li.borrow();
        if key_li.last().is_some_and(|key| {
          !anydb_catalog::is_system_key(key)
            && key.first() == Some(&anydb_tuple::TABLE_PREFIX)
            && key.get(1 + anydb_tuple::ID_LEN) == Some(&anydb_tuple::INDEX_TAG)
        }) {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      metric.yield_each_call.set(false);
      assert_eq!(metric.base_get_key_cnt.get(), 0);
      for stmt in [
        "BEGIN",
        "UPDATE snap_email SET email='Y' WHERE id = 1",
        "INSERT INTO snap_email VALUES (2, 'X', 'new')",
        "COMMIT",
      ] {
        sql(writer.execute(stmt).await)?;
      }
      sql(pending.await)?
    };
    let after = sql(reader.execute(query).await)?;
    assert_eq!(cell(&after, 0, 1), "new");
    assert_eq!(
      during.row_li.len(),
      1,
      "X exists on both sides of the commit"
    );
    assert_eq!(cell(&during, 0, 1), "old");
    Ok(())
  }))
}

#[test]
fn autocommit_read_committed_sees_the_latest_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn explicit_read_committed_refreshes_at_each_statement_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn point_select_applies_the_full_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn point_select_in_list_limit_and_projection_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn composite_primary_key_point_update_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn duplicate_insert_in_one_transaction_reports_unique_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn point_select_and_update_use_durable_table_lock_protocol() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_lease_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE lock_io_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_io_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let selected = sql(
      session
        .execute("SELECT v FROM lock_io_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&selected, 0, 0), "alpha");
    // `restore_if_unchanged` restores the warm empty table-lock range cache
    // after the preceding INSERT releases its lock, so the autocommit SELECT
    // avoids both durable lock commits and cold table-lock range scans.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 0);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let selected = sql(
      session
        .execute("SELECT v FROM lock_io_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&selected, 0, 0), "alpha");
    // On warm cache the second SELECT incurs zero commits and zero scans.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 0);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let updated = sql(
      session
        .execute("UPDATE lock_io_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // On warm cache, a single-statement implicit point UPDATE skips durable
    // weak table-lock acquire/release and performs only the single data commit.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 1);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn unique_index_in_batch_keeps_same_snapshot_across_key_change() -> TestResult {
  use std::{future::poll_fn, pin::pin, task::Poll};

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, open) = probe_session_factory().await?;
    let mut reader = open();
    let mut writer = open();
    for stmt in [
      "CREATE TABLE snap_in (id BIGINT PRIMARY KEY, email TEXT NOT NULL, note TEXT)",
      "CREATE UNIQUE INDEX idx_snap_in ON snap_in (email)",
      "INSERT INTO snap_in VALUES (1, 'X', 'old'), (2, 'Z', 'other')",
    ] {
      sql(writer.execute(stmt).await)?;
    }
    let query = "SELECT id, note FROM snap_in WHERE email IN ('X', 'MISSING')";
    let before = sql(reader.execute(query).await)?;
    assert_eq!(before.row_li.len(), 1);
    assert_eq!(cell(&before, 0, 1), "old");

    // Pause between the unique-index batch read and the dependent row read.
    metric.reset();
    metric.yield_each_call.set(true);
    let during = {
      let mut pending = pin!(reader.execute(query));
      poll_fn(|cx| {
        assert!(
          pending.as_mut().poll(cx).is_pending(),
          "query completed before the intervening commit"
        );
        let key_li = metric.get_key_li.borrow();
        if key_li.last().is_some_and(|key| {
          !anydb_catalog::is_system_key(key)
            && key.first() == Some(&anydb_tuple::TABLE_PREFIX)
            && key.get(1 + anydb_tuple::ID_LEN) == Some(&anydb_tuple::INDEX_TAG)
        }) {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      metric.yield_each_call.set(false);
      assert_eq!(metric.base_get_key_cnt.get(), 0);
      for stmt in [
        "BEGIN",
        "UPDATE snap_in SET email = 'Y' WHERE id = 1",
        "INSERT INTO snap_in VALUES (3, 'X', 'new')",
        "COMMIT",
      ] {
        sql(writer.execute(stmt).await)?;
      }
      sql(pending.await)?
    };
    assert_eq!(during.row_li.len(), 1);
    assert_eq!(cell(&during, 0, 1), "old");

    let after = sql(
      reader
        .execute("SELECT id, note FROM snap_in WHERE email = 'X'")
        .await,
    )?;
    assert_eq!(cell(&after, 0, 1), "new");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn point_update_autocommit_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_lease_retry_session().await?;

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

    let commit_before = metric.write_commit_cnt.get();
    let updated = sql(
      session
        .execute("UPDATE fast_update SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // With `table_lock_empty` restored warm after the preceding INSERT, the
    // single-statement autocommit point UPDATE commits with 1-PC directly.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 1);

    let row = sql(
      session
        .execute("SELECT v FROM fast_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  }))
}

async fn run_data_prewrite_retry(
  metric: &ProbeMetric,
  session: &mut SessionHandle<ProbeStore, MockTenantPlane>,
  value: &str,
  error_li: [KvErr; 3],
) -> Result<(), Box<dyn error::Error>> {
  let _ = take_phase_li(metric);
  let lock_call_before = metric.lock_req_cnt.get();
  let ddl_fence_get_before = metric
    .get_key_li
    .borrow()
    .iter()
    .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
    .count();
  for error in error_li {
    metric.data_commit_fault_q.borrow_mut().push_back(error);
  }
  let updated = sql(
    session
      .execute(&format!(
        "UPDATE retry_probe SET v = '{value}' WHERE id = 1"
      ))
      .await,
  )?;
  assert_eq!(updated.tag, "UPDATE 1");
  // Durable table-lock acquire and release bracket one failed optimistic data
  // commit and three pessimistic data commits.
  assert_eq!(
    take_phase_li(metric),
    vec![
      CommitPhase::TableLock,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::TableLock,
    ]
  );
  // Three pessimistic row locks across the three pessimistic retries, with
  // zero `table_ddl_fence_key` reads or locks under `SchemaValidator`.
  assert_eq!(metric.lock_req_cnt.get() - lock_call_before, 3);
  let ddl_fence_get_after = metric
    .get_key_li
    .borrow()
    .iter()
    .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
    .count();
  assert_eq!(ddl_fence_get_after - ddl_fence_get_before, 0);
  Ok(())
}

#[test]
fn point_select_large_in_list_dedups_and_preserves_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE large_in_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    let values = (1..=64_i32)
      .map(|id| format!("({id}, {})", id * 10))
      .collect::<Vec<_>>()
      .join(", ");
    sql(
      session
        .execute(&format!("INSERT INTO large_in_probe VALUES {values}"))
        .await,
    )?;

    // Non-monotonic unique order with duplicates both before and after the
    // 16-key linear-to-hash deduplication threshold.
    let expected: Vec<i32> = (1..=64_i32)
      .step_by(2)
      .chain((2..=64_i32).step_by(2))
      .collect();
    let mut in_li: Vec<i32> = Vec::with_capacity(expected.len() * 2 + 16);
    in_li.extend_from_slice(&expected[..16]);
    in_li.extend_from_slice(&expected[..16]);
    in_li.extend_from_slice(&expected[16..]);
    in_li.extend(expected.iter().rev().copied());
    let in_sql = in_li
      .iter()
      .map(i32::to_string)
      .collect::<Vec<_>>()
      .join(", ");

    let res = sql(
      session
        .execute(&format!(
          "SELECT id, v FROM large_in_probe WHERE id IN ({in_sql})"
        ))
        .await,
    )?;
    assert_eq!(res.row_li.len(), expected.len());
    for (idx, &id) in expected.iter().enumerate() {
      assert_eq!(cell(&res, idx, 0), id.to_string());
      assert_eq!(cell(&res, idx, 1), (id * 10).to_string());
    }
    Ok(())
  }))
}

#[test]
fn point_select_in_1025_uses_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_lease_retry_session().await?;
    sql(
      session
        .execute("CREATE TABLE in_1025_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    for chunk in [1..=512_i32, 513..=1025_i32] {
      let values = chunk
        .map(|id| format!("({id}, {})", id * 10))
        .collect::<Vec<_>>()
        .join(", ");
      sql(
        session
          .execute(&format!("INSERT INTO in_1025_probe VALUES {values}"))
          .await,
      )?;
    }

    let in_sql = (1..=1025_i32)
      .map(|id| id.to_string())
      .collect::<Vec<_>>()
      .join(", ");
    metric.reset();
    let res = sql(
      session
        .execute(&format!(
          "SELECT id, v FROM in_1025_probe WHERE id IN ({in_sql})"
        ))
        .await,
    )?;
    assert_eq!(res.row_li.len(), 1025);
    for (idx, id) in (1..=1025_i32).enumerate() {
      assert_eq!(cell(&res, idx, 0), id.to_string());
      assert_eq!(cell(&res, idx, 1), (id * 10).to_string());
    }
    // 1025 keys stay on the batched point-get fast path without scanning.
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 1025);
    assert!(metric.batch_get_req_cnt.get() >= 1);
    Ok(())
  }))
}

#[path = "issue08a4b_point_fastpath/write_retry.rs"]
mod write_retry;
