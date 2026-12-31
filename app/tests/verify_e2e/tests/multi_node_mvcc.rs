//! Cross-node MVCC: isolation levels, row-lock contention and savepoints.

mod support;

use std::time::Duration;

use anydb_pg_engine::QueryOutcome;
use anydb_verify_e2e::{TestResult, VerifyError, mock_runtime};
use hio::join;
use hio_exec::sleep;
use support::{NodeSet, exec, on_test_stack, scalar};

/// Renders every cell of the first row.
fn first_row_text(out: &QueryOutcome) -> Vec<String> {
  out
    .row_li
    .first()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .as_deref()
            .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
        })
        .collect()
    })
    .unwrap_or_default()
}

#[test]
fn serializable_write_skew_aborts_the_second_node_commit() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      assert_ne!(set.node(0).node_id, set.node(1).node_id);
      let mut left = set.session(0);
      let mut right = set.session(1);
      exec(&mut left, "CREATE TABLE sk (k int8 PRIMARY KEY, v int8)").await?;
      exec(&mut left, "INSERT INTO sk VALUES (1, 0), (2, 0)").await?;
      set.reload_all().await?;

      exec(&mut left, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut left, "SELECT * FROM sk").await?;
      exec(&mut left, "UPDATE sk SET v = 1 WHERE k = 1").await?;
      exec(&mut right, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut right, "SELECT * FROM sk").await?;
      exec(&mut right, "UPDATE sk SET v = 2 WHERE k = 2").await?;

      exec(&mut left, "COMMIT").await?;
      let conflict = exec(&mut right, "COMMIT")
        .await
        .expect_err("the second serializable commit must abort");
      assert!(
        conflict.to_string().contains("40001"),
        "unexpected diagnostic: {conflict}"
      );
      Ok(())
    }))
  })
}

#[test]
fn repeatable_read_write_skew_commits_on_both_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut left = set.session(0);
      let mut right = set.session(1);
      exec(&mut left, "CREATE TABLE rr (k int8 PRIMARY KEY, v int8)").await?;
      exec(&mut left, "INSERT INTO rr VALUES (1, 0), (2, 0)").await?;
      set.reload_all().await?;

      exec(&mut left, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
      exec(&mut left, "SELECT * FROM rr").await?;
      exec(&mut left, "UPDATE rr SET v = 1 WHERE k = 1").await?;
      exec(&mut right, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
      exec(&mut right, "SELECT * FROM rr").await?;
      exec(&mut right, "UPDATE rr SET v = 2 WHERE k = 2").await?;
      exec(&mut left, "COMMIT").await?;
      exec(&mut right, "COMMIT").await?;

      let total = scalar(&exec(&mut left, "SELECT sum(v) FROM rr").await?);
      assert_eq!(total, "3", "repeatable read must admit the write skew");
      Ok(())
    }))
  })
}

#[test]
fn read_committed_sees_a_remote_commit_on_the_next_statement() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut reader = set.session(0);
      let mut writer = set.session(1);
      exec(&mut reader, "CREATE TABLE rc_rows (id int8 PRIMARY KEY)").await?;
      set.reload_all().await?;

      exec(&mut reader, "BEGIN").await?;
      assert_eq!(
        scalar(&exec(&mut reader, "SELECT count(*) FROM rc_rows").await?),
        "0"
      );
      exec(&mut writer, "INSERT INTO rc_rows VALUES (1)").await?;
      assert_eq!(
        scalar(&exec(&mut reader, "SELECT count(*) FROM rc_rows").await?),
        "1",
        "read committed must refresh the statement snapshot"
      );
      exec(&mut reader, "COMMIT").await?;
      Ok(())
    }))
  })
}

#[test]
fn for_update_nowait_conflicts_and_wakes_after_the_owner_commits() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut owner = set.session(0);
      let mut waiter = set.session(1);
      exec(
        &mut owner,
        "CREATE TABLE jobs (id int8 PRIMARY KEY, state text)",
      )
      .await?;
      exec(&mut owner, "INSERT INTO jobs VALUES (1, 'ready')").await?;
      set.reload_all().await?;

      exec(&mut owner, "BEGIN").await?;
      exec(&mut owner, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE").await?;
      exec(&mut waiter, "BEGIN").await?;
      let blocked = exec(
        &mut waiter,
        "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT",
      )
      .await
      .expect_err("a remote exclusive lock must block NOWAIT");
      assert!(
        blocked.to_string().contains("55P03"),
        "unexpected diagnostic: {blocked}"
      );
      exec(&mut waiter, "ROLLBACK").await?;

      exec(&mut owner, "COMMIT").await?;
      exec(&mut waiter, "BEGIN").await?;
      let woken = exec(
        &mut waiter,
        "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT",
      )
      .await?;
      assert_eq!(first_row_text(&woken), vec![String::from("1")]);
      exec(&mut waiter, "COMMIT").await?;
      Ok(())
    }))
  })
}

#[test]
fn for_update_blocks_across_nodes_until_the_owner_commits() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut owner = set.session(0);
      let mut waiter = set.session(1);
      exec(
        &mut owner,
        "CREATE TABLE blocking_jobs (id int8 PRIMARY KEY, state text)",
      )
      .await?;
      exec(&mut owner, "INSERT INTO blocking_jobs VALUES (1, 'ready')").await?;
      set.reload_all().await?;

      exec(&mut owner, "BEGIN").await?;
      exec(
        &mut owner,
        "SELECT id FROM blocking_jobs WHERE id = 1 FOR UPDATE",
      )
      .await?;
      exec(&mut waiter, "BEGIN").await?;

      // The waiter has no NOWAIT clause, so it must park on the owner's row
      // lock across nodes until the owner writes and commits the fresh value.
      let release = async {
        sleep(Duration::from_millis(10)).await;
        exec(
          &mut owner,
          "UPDATE blocking_jobs SET state = 'done' WHERE id = 1",
        )
        .await?;
        exec(&mut owner, "COMMIT").await?;
        Ok::<(), VerifyError>(())
      };
      let acquire = async {
        let woken = exec(
          &mut waiter,
          "SELECT id, state FROM blocking_jobs WHERE id = 1 FOR UPDATE",
        )
        .await?;
        assert_eq!(
          first_row_text(&woken),
          vec![String::from("1"), String::from("done")],
          "the woken waiter must observe the owner's committed row"
        );
        exec(&mut waiter, "COMMIT").await?;
        Ok::<(), VerifyError>(())
      };
      let (release_res, acquire_res) = join(release, acquire).await;
      release_res?;
      acquire_res?;
      Ok(())
    }))
  })
}

#[test]
fn foreign_key_key_share_locks_coexist_and_exclude_for_update() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut left = set.session(0);
      let mut right = set.session(1);
      let mut probe = set.session(0);
      exec(&mut left, "CREATE TABLE parent_ref (pid int8 PRIMARY KEY)").await?;
      exec(
        &mut left,
        "CREATE TABLE child_ref (id int8 PRIMARY KEY, pid int8 REFERENCES parent_ref (pid))",
      )
      .await?;
      exec(&mut left, "INSERT INTO parent_ref VALUES (1)").await?;
      set.reload_all().await?;

      // `FOR KEY SHARE` is the shared lock PostgreSQL uses for foreign-key
      // checks; two nodes must hold it on the same parent concurrently.
      exec(&mut left, "BEGIN").await?;
      exec(
        &mut left,
        "SELECT pid FROM parent_ref WHERE pid = 1 FOR KEY SHARE",
      )
      .await?;
      exec(&mut right, "BEGIN").await?;
      exec(
        &mut right,
        "SELECT pid FROM parent_ref WHERE pid = 1 FOR KEY SHARE",
      )
      .await?;
      exec(&mut right, "INSERT INTO child_ref VALUES (1, 1)").await?;
      exec(&mut left, "INSERT INTO child_ref VALUES (2, 1)").await?;

      exec(&mut probe, "BEGIN").await?;
      let blocked = exec(
        &mut probe,
        "SELECT pid FROM parent_ref WHERE pid = 1 FOR UPDATE NOWAIT",
      )
      .await
      .expect_err("FOR UPDATE must conflict with shared key-share holders");
      assert!(
        blocked.to_string().contains("55P03"),
        "unexpected diagnostic: {blocked}"
      );
      exec(&mut probe, "ROLLBACK").await?;

      exec(&mut left, "COMMIT").await?;
      exec(&mut right, "COMMIT").await?;
      exec(&mut probe, "BEGIN").await?;
      let exclusive = exec(
        &mut probe,
        "SELECT pid FROM parent_ref WHERE pid = 1 FOR UPDATE NOWAIT",
      )
      .await?;
      assert_eq!(first_row_text(&exclusive), vec![String::from("1")]);
      exec(&mut probe, "COMMIT").await?;
      assert_eq!(
        scalar(&exec(&mut right, "SELECT count(*) FROM child_ref").await?),
        "2"
      );
      Ok(())
    }))
  })
}

#[test]
fn savepoint_rollback_is_observed_by_the_other_node() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut writer = set.session(0);
      let mut reader = set.session(1);
      exec(&mut writer, "CREATE TABLE sp_rows (id int8 PRIMARY KEY)").await?;
      set.reload_all().await?;

      exec(&mut writer, "BEGIN").await?;
      exec(&mut writer, "INSERT INTO sp_rows VALUES (1)").await?;
      exec(&mut writer, "SAVEPOINT s1").await?;
      exec(&mut writer, "INSERT INTO sp_rows VALUES (2)").await?;
      exec(&mut writer, "ROLLBACK TO SAVEPOINT s1").await?;
      exec(&mut writer, "INSERT INTO sp_rows VALUES (3)").await?;
      exec(&mut writer, "COMMIT").await?;

      let seen = exec(&mut reader, "SELECT id FROM sp_rows ORDER BY id").await?;
      assert_eq!(
        seen.row_li,
        vec![vec![Some(b"1".to_vec())], vec![Some(b"3".to_vec())]]
      );
      Ok(())
    }))
  })
}
