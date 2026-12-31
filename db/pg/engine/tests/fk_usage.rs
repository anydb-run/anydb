//! Foreign key reads share the transaction's raw row and byte counters.
use std::{error, rc::Rc};

use anydb_base::{RawUsageDelta, TimeoutBudget};
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::UsageDeltaRow;
use anydb_spi_rel::RelRow;
use anydb_spi_type::EngineId;
use anydb_usage::{
  SUBJECT_DB, SUBJECT_USER, UsageStore, UsageTarget, all_colocated_range, channel_pair,
  decode_usage_delta_row, parse_colocated_usage_key, raw_delta_from_row,
};
use ddl::new_session;
use hio::MockRuntime;
use hio_sync::AbortSource;
use statement::{cell_str, exec_all, exec_err};

#[path = "support/ddl.rs"]
mod ddl;
#[path = "support/pl_sql.rs"]
mod statement;
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn read_delta(before: RawUsageDelta, after: RawUsageDelta) -> (u64, u64) {
  (
    after.read_row_cnt - before.read_row_cnt,
    after.read_byte - before.read_byte,
  )
}

#[test]
fn batch_parent_hit_cache_null_and_rollback() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    let usage = || engine.committed_usage(org, db);
    exec_all(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id));
    ",
    )
    .await?;
    let initial = usage();
    exec_all(
      &mut s,
      "INSERT INTO p SELECT g FROM generate_series(1,1050) AS g",
    )
    .await?;
    let before = usage();
    let parent_byte = before.write_byte - initial.write_byte;
    assert!(parent_byte > 0);
    exec_all(
      &mut s,
      "
      BEGIN;
      INSERT INTO c SELECT g,g FROM generate_series(1,1050) AS g;
      INSERT INTO c VALUES (2000,1),(2001,1050),(2002,NULL);
      COMMIT;
    ",
    )
    .await?;
    assert_eq!(read_delta(before, usage()), (1050, parent_byte));
    let before = usage();
    exec_all(
      &mut s,
      "
      BEGIN;
      SAVEPOINT skip;
      INSERT INTO c VALUES (3001,1);
      ROLLBACK TO SAVEPOINT skip;
      INSERT INTO p VALUES (3002);
      INSERT INTO c VALUES (3002,3002);
      COMMIT;
    ",
    )
    .await?;
    assert_eq!(read_delta(before, usage()), (0, 0));
    s.set_foreign_key_checks(false);
    exec_all(&mut s, "INSERT INTO c VALUES (3003,1)").await?;
    assert_eq!(read_delta(before, usage()), (0, 0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn unique_parent_and_indexed_cascade_count_each_row_once() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    let usage = || engine.committed_usage(org, db);
    exec_all(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY, code INT UNIQUE);
      CREATE TABLE c(id INT PRIMARY KEY, code INT REFERENCES p(code) ON DELETE CASCADE);
      CREATE INDEX c_code ON c(code);
    ",
    )
    .await?;
    let initial = usage();
    exec_all(&mut s, "INSERT INTO p VALUES (1,10),(2,20)").await?;
    let parents = usage();
    exec_all(&mut s, "INSERT INTO c VALUES (1,10),(2,20),(3,10)").await?;
    let children = usage();
    assert_eq!(
      read_delta(parents, children),
      (2, parents.write_byte - initial.write_byte)
    );
    exec_all(&mut s, "DELETE FROM p").await?;
    let after = usage();
    assert_eq!(
      read_delta(children, after),
      (3, children.write_byte - parents.write_byte)
    );
    assert_eq!(after.write_row_cnt - children.write_row_cnt, 5);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn reverse_probe_and_unindexed_cascade_include_filtered_rows() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for action in ["RESTRICT", "NO ACTION", "CASCADE"] {
      let (engine, mut s, org, db) = new_session().await?;
      let usage = || engine.committed_usage(org, db);
      exec_all(
        &mut s,
        &format!(
          "
        CREATE TABLE p(id INT PRIMARY KEY);
        CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE {action});
        INSERT INTO p VALUES (1),(2);
      "
        ),
      )
      .await?;
      let initial = usage();
      exec_all(
        &mut s,
        "INSERT INTO c SELECT g,1 FROM generate_series(1,1050) AS g",
      )
      .await?;
      let before = usage();
      let target = if action == "CASCADE" { 1 } else { 2 };
      exec_all(&mut s, &format!("DELETE FROM p WHERE id={target}")).await?;
      let after = usage();
      assert_eq!(
        read_delta(before, after),
        (1050, before.write_byte - initial.write_byte),
        "{action}"
      );
      assert_eq!(
        after.write_row_cnt - before.write_row_cnt,
        if target == 1 { 1051 } else { 1 }
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn add_and_validate_include_child_scan_and_distinct_parents() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for enabled in [true, false] {
      let (engine, mut s, org, db) = new_session().await?;
      let usage = || engine.committed_usage(org, db);
      exec_all(
        &mut s,
        "
        CREATE TABLE p(id INT PRIMARY KEY);
        CREATE TABLE c(id INT PRIMARY KEY, pid INT);
      ",
      )
      .await?;
      let initial = usage();
      exec_all(
        &mut s,
        "INSERT INTO p VALUES (1),(2); INSERT INTO c VALUES (1,1),(2,2),(3,1),(4,NULL)",
      )
      .await?;
      let before = usage();
      s.set_foreign_key_checks(enabled);
      exec_all(
        &mut s,
        "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p(id)",
      )
      .await?;
      if !enabled {
        assert_eq!(read_delta(before, usage()), (0, 0));
        exec_all(&mut s, "ALTER TABLE c VALIDATE CONSTRAINT c_fk").await?;
      }
      assert_eq!(
        read_delta(before, usage()),
        (6, before.write_byte - initial.write_byte),
        "enabled={enabled}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn wide_unindexed_cascade_reads_each_row_once_across_pages() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    let usage = || engine.committed_usage(org, db);
    exec_all(
      &mut s,
      "CREATE TABLE p(id INT PRIMARY KEY);
       CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE, pad TEXT);
       INSERT INTO p VALUES (1),(2)",
    )
    .await?;
    let initial = usage();
    // The narrow first row makes the next fetch cross the page boundary.
    // A row larger than a whole page must still make forward progress.
    exec_all(
      &mut s,
      "INSERT INTO c VALUES
         (1,1,'x'), (2,1,repeat('x',100000)), (3,1,repeat('x',100000)),
         (4,1,repeat('x',100000)), (5,1,repeat('x',300000)), (6,1,'tail')",
    )
    .await?;
    let before = usage();
    let expected = (6, before.write_byte - initial.write_byte);
    exec_all(&mut s, "DELETE FROM p WHERE id=2").await?;
    let miss = usage();
    assert_eq!(read_delta(before, miss), expected);
    exec_all(&mut s, "DELETE FROM p WHERE id=1").await?;
    let hit = usage();
    assert_eq!(read_delta(miss, hit), expected);
    assert_eq!(hit.write_row_cnt - miss.write_row_cnt, 7);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cascade_index_limits_reverse_reads_to_one_of_1050() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for indexed in [false, true] {
      let (engine, mut s, org, db) = new_session().await?;
      let usage = || engine.committed_usage(org, db);
      exec_all(
        &mut s,
        "
        CREATE TABLE p(id INT PRIMARY KEY);
        CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE);
        INSERT INTO p VALUES(1),(2),(3);
      ",
      )
      .await?;
      if indexed {
        exec_all(&mut s, "CREATE INDEX c_pid ON c(pid)").await?;
      }
      let setup = usage();
      exec_all(
        &mut s,
        "INSERT INTO c SELECT g,1 FROM generate_series(1,1049) AS g",
      )
      .await?;
      let one = usage();
      exec_all(&mut s, "INSERT INTO c VALUES(1050,2)").await?;
      let before = usage();
      exec_all(&mut s, "DELETE FROM p WHERE id=3").await?;
      let miss = usage();
      exec_all(&mut s, "DELETE FROM p WHERE id=2").await?;
      let hit = usage();
      let miss_read = read_delta(before, miss);
      let hit_read = read_delta(miss, hit);
      let full = (1050, before.write_byte - setup.write_byte);
      assert_eq!(miss_read, if indexed { (0, 0) } else { full });
      assert_eq!(
        hit_read,
        if indexed {
          (1, before.write_byte - one.write_byte)
        } else {
          full
        }
      );
      assert_eq!(hit.write_row_cnt - miss.write_row_cnt, 2);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn inline_reference_reuses_precheck_and_reaches_both_ledgers() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    let usage = || engine.committed_usage(org, db);
    let (sender, receiver) = channel_pair(32);
    engine.set_usage_sink(sender.sink());
    let mut collector = receiver.into_collector_with_id(1, 1, EngineId::PG);
    exec_all(
      &mut s,
      "CREATE TABLE p(id INT PRIMARY KEY); CREATE TABLE c(id INT PRIMARY KEY)",
    )
    .await?;
    let initial = usage();
    exec_all(
      &mut s,
      "INSERT INTO p VALUES(1); INSERT INTO c VALUES(1),(2)",
    )
    .await?;
    let before = usage();
    exec_all(
      &mut s,
      "ALTER TABLE c ADD COLUMN pid INT DEFAULT 1 REFERENCES p(id)",
    )
    .await?;
    let expected = (3, before.write_byte - initial.write_byte);
    assert_eq!(read_delta(before, usage()), expected);
    engine.flush_local_usage();
    let store = engine.usage_store()?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    collector.flush(&store, budget, &token).await?;
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineId::PG),
        &all_colocated_range(),
        budget,
        &token,
      )
      .await?;
    let mut db_usage = RawUsageDelta::default();
    let mut user_usage = RawUsageDelta::default();
    for row in rows {
      if !matches!(
        parse_colocated_usage_key(&row.key),
        Some((_, UsageDeltaRow::TABLE, b'r'))
      ) {
        continue;
      }
      let entry = decode_usage_delta_row(&row.key, &row.value)?;
      if entry.tenant_id != org.get() {
        continue;
      }
      match entry.subject_kind {
        SUBJECT_DB if entry.subject_id == db.get() => db_usage.add(raw_delta_from_row(&entry)),
        SUBJECT_USER if entry.subject_id == s.auth().principal_id.get() => {
          user_usage.add(raw_delta_from_row(&entry))
        }
        _ => {}
      }
    }
    for item in [db_usage, user_usage] {
      assert_eq!((item.read_row_cnt, item.read_byte), expected);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ddl_after_savepoint_cannot_keep_rolled_back_parent() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    exec_all(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id));
      BEGIN;
      SAVEPOINT before_ddl;
      CREATE TABLE marker(id INT PRIMARY KEY);
      INSERT INTO p VALUES(7);
      INSERT INTO c VALUES(1,7);
      ROLLBACK TO before_ddl;
    ",
    )
    .await?;
    assert_eq!(
      cell_str(&mut s, "SELECT count(*) FROM p").await?.as_deref(),
      Some("0")
    );
    assert_eq!(
      exec_err(&mut s, "INSERT INTO c VALUES(2,7)").await?,
      "23503"
    );
    exec_all(&mut s, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn restrict_self_update_excludes_only_the_old_row() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for (key, indexed) in [
      ("PRIMARY KEY", false),
      ("PRIMARY KEY", true),
      ("UNIQUE", false),
      ("UNIQUE", true),
    ] {
      let (_, mut s, ..) = new_session().await?;
      exec_all(
        &mut s,
        &format!(
          "CREATE TABLE node(
            id INT {key},
            pid INT REFERENCES node(id) ON UPDATE RESTRICT ON DELETE RESTRICT
          );
          INSERT INTO node VALUES(1,1);"
        ),
      )
      .await?;
      if indexed {
        exec_all(&mut s, "CREATE INDEX node_pid ON node(pid)").await?;
      }
      exec_all(&mut s, "UPDATE node SET id=2, pid=2 WHERE id=1").await?;
      exec_all(&mut s, "INSERT INTO node VALUES(5,NULL)").await?;
      for sql in [
        "UPDATE node SET id=3 WHERE id=2",
        "UPDATE node SET id=6,pid=5 WHERE id=5",
      ] {
        assert_eq!(exec_err(&mut s, sql).await?, "23503");
      }
      exec_all(&mut s, "INSERT INTO node VALUES(4,2)").await?;
      for sql in [
        "UPDATE node SET id=3,pid=3 WHERE id=2",
        "DELETE FROM node WHERE id=2",
      ] {
        assert_eq!(exec_err(&mut s, sql).await?, "23503");
      }
      exec_all(
        &mut s,
        "DELETE FROM node WHERE id=4; DELETE FROM node WHERE id=2",
      )
      .await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn leaf_delete_invalidates_both_parent_and_leaf_references() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    exec_all(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY) PARTITION BY RANGE(id);
      CREATE TABLE leaf PARTITION OF p FOR VALUES FROM (0) TO (20);
      CREATE TABLE cp(id INT PRIMARY KEY, pid INT REFERENCES p(id));
      CREATE TABLE cl(id INT PRIMARY KEY, pid INT REFERENCES leaf(id));
      INSERT INTO p VALUES(7);
      BEGIN;
      INSERT INTO cp VALUES(1,7);
      INSERT INTO cl VALUES(1,7);
      DELETE FROM cp;
      DELETE FROM cl;
      DELETE FROM leaf WHERE id=7;
      SAVEPOINT probe;
    ",
    )
    .await?;
    assert_eq!(
      cell_str(&mut s, "SELECT count(*) FROM p").await?.as_deref(),
      Some("0")
    );
    for table in ["cp", "cl"] {
      assert_eq!(
        exec_err(&mut s, &format!("INSERT INTO {table} VALUES(2,7)")).await?,
        "23503"
      );
      exec_all(&mut s, "ROLLBACK TO probe").await?;
    }
    exec_all(&mut s, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn warm_parent_keeps_key_share_until_transaction_end() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    let mut peer = EmbedSqlSession::new(Rc::clone(&engine), s.auth().clone());
    let usage = || engine.committed_usage(org, db);
    exec_all(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT PRIMARY KEY,pid INT REFERENCES p(id));
      INSERT INTO p VALUES(1);
    ",
    )
    .await?;
    let initial = usage();
    exec_all(
      &mut s,
      "
      BEGIN;
      INSERT INTO c VALUES(1,1);
      SAVEPOINT inner_sp;
      INSERT INTO c VALUES(2,1);
      ROLLBACK TO inner_sp;
      RELEASE inner_sp;
      INSERT INTO c VALUES(3,1);
    ",
    )
    .await?;
    let exclusive = "SELECT id FROM p WHERE id=1 FOR UPDATE NOWAIT";
    assert_eq!(exec_err(&mut peer, exclusive).await?, "55P03");
    exec_all(&mut s, "COMMIT").await?;
    assert_eq!(read_delta(initial, usage()).0, 1);
    assert_eq!(cell_str(&mut peer, exclusive).await?.as_deref(), Some("1"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
