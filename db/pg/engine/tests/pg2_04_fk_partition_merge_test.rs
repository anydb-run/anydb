//! `PG2_04`: batched FK validation, short-circuit/paged unindexed FK checks &
//! cascades, partition DML pushdown, and streaming `MERGE`.

use std::error;

use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::SqlSessionSpi;
use fk_probe::setup_probe;
use helper::{TestResult, exec_expect_sqlstate, exec_rows, scalar_text, write_during_scan};
use hio::MockRuntime;

#[path = "support/fk_probe.rs"]
mod fk_probe;

#[path = "pg2_04_fk_partition_merge_test/helper.rs"]
mod helper;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

#[test]
fn partitioned_dml_pruning_and_secondary_index_streaming() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE p_part (id INT PRIMARY KEY, grp INT, v TEXT) PARTITION BY RANGE (id);
       CREATE TABLE p_part_0 PARTITION OF p_part FOR VALUES FROM (0) TO (100);
       CREATE TABLE p_part_1 PARTITION OF p_part FOR VALUES FROM (100) TO (200);
       CREATE TABLE p_part_2 PARTITION OF p_part FOR VALUES FROM (200) TO (300);
       CREATE TABLE p_part_3 PARTITION OF p_part FOR VALUES FROM (300) TO (400);
       CREATE TABLE p_part_4 PARTITION OF p_part FOR VALUES FROM (400) TO (500);
       CREATE TABLE p_part_5 PARTITION OF p_part FOR VALUES FROM (500) TO (600);
       CREATE TABLE p_part_6 PARTITION OF p_part FOR VALUES FROM (600) TO (700);
       CREATE TABLE p_part_7 PARTITION OF p_part FOR VALUES FROM (700) TO (800);
       CREATE INDEX idx_p_part_grp ON p_part (grp);
       INSERT INTO p_part
         SELECT p * 100 + g, g, 'init'
         FROM generate_series(0, 7) AS p, generate_series(0, 9) AS g;",
    )
    .await?;

    // Single PK point UPDATE/DELETE must route to 1 leaf without table scans.
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_part SET v = 'hit' WHERE id = 305;
       DELETE FROM p_part WHERE id = 505;",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.index_scan_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    assert_eq!(
      scalar_text(&mut session, "SELECT v FROM p_part WHERE id = 305").await?,
      "hit"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE id = 505").await?,
      "0"
    );

    // Range predicate prunes 8 leaves down to 1 leaf for PK range scan pushdown.
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_part SET v = 'rng' WHERE id >= 200 AND id < 203;",
    )
    .await?;
    assert!(
      metric.base_scan_cnt.get() <= 2,
      "expected pruned 1-leaf scan, saw base_scan_cnt={}",
      metric.base_scan_cnt.get()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE v = 'rng'").await?,
      "3"
    );

    // Secondary-index DML on partitioned table must prune leaves and use bounded index lookup.
    metric.reset();
    exec_rows(
      &mut session,
      "DELETE FROM p_part WHERE id >= 100 AND id < 200 AND grp = 7;",
    )
    .await?;
    assert!(
      metric.index_scan_cnt.get() <= 2,
      "expected pruned 1-leaf index scan, saw {}",
      metric.index_scan_cnt.get()
    );
    assert!(
      metric
        .scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim < u32::MAX),
      "unbounded scan limit observed: {:?}",
      *metric.scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE id = 107").await?,
      "0"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part").await?,
      "78"
    );

    // Partitioned PK-less table secondary-index DML must page via SCAN_PAGE + batch_get.
    exec_rows(
      &mut session,
      "CREATE TABLE p_nokey (p INT, grp INT, v TEXT) PARTITION BY RANGE (p);
       CREATE TABLE p_nokey_0 PARTITION OF p_nokey FOR VALUES FROM (0) TO (10);
       CREATE TABLE p_nokey_1 PARTITION OF p_nokey FOR VALUES FROM (10) TO (20);
       CREATE INDEX idx_p_nokey_grp ON p_nokey (grp);
       INSERT INTO p_nokey
         SELECT CASE WHEN g < 20 THEN 5 ELSE 15 END, g % 5, 'n'
         FROM generate_series(0, 39) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_nokey SET v = 'u' WHERE p = 5 AND grp = 2;",
    )
    .await?;
    assert!(
      metric.scan_limit_li.borrow().iter().all(|&lim| lim <= 1024),
      "expected bounded SCAN_PAGE index scan, saw {:?}",
      *metric.scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_nokey WHERE v = 'u'").await?,
      "4"
    );
    Ok(())
  }))
}

#[test]
fn alter_add_fk_and_batch_probe_stay_constant_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE fk_parent (id INT PRIMARY KEY, code INT UNIQUE);
       INSERT INTO fk_parent SELECT g, g * 10 FROM generate_series(1, 1050) AS g;
       CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT);
       INSERT INTO fk_child SELECT g, g FROM generate_series(1, 1000) AS g;",
    )
    .await?;

    // ALTER TABLE ADD FOREIGN KEY over 1,000 existing rows must batch-probe instead of 1,000 point RPCs.
    metric.reset();
    exec_rows(
      &mut session,
      "ALTER TABLE fk_child ADD CONSTRAINT fk_cp FOREIGN KEY (pid) REFERENCES fk_parent (id);",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 16 && metric.get_req_cnt.get() <= 20,
      "expected O(1) batched FK validation RPCs, saw lock_req={} get_req={}",
      metric.lock_req_cnt.get(),
      metric.get_req_cnt.get()
    );
    assert_eq!(metric.base_scan_cnt.get(), 1); // Child table scan itself, not parent scans.

    // Multi-row INSERT must also batch FK probes.
    exec_rows(&mut session, "DELETE FROM fk_child WHERE id > 500;").await?;
    metric.reset();
    exec_rows(
      &mut session,
      "INSERT INTO fk_child SELECT g, g FROM generate_series(501, 1000) AS g;",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 8,
      "expected O(1) batched FK prefetch lock RPCs on multi-row INSERT, saw {}",
      metric.lock_req_cnt.get()
    );

    // Non-matching orphan row fails ADD FOREIGN KEY cleanly with 23503.
    exec_rows(
      &mut session,
      "CREATE TABLE fk_bad (id INT PRIMARY KEY, pid INT);
       INSERT INTO fk_bad SELECT g, g FROM generate_series(1, 50) AS g;
       INSERT INTO fk_bad VALUES (9999, 99999);",
    )
    .await?;
    exec_expect_sqlstate(
      &mut session,
      "ALTER TABLE fk_bad ADD CONSTRAINT fk_bad_p FOREIGN KEY (pid) REFERENCES fk_parent (id);",
      "23503",
    )
    .await?;

    // Unique secondary index referenced by FK also validates in O(1) batches.
    exec_rows(
      &mut session,
      "CREATE TABLE fk_u_child (id INT PRIMARY KEY, pcode INT);
       INSERT INTO fk_u_child SELECT g, g * 10 FROM generate_series(1, 400) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(
      &mut session,
      "ALTER TABLE fk_u_child ADD CONSTRAINT fk_uc FOREIGN KEY (pcode) REFERENCES fk_parent (code);",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 16 && metric.batch_get_req_cnt.get() <= 16,
      "expected batched unique-index FK validation, saw lock_req={} batch_get={}",
      metric.lock_req_cnt.get(),
      metric.batch_get_req_cnt.get()
    );
    Ok(())
  }))
}

#[test]
fn unindexed_fk_restrict_short_circuits_and_cascade_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE p_rest (id INT PRIMARY KEY);
       INSERT INTO p_rest VALUES (1), (2);
       CREATE TABLE ch_rest (
         cid INT PRIMARY KEY,
         pid INT REFERENCES p_rest (id) ON DELETE RESTRICT,
         pad TEXT
       );
       INSERT INTO ch_rest
         SELECT g, CASE WHEN g = 1 THEN 1 ELSE 2 END, repeat('x', 1200)
         FROM generate_series(1, 1000) AS g;",
    )
    .await?;

    // Unindexed RESTRICT hitting early row must short-circuit without reading the full table.
    metric.reset();
    exec_expect_sqlstate(&mut session, "DELETE FROM p_rest WHERE id = 1;", "23503").await?;
    assert!(
      metric.scan_row_cnt.get() < 400,
      "expected early short-circuit on unindexed RESTRICT, scanned {} rows",
      metric.scan_row_cnt.get()
    );
    assert!(
      metric
        .base_scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim <= 1024),
      "expected bounded TablePageCursor limits, saw {:?}",
      *metric.base_scan_limit_li.borrow()
    );

    // Unindexed CASCADE across multi-page (>256 KiB) child table must page cleanly and mutate all matches.
    exec_rows(
      &mut session,
      "CREATE TABLE p_cas (id INT PRIMARY KEY);
       INSERT INTO p_cas VALUES (10), (20);
       CREATE TABLE ch_cas (
         cid INT PRIMARY KEY,
         pid INT REFERENCES p_cas (id) ON DELETE CASCADE ON UPDATE CASCADE,
         pad TEXT
       );
       INSERT INTO ch_cas
         SELECT g, CASE WHEN g IN (1, 250, 500) THEN 10 ELSE 20 END, repeat('y', 800)
         FROM generate_series(1, 520) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(&mut session, "UPDATE p_cas SET id = 11 WHERE id = 10;").await?;
    assert!(
      metric
        .base_scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim <= 1024),
      "expected bounded TablePageCursor limits during CASCADE UPDATE, saw {:?}",
      *metric.base_scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas WHERE pid = 11").await?,
      "3"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas WHERE pid = 10").await?,
      "0"
    );

    exec_rows(&mut session, "DELETE FROM p_cas WHERE id = 11;").await?;
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas").await?,
      "517"
    );
    Ok(())
  }))
}

#[test]
fn streaming_merge_handles_partitioned_and_pkless_targets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE m_tgt (id INT PRIMARY KEY, k INT, val TEXT) PARTITION BY RANGE (id);
       CREATE TABLE m_tgt_0 PARTITION OF m_tgt FOR VALUES FROM (0) TO (100);
       CREATE TABLE m_tgt_1 PARTITION OF m_tgt FOR VALUES FROM (100) TO (200);
       CREATE TABLE m_tgt_2 PARTITION OF m_tgt FOR VALUES FROM (200) TO (300);
       CREATE TABLE m_tgt_3 PARTITION OF m_tgt FOR VALUES FROM (300) TO (400);
       CREATE TABLE m_src (id INT PRIMARY KEY, k INT, val TEXT);
       INSERT INTO m_tgt SELECT g, 1, 'old' FROM generate_series(1, 300) AS g;
       INSERT INTO m_src
         SELECT g, CASE WHEN g % 3 = 0 THEN 0 ELSE 2 END, 'new'
         FROM generate_series(251, 350) AS g;",
    )
    .await?;

    metric.reset();
    exec_rows(
      &mut session,
      "MERGE INTO m_tgt AS t
       USING m_src AS s
       ON t.id = s.id
       WHEN MATCHED AND s.k = 0 THEN DELETE
       WHEN MATCHED THEN UPDATE SET k = s.k, val = s.val
       WHEN NOT MATCHED THEN INSERT (id, k, val) VALUES (s.id, s.k, s.val);",
    )
    .await?;
    assert!(
      metric
        .scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim < u32::MAX),
      "expected streaming MERGE without u32::MAX scan, saw {:?}",
      *metric.scan_limit_li.borrow()
    );
    // 251..=300 matched (50 rows): multiples of 3 (252..=300 = 17 rows) deleted, 33 updated.
    // 301..=350 inserted (50 rows). Total: 300 - 17 + 50 = 333.
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM m_tgt").await?,
      "333"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM m_tgt WHERE val = 'new'").await?,
      "83"
    );

    // Also cover PK-less MERGE path (reserving synthetic row_id_li).
    exec_rows(
      &mut session,
      "CREATE TABLE m_nk (id INT, val TEXT);
       INSERT INTO m_nk VALUES (1, 'a'), (2, 'b');
       MERGE INTO m_nk AS t
       USING (VALUES (2, 'b2'), (3, 'c3')) AS s(id, val)
       ON t.id = s.id
       WHEN MATCHED THEN UPDATE SET val = s.val
       WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val);",
    )
    .await?;
    assert_eq!(
      scalar_text(
        &mut session,
        "SELECT string_agg(id || ':' || val, ',' ORDER BY id) FROM m_nk"
      )
      .await?,
      "1:a,2:b2,3:c3"
    );
    Ok(())
  }))
}

#[test]
fn connection_policy_preserves_catalog_and_isolates_row_actions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut checked, metric) = setup_probe().await?;
    let mut unchecked = EmbedSqlSession::new(instance.engine_handle(), checked.auth().clone());
    checked.set_foreign_key_checks(true);
    unchecked.set_foreign_key_checks(false);
    exec_rows(
      &mut unchecked,
      "
      CREATE TABLE parent (id INT PRIMARY KEY);
      CREATE TABLE child (
        id INT PRIMARY KEY, pid INT NOT NULL CHECK (pid > 0),
        CONSTRAINT child_fk FOREIGN KEY(pid) REFERENCES parent(id)
          ON UPDATE CASCADE ON DELETE CASCADE
      );
      INSERT INTO parent VALUES (1), (2);
      INSERT INTO child VALUES (1, 1), (2, 2), (3, 3);
      RESET ALL;
    ",
    )
    .await?;
    let show = "SHOW anydb.foreign_key_checks";
    assert_eq!(scalar_text(&mut unchecked, show).await?, "off");
    assert_eq!(scalar_text(&mut checked, show).await?, "on");
    let catalog = "SELECT pg_get_constraintdef(oid) FROM pg_constraint
      WHERE contype = 'f' AND conname = 'child_fk' AND confrelid <> 0
      AND confupdtype = 'c' AND confdeltype = 'c'";
    for session in [&mut checked, &mut unchecked] {
      let definition = scalar_text(session, catalog).await?;
      assert!(
        definition.contains("REFERENCES public.parent (id)"),
        "{definition}"
      );
      assert!(definition.contains("ON UPDATE CASCADE"));
      assert!(definition.contains("ON DELETE CASCADE"));
    }
    exec_expect_sqlstate(&mut checked, "INSERT INTO child VALUES (4, 4)", "23503").await?;
    exec_expect_sqlstate(&mut unchecked, "INSERT INTO child VALUES (4, -1)", "23514").await?;
    exec_expect_sqlstate(
      &mut unchecked,
      "INSERT INTO child VALUES (4, NULL)",
      "23502",
    )
    .await?;
    exec_expect_sqlstate(&mut unchecked, "INSERT INTO child VALUES (1, 2)", "23505").await?;
    exec_expect_sqlstate(&mut unchecked, "SET anydb.foreign_key_checks = on", "55P02").await?;
    for sql in [
      "SELECT set_config('anydb.foreign_key_checks','off',false)",
      "SELECT set_config('anydb.foreign_key_checks','off',true)",
    ] {
      exec_expect_sqlstate(&mut checked, sql, "55P02").await?;
    }
    metric.reset();
    exec_rows(
      &mut unchecked,
      "UPDATE parent SET id = 11 WHERE id = 1; DELETE FROM parent WHERE id = 11",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(
      scalar_text(&mut checked, "SELECT pid FROM child WHERE id = 1").await?,
      "1"
    );
    exec_rows(&mut checked, "UPDATE parent SET id = 12 WHERE id = 2").await?;
    assert_eq!(
      scalar_text(&mut unchecked, "SELECT pid FROM child WHERE id = 2").await?,
      "12"
    );
    exec_rows(&mut checked, "DELETE FROM parent WHERE id = 12").await?;
    assert_eq!(
      scalar_text(&mut unchecked, "SELECT count(*) FROM child").await?,
      "2"
    );
    let validate = "ALTER TABLE child VALIDATE CONSTRAINT child_fk";
    exec_expect_sqlstate(&mut unchecked, validate, "23503").await?;
    exec_rows(&mut checked, "INSERT INTO parent VALUES (1), (3)").await?;
    exec_rows(&mut checked, validate).await?;
    Ok(())
  }))
}

#[test]
fn unchecked_ddl_skips_data_probes_but_keeps_dependency_checks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut checked, metric) = setup_probe().await?;
    let mut unchecked = EmbedSqlSession::new(instance.engine_handle(), checked.auth().clone());
    unchecked.set_foreign_key_checks(false);
    exec_rows(
      &mut unchecked,
      "
      CREATE TABLE p (id INT PRIMARY KEY);
      CREATE TABLE c (id INT PRIMARY KEY, pid INT);
      INSERT INTO c VALUES (1, 99);
    ",
    )
    .await?;
    metric.reset();
    exec_rows(
      &mut unchecked,
      "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(pid) REFERENCES p(id)",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), 0);
    let valid = "SELECT convalidated FROM pg_constraint WHERE conname = 'c_fk'";
    assert_eq!(scalar_text(&mut checked, valid).await?, "f");
    exec_expect_sqlstate(&mut checked, "INSERT INTO c VALUES (2, 99)", "23503").await?;
    exec_expect_sqlstate(
      &mut unchecked,
      "ALTER TABLE c VALIDATE CONSTRAINT c_fk",
      "23503",
    )
    .await?;
    exec_rows(
      &mut checked,
      "INSERT INTO p VALUES (99); ALTER TABLE c VALIDATE CONSTRAINT c_fk",
    )
    .await?;
    assert_eq!(scalar_text(&mut unchecked, valid).await?, "t");
    exec_expect_sqlstate(&mut checked, "TRUNCATE p", "0A000").await?;
    exec_rows(&mut unchecked, "TRUNCATE p").await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT count(*) FROM c").await?,
      "1"
    );
    exec_rows(&mut unchecked, "TRUNCATE p CASCADE").await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT count(*) FROM c").await?,
      "0"
    );
    Ok(())
  }))
}

#[test]
fn unchecked_batch_skips_parent_reads_but_fires_user_trigger() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (instance, mut checked, _) = setup_probe().await?;
    let mut unchecked = EmbedSqlSession::new(instance.engine_handle(), checked.auth().clone());
    unchecked.set_foreign_key_checks(false);
    exec_rows(
      &mut unchecked,
      "
      CREATE TABLE p (id INT PRIMARY KEY);
      CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE SET NULL);
      CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.pid := NEW.pid + 1; RETURN NEW; END $$;
      CREATE TRIGGER bump BEFORE INSERT ON c FOR EACH ROW EXECUTE FUNCTION bump();
      INSERT INTO c VALUES (1,1), (2,2);
    ",
    )
    .await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT pid FROM c WHERE id=1").await?,
      "2"
    );
    exec_expect_sqlstate(&mut checked, "UPDATE c SET pid=30 WHERE id=1", "23503").await?;
    exec_rows(
      &mut unchecked,
      "
      INSERT INTO p VALUES (2), (3);
      DELETE FROM p WHERE id=2;
    ",
    )
    .await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT pid FROM c WHERE id=1").await?,
      "2"
    );
    exec_rows(&mut checked, "DELETE FROM p WHERE id=3").await?;
    assert_eq!(
      scalar_text(&mut unchecked, "SELECT pid FROM c WHERE id=2").await?,
      "NULL"
    );
    Ok(())
  }))
}

#[test]
fn validation_and_cascade_use_the_parent_bound_at_ddl() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (instance, mut checked, _) = setup_probe().await?;
    let mut unchecked = EmbedSqlSession::new(instance.engine_handle(), checked.auth().clone());
    unchecked.set_foreign_key_checks(false);
    exec_rows(
      &mut unchecked,
      "
      CREATE SCHEMA east;
      CREATE SCHEMA west;
      CREATE TABLE east.p (id INT PRIMARY KEY);
      CREATE TABLE west.p (id INT PRIMARY KEY);
      CREATE TABLE west.c (id INT PRIMARY KEY, pid INT);
      SET search_path TO east, west;
      ALTER TABLE west.c ADD CONSTRAINT link FOREIGN KEY(pid) REFERENCES p(id) ON DELETE CASCADE;
      ALTER TABLE west.c ADD COLUMN extra INT REFERENCES p(id);
      INSERT INTO east.p VALUES (1);
      INSERT INTO west.p VALUES (2);
    ",
    )
    .await?;
    exec_rows(
      &mut checked,
      "
      SET search_path TO west, east;
      INSERT INTO west.c VALUES (1,1,NULL);
      ALTER TABLE west.c VALIDATE CONSTRAINT link;
      DELETE FROM west.p WHERE id = 2;
    ",
    )
    .await?;
    let definition = scalar_text(
      &mut checked,
      "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname='link'",
    )
    .await?;
    assert!(definition.contains("REFERENCES east.p"), "{definition}");
    exec_expect_sqlstate(&mut checked, "INSERT INTO west.c VALUES (2,1,2)", "23503").await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT count(*) FROM west.c").await?,
      "1"
    );
    exec_rows(&mut checked, "DELETE FROM east.p WHERE id = 1").await?;
    assert_eq!(
      scalar_text(&mut checked, "SELECT count(*) FROM west.c").await?,
      "0"
    );
    Ok(())
  }))
}

#[test]
fn locked_parent_must_still_have_the_probed_unique_key() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for count in [1, 2] {
      let (instance, mut child, metric) = setup_probe().await?;
      exec_rows(
        &mut child,
        &format!(
          "
        CREATE TABLE p(id INT PRIMARY KEY, code INT UNIQUE);
        CREATE TABLE c(id INT PRIMARY KEY, code INT REFERENCES p(code));
        CREATE TABLE src(id INT PRIMARY KEY, code INT);
        INSERT INTO p VALUES(1,10);
        INSERT INTO src SELECT g,10 FROM generate_series(1,{count}) AS g;
        BEGIN ISOLATION LEVEL READ COMMITTED;
      "
        ),
      )
      .await?;
      let result = write_during_scan(
        &instance,
        &mut child,
        &metric,
        "src",
        "INSERT INTO c SELECT id,code FROM src",
        "UPDATE p SET code=20 WHERE id=1",
      )
      .await;
      assert!(
        matches!(result, Err(ref e) if e.to_string().starts_with("23503:")),
        "{result:?}"
      );
      exec_rows(&mut child, "ROLLBACK").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cascade_rechecks_locked_child_key() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for action in ["DELETE FROM p WHERE id=1", "UPDATE p SET id=3 WHERE id=1"] {
      let (instance, mut parent, metric) = setup_probe().await?;
      exec_rows(
        &mut parent,
        "
        CREATE TABLE p(id INT PRIMARY KEY, k INT, UNIQUE(id,k));
        CREATE TABLE c(id INT PRIMARY KEY, pid INT, k INT,
          FOREIGN KEY(pid,k) REFERENCES p(id,k) ON DELETE CASCADE ON UPDATE CASCADE);
        INSERT INTO p VALUES(1,10),(2,10);
        INSERT INTO c VALUES(1,1,10),(2,1,10),(3,1,10);
        BEGIN ISOLATION LEVEL READ COMMITTED;
      ",
      )
      .await?;
      write_during_scan(
        &instance,
        &mut parent,
        &metric,
        "c",
        action,
        "UPDATE c SET pid=2 WHERE id=1; UPDATE c SET k=NULL WHERE id=2",
      )
      .await?;
      exec_rows(&mut parent, "COMMIT").await?;
      let mut expected = vec![
        vec![
          Some("1".to_string()),
          Some("2".to_string()),
          Some("10".to_string()),
        ],
        vec![Some("2".to_string()), Some("1".to_string()), None],
      ];
      if action.starts_with("UPDATE") {
        expected.push(vec![
          Some("3".to_string()),
          Some("3".to_string()),
          Some("10".to_string()),
        ]);
      }
      assert_eq!(
        exec_rows(&mut parent, "SELECT id,pid,k FROM c ORDER BY id").await?,
        expected,
        "{action}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cascade_default_consumes_sequence_only_for_locked_matches() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    for action in ["DELETE FROM p WHERE id=1", "UPDATE p SET id=3 WHERE id=1"] {
      let (instance, mut parent, metric) = setup_probe().await?;
      exec_rows(
        &mut parent,
        "
        CREATE SEQUENCE child_seq START 100;
        CREATE TABLE p(id BIGINT PRIMARY KEY);
        CREATE TABLE c(id INT PRIMARY KEY, pid BIGINT DEFAULT nextval('child_seq')
          REFERENCES p(id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT);
        INSERT INTO p VALUES(1),(2),(100),(101),(102);
        INSERT INTO c VALUES(1,1),(2,1),(3,1);
        BEGIN ISOLATION LEVEL READ COMMITTED;
      ",
      )
      .await?;
      write_during_scan(
        &instance,
        &mut parent,
        &metric,
        "c",
        action,
        "UPDATE c SET pid=2 WHERE id=1",
      )
      .await?;
      exec_rows(&mut parent, "COMMIT").await?;
      assert_eq!(
        exec_rows(&mut parent, "SELECT pid FROM c ORDER BY id").await?,
        [["2"], ["100"], ["101"]].map(|row| row.map(|v| Some(v.to_owned()))),
        "{action}"
      );
      assert_eq!(
        scalar_text(&mut parent, "SELECT nextval('child_seq')").await?,
        "102"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cascade_default_is_distinct_from_an_identical_generated_expression() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut session, _) = setup_probe().await?;
    exec_rows(
      &mut session,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT PRIMARY KEY, pid INT DEFAULT 10 REFERENCES p(id) ON DELETE SET DEFAULT,
        derived INT GENERATED ALWAYS AS (10) STORED);
      INSERT INTO p VALUES(1),(10);
      INSERT INTO c(id,pid) VALUES(1,1);
      DELETE FROM p WHERE id=1;
    ",
    )
    .await?;
    assert_eq!(
      exec_rows(&mut session, "SELECT pid,derived FROM c").await?,
      [[Some("10".to_owned()), Some("10".to_owned())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
