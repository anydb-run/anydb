//! Regression coverage for `r7d11`: `ALTER TABLE ... ADD CONSTRAINT` for
//! `UNIQUE`, `PRIMARY KEY`, `CHECK`, `FOREIGN KEY`, `NOT VALID`, default name
//! deduplication, existing-row rejection, partitions, atomic multi-action
//! rollback, and `pg_constraint` / `pg_get_constraintdef`.

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::handle_col;
use anydb_store::TableStore;
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use helper::{TestResult, index_entry_counts, run_block, run_detached_fk_case};

use crate::{ddl, ddl_error, ddl_query, dir_meta, fk_probe::setup_probe};

#[path = "r7d11_add_constraint/helper.rs"]
mod helper;

#[test]
fn add_constraint_unique_pk_check_and_default_names() -> TestResult {
  run_block(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE t (id int4, code text, qty int4)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)",
    )
    .await?;

    // Invalid existing rows must be rejected before committing constraints.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE t ADD CONSTRAINT chk_qty CHECK (qty > 15)"
      )
      .await?
      .sqlstate,
      "23514"
    );
    // Bad column reference in CHECK must be rejected even on empty/unvalidated paths.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE t ADD CONSTRAINT chk_bad CHECK (no_col > 0)"
      )
      .await?
      .sqlstate,
      "42703"
    );

    // Valid CHECK, UNIQUE (with default name deduplication), and PRIMARY KEY (rekeys existing rows).
    run(&mut session, "ALTER TABLE t ADD CHECK (qty > 0)").await?;
    run(&mut session, "ALTER TABLE t ADD CHECK (qty < 1000)").await?;
    run(&mut session, "ALTER TABLE t ADD UNIQUE (code)").await?;
    run(&mut session, "ALTER TABLE t ADD UNIQUE (code)").await?;
    run(&mut session, "ALTER TABLE t ADD PRIMARY KEY (id)").await?;

    // Second PRIMARY KEY rejected with 42P16; NOT VALID on PK/UNIQUE rejected with 0A000.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD PRIMARY KEY (qty)")
        .await?
        .sqlstate,
      "42P16"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD UNIQUE (qty) NOT VALID")
        .await?
        .sqlstate,
      "0A000"
    );
    // Duplicate constraint / relation names rejected.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE t ADD CONSTRAINT t_check CHECK (qty > 1)"
      )
      .await?
      .sqlstate,
      "42710"
    );

    // Existing row constraints must enforce on subsequent DML.
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (1, 'c', 5)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (NULL, 'c', 5)")
        .await?
        .sqlstate,
      "23502"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, 'a', 5)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, 'c', -1)")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO t VALUES (3, 'c', 30)").await?;

    // Verify default names + deduplication + pg_get_constraintdef via pg_constraint.
    let check_out = run(
      &mut session,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'c'",
    )
    .await?;
    assert_eq!(cell(&check_out, 0, 0), "t_check,t_check1");

    let uq_out = run(
      &mut session,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'u'",
    )
    .await?;
    assert_eq!(cell(&uq_out, 0, 0), "t_code_key,t_code_key1");

    let pk_def_out = run(
      &mut session,
      "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'p'",
    )
    .await?;
    assert_eq!(cell(&pk_def_out, 0, 0), "PRIMARY KEY (id)");

    let pk_ind_out = run(
      &mut session,
      "SELECT conindid::int8 FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'p'",
    )
    .await?;
    let pk_conindid: i64 = cell(&pk_ind_out, 0, 0).parse()?;
    assert!(pk_conindid > 0);
    let uq_ind_out = run(
      &mut session,
      "SELECT conindid::int8 FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 't_code_key'",
    )
    .await?;
    let uq_conindid: i64 = cell(&uq_ind_out, 0, 0).parse()?;
    assert!(uq_conindid > 0);

    // Table with NULLs or duplicates cannot add PRIMARY KEY or UNIQUE.
    run(&mut session, "CREATE TABLE bad (id int4, v text)").await?;
    run(&mut session, "INSERT INTO bad VALUES (NULL, 'x'), (1, 'x')").await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE bad ADD PRIMARY KEY (id)")
        .await?
        .sqlstate,
      "23502"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE bad ADD UNIQUE (v)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok(())
  })
}

#[test]
fn add_constraint_foreign_key_not_valid_and_cascades() -> TestResult {
  run_block(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE parent (id int4 PRIMARY KEY, tag text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO parent VALUES (1, 'one'), (2, 'two')",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE child (cid int4 PRIMARY KEY, pid int4, note text)",
    )
    .await?;
    run(&mut session, "INSERT INTO child VALUES (10, 999, 'orphan')").await?;

    // Existing orphan rejects validated FK with 23503.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id)",
      )
      .await?
      .sqlstate,
      "23503"
    );
    // MATCH PARTIAL is rejected with 0A000.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_partial FOREIGN KEY (pid) REFERENCES parent (id) MATCH PARTIAL",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    // Referencing non-unique parent column is rejected with 42830.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_nounique FOREIGN KEY (note) REFERENCES parent (tag)",
      )
      .await?
      .sqlstate,
      "42830"
    );
    // Incompatible types rejected with 42804.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_badty FOREIGN KEY (note) REFERENCES parent (id)",
      )
      .await?
      .sqlstate,
      "42804"
    );

    // NOT VALID skips existing orphan check, yet enforces future inserts.
    run(
      &mut session,
      "ALTER TABLE child ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id) ON DELETE CASCADE ON UPDATE RESTRICT NOT VALID",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO child VALUES (11, 888, 'bad')")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "INSERT INTO child VALUES (11, 1, 'good')").await?;
    // While child (11, 1) exists, ON UPDATE RESTRICT rejects re-keying the parent (23503),
    // and ON DELETE CASCADE removes both parent and referencing child row.
    assert_eq!(
      run_err(&mut session, "UPDATE parent SET id = 99 WHERE id = 1")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "DELETE FROM parent WHERE id = 1").await?;
    let child_cnt_out = run(&mut session, "SELECT count(*) FROM child WHERE cid = 11").await?;
    assert_eq!(cell(&child_cnt_out, 0, 0), "0");
    let cnt_out = run(&mut session, "SELECT count(*) FROM parent WHERE id = 1").await?;
    assert_eq!(cell(&cnt_out, 0, 0), "0");

    let fk_def_out = run(
      &mut session,
      "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'child'::regclass AND conname = 'fk_p'",
    )
    .await?;
    let fk_def = cell(&fk_def_out, 0, 0);
    assert!(
      fk_def.contains("FOREIGN KEY (pid) REFERENCES public.parent (id)"),
      "got: {fk_def}"
    );
    assert!(fk_def.contains("ON UPDATE RESTRICT"), "got: {fk_def}");
    assert!(fk_def.contains("ON DELETE CASCADE"), "got: {fk_def}");

    // CHECK ... NOT VALID also skips existing row check and rejects future violating inserts.
    run(
      &mut session,
      "ALTER TABLE child ADD CONSTRAINT chk_nv CHECK (cid > 50) NOT VALID",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "INSERT INTO child VALUES (12, 2, 'too_small')"
      )
      .await?
      .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO child VALUES (60, 2, 'ok')").await?;
    Ok(())
  })
}

#[test]
fn add_constraint_multi_action_atomic_rollback_and_partitions() -> TestResult {
  run_block(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE multi (a int4, b int4)").await?;
    run(&mut session, "INSERT INTO multi VALUES (1, -5), (2, 10)").await?;

    // Earlier UNIQUE succeeds, later CHECK fails -> entire ALTER TABLE rolls back cleanly,
    // including dropping the backing unique index on `a`!
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE multi ADD CONSTRAINT uq_a UNIQUE (a), ADD CONSTRAINT chk_b CHECK (b > 0)",
      )
      .await?
      .sqlstate,
      "23514"
    );
    let con_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'multi'::regclass",
    )
    .await?;
    assert_eq!(cell(&con_cnt_out, 0, 0), "0");
    // Duplicate `a = 1` insert succeeds because `uq_a` and its index were rolled back.
    run(&mut session, "INSERT INTO multi VALUES (1, 99)").await?;

    // Earlier PRIMARY KEY succeeds + rekeys rows, later CHECK fails -> PK & row handles roll back!
    run(&mut session, "DELETE FROM multi WHERE a = 1 AND b = 99").await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE multi ADD CONSTRAINT pk_a PRIMARY KEY (a), ADD CONSTRAINT chk_b CHECK (b > 0)",
      )
      .await?
      .sqlstate,
      "23514"
    );
    let pk_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'multi'::regclass AND contype IN ('p', 'n')",
    )
    .await?;
    assert_eq!(cell(&pk_cnt_out, 0, 0), "0");
    // Rows are still accessible and duplicate/NULL `a` works after rollback.
    run(&mut session, "INSERT INTO multi VALUES (NULL, 1)").await?;
    let total_out = run(&mut session, "SELECT count(*) FROM multi").await?;
    assert_eq!(cell(&total_out, 0, 0), "3");

    // Partitioned table propagation + validation.
    run(
      &mut session,
      "CREATE TABLE p (k int4, v int4) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(&mut session, "INSERT INTO p VALUES (10, 5)").await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE p ADD CONSTRAINT chk_no_inh CHECK (v > 0) NO INHERIT",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE p ADD CONSTRAINT chk_v CHECK (v > 10)"
      )
      .await?
      .sqlstate,
      "23514"
    );
    run(
      &mut session,
      "ALTER TABLE p ADD CONSTRAINT pk_p PRIMARY KEY (k), ADD CONSTRAINT chk_v CHECK (v > 0)",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO p VALUES (10, 8)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO p VALUES (20, -1)")
        .await?
        .sqlstate,
      "23514"
    );
    let p1_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'p1'::regclass AND contype IN ('p', 'c')",
    )
    .await?;
    assert_eq!(cell(&p1_cnt_out, 0, 0), "2");
    Ok(())
  })
}

#[test]
fn add_primary_key_rekeys_crossed_handles_without_row_or_index_loss() -> TestResult {
  run_block(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int4, tag text)").await?;
    run(&mut session, "CREATE INDEX t_id_idx ON t (id)").await?;
    run(&mut session, "CREATE INDEX t_tag_idx ON t (tag)").await?;
    // Without a primary key, both rows receive implicit row handles 1 and 2.
    // Their primary keys cross those handles: (2, 'same') => handle 2 and
    // (1, 'same') => handle 1. A single delete-then-insert loop deletes the
    // first row again while processing the second one, and the non-unique
    // tag index has identical secondary keys whose handle suffixes also cross.
    run(&mut session, "INSERT INTO t VALUES (2, 'same')").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 'same')").await?;
    run(&mut session, "ALTER TABLE t ADD PRIMARY KEY (id)").await?;

    let rows = run(
      &mut session,
      "SELECT string_agg(id::text || ':' || tag, ',' ORDER BY id) FROM t",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "1:same,2:same");

    let hit = run(&mut session, "SELECT tag FROM t WHERE id = 2").await?;
    assert_eq!(cell(&hit, 0, 0), "same");
    let hit = run(&mut session, "SELECT tag FROM t WHERE id = 1").await?;
    assert_eq!(cell(&hit, 0, 0), "same");
    let miss = run(&mut session, "SELECT tag FROM t WHERE id = 3").await?;
    assert!(miss.row_li.is_empty());

    let indexed = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE tag = 'same'",
    )
    .await?;
    assert_eq!(cell(&indexed, 0, 0), "1,2");

    // Both B-tree indexes must hold exactly one entry per surviving row.
    for (index_name, count) in
      index_entry_counts(&engine, org_id, db_id, "t", &["t_id_idx", "t_tag_idx"]).await?
    {
      assert_eq!(count, 2, "index {index_name} has {count} entries");
    }
    Ok(())
  })
}

#[test]
fn unsupported_fk_enforcement_is_rejected_before_writing() -> TestResult {
  run_block(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE parent (id int4 PRIMARY KEY)").await?;
    run(&mut session, "CREATE TABLE child (pid int4)").await?;
    for sql in [
      "CREATE TABLE new_child (pid int4 REFERENCES parent(id) NOT ENFORCED)",
      "CREATE TABLE new_child (pid int4, FOREIGN KEY (pid) REFERENCES parent(id) NOT ENFORCED)",
      "ALTER TABLE child ADD COLUMN a int4 REFERENCES parent(id) NOT ENFORCED",
      "ALTER TABLE child ADD FOREIGN KEY (pid) REFERENCES parent(id) NOT ENFORCED",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
    }
    run(&mut session, "CREATE TABLE new_child (id int4)").await?;
    run(&mut session, "ALTER TABLE child ADD COLUMN a int4").await?;
    run(&mut session, "INSERT INTO child VALUES (1, 2)").await?;
    Ok(())
  })
}

#[test]
fn fk_history_sizes_storage_batches_by_row_layout() -> TestResult {
  run_block(async {
    let (instance, mut s, metric) = setup_probe().await?;
    let engine = instance.engine_handle();
    run(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      INSERT INTO p SELECT g FROM generate_series(1,1000) AS g;
      CREATE TABLE narrow(id INT PRIMARY KEY, pid INT);
      CREATE TABLE wide(id INT PRIMARY KEY, pid INT, pad TEXT);
      INSERT INTO narrow SELECT g,g FROM generate_series(1,1000) AS g;
      INSERT INTO wide SELECT g,g,repeat('w',1200) FROM generate_series(1,1000) AS g;
    ",
    )
    .await?;
    for name in ["narrow", "wide"] {
      let meta = dir_meta(
        &engine,
        OrgId::new(s.auth().tenant_id.get()),
        DatabaseId::new(s.auth().db_id.get()),
        name,
      )
      .ok_or("missing child")?;
      let handle = handle_col(&meta);
      let pid = meta.column_li[1].col_id;
      let store = TableStore::new(meta, handle)?;
      *metric.scan_prefix_filter.borrow_mut() = Some(store.row_prefix());
      // The previous whole-table collector requested 1024 rows at a time.
      // This input fits in one such request, regardless of its byte size.
      let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
      metric.reset();
      assert_eq!(
        store.scan(&mut txn, None, None, 1024, &[pid]).await?.len(),
        1000
      );
      txn.rollback().await?;
      let baseline = metric.filtered_scan_byte_li.borrow().clone();
      metric.reset();
      run(
        &mut s,
        &format!("ALTER TABLE {name} ADD FOREIGN KEY(pid) REFERENCES p(id)"),
      )
      .await?;
      let reads = metric.filtered_scan_byte_li.borrow();
      assert_eq!(reads.iter().sum::<usize>(), baseline.iter().sum::<usize>());
      assert_eq!(metric.base_get_key_cnt.get(), 1000);
      if name == "narrow" {
        assert_eq!(*reads, baseline);
      } else {
        assert!(reads.len() < 20);
        assert!(reads.iter().all(|&bytes| bytes <= 256 * 1024));
      }
    }
    Ok(())
  })
}

#[test]
fn fk_history_stops_on_the_first_bad_page_and_rechecks_the_tail() -> TestResult {
  run_block(async {
    let (_instance, mut s, metric) = setup_probe().await?;
    run(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT PRIMARY KEY, pid INT, pad TEXT);
      INSERT INTO c VALUES (0,1,repeat('x',300000));
      INSERT INTO c SELECT g,1,'narrow' FROM generate_series(1,2300) AS g;
      INSERT INTO c VALUES (2301,2,'tail');
    ",
    )
    .await?;
    let add = "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(pid) REFERENCES p";
    let validate = "ALTER TABLE c VALIDATE CONSTRAINT c_fk";
    metric.reset();
    assert_eq!(run_err(&mut s, add).await?.sqlstate, "23503");
    assert!(
      metric.scan_row_cnt.get() < 2300,
      "read past the first invalid page: {}",
      metric.scan_row_cnt.get()
    );
    run(&mut s, "INSERT INTO p VALUES(1)").await?;
    run(&mut s, &format!("{add} NOT VALID")).await?;
    assert_eq!(run_err(&mut s, validate).await?.sqlstate, "23503");
    let state =
      "SELECT convalidated FROM pg_constraint WHERE conrelid='c'::regclass AND conname='c_fk'";
    assert_eq!(cell(&run(&mut s, state).await?, 0, 0), "f");
    run(&mut s, "INSERT INTO p VALUES(2)").await?;
    metric.reset();
    run(&mut s, validate).await?;
    assert!(
      metric.base_scan_cnt.get() < 64,
      "a wide first row prevented batched scans of narrow rows: {}",
      metric.base_scan_cnt.get()
    );
    assert_eq!(
      metric.base_get_key_cnt.get(),
      2,
      "repeated parent keys must share one probe across pages"
    );
    assert_eq!(cell(&run(&mut s, state).await?, 0, 0), "t");
    Ok(())
  })
}

#[test]
fn fk_history_streams_inline_defaults_and_charges_wide_rows_once() -> TestResult {
  run_block(async {
    let (engine, mut s, org, db) = new_session().await?;
    let usage = || engine.committed_usage(org, db);
    run(
      &mut s,
      "CREATE TABLE p(id INT PRIMARY KEY); CREATE TABLE c(id INT PRIMARY KEY, pad TEXT)",
    )
    .await?;
    let initial = usage();
    run(
      &mut s,
      "
      INSERT INTO p VALUES(7);
      INSERT INTO c SELECT g,'x' FROM generate_series(1,1050) AS g;
      INSERT INTO c VALUES(1051,repeat('w',300000)), (1052,'tail');
    ",
    )
    .await?;
    let before = usage();
    run(
      &mut s,
      "ALTER TABLE c ADD COLUMN pid INT DEFAULT 7 REFERENCES p(id)",
    )
    .await?;
    let after = usage();
    assert_eq!(after.read_row_cnt - before.read_row_cnt, 1053);
    assert_eq!(
      after.read_byte - before.read_byte,
      before.write_byte - initial.write_byte
    );
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c ADD COLUMN bad INT DEFAULT 8 REFERENCES p(id)"
      )
      .await?
      .sqlstate,
      "23503"
    );
    run(
      &mut s,
      "ALTER TABLE c ADD COLUMN bad INT DEFAULT NULL REFERENCES p(id)",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn fk_history_matches_reordered_composite_keys_across_partitions() -> TestResult {
  run_block(async {
    let (engine, mut s, org, db) = new_session().await?;
    run(
      &mut s,
      "
      CREATE TABLE p(k INT, v INT, PRIMARY KEY(k,v)) PARTITION BY RANGE(k);
      CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10);
      CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20);
      CREATE TABLE c(id INT PRIMARY KEY, k INT, v INT) PARTITION BY RANGE(id);
      CREATE TABLE c1 PARTITION OF c FOR VALUES FROM (0) TO (10);
      CREATE TABLE c2 PARTITION OF c FOR VALUES FROM (10) TO (20);
      INSERT INTO p VALUES(2,3),(12,5);
      INSERT INTO c VALUES(1,2,3),(2,12,5),(11,2,3),(12,NULL,NULL),(13,2,NULL);
    ",
    )
    .await?;
    let add = "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(v,k) REFERENCES p(v,k) MATCH FULL";
    let err = run_err(&mut s, add).await?;
    assert_eq!(err.sqlstate, "23503");
    assert!(err.message.contains("c_fk"));
    run(&mut s, "DELETE FROM c WHERE id=13").await?;
    let before = engine.committed_usage(org, db);
    run(&mut s, add).await?;
    assert_eq!(
      engine.committed_usage(org, db).read_row_cnt - before.read_row_cnt,
      6
    );
    let valid = run(
      &mut s,
      "SELECT count(*) FROM pg_constraint WHERE conname='c_fk' AND convalidated",
    )
    .await?;
    assert_eq!(cell(&valid, 0, 0), "3");
    Ok(())
  })
}

#[test]
fn inherited_fk_follows_parent_oid_through_rename_validate_drop_and_rollback() -> TestResult {
  run_block(async {
    let (_, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT, pid INT) PARTITION BY RANGE(id);
      CREATE TABLE mid PARTITION OF c FOR VALUES FROM (0) TO (20) PARTITION BY RANGE(id);
      CREATE TABLE leaf PARTITION OF mid FOR VALUES FROM (0) TO (10);
      ALTER TABLE leaf ADD CONSTRAINT rel CHECK (id > 0) NOT VALID;
      ALTER TABLE c ADD CONSTRAINT rel FOREIGN KEY(pid) REFERENCES p ON DELETE CASCADE NOT VALID;
      ALTER TABLE mid RENAME CONSTRAINT rel TO mid_fk;
      ALTER TABLE c RENAME CONSTRAINT rel TO root_fk;
      ALTER TABLE c VALIDATE CONSTRAINT root_fk
    ",
    )
    .await?;
    let row = run(
      &mut s,
      "
      SELECT conname, oid, conparentid, conislocal, coninhcount, convalidated
      FROM pg_constraint WHERE contype = 'f' ORDER BY oid
    ",
    )
    .await?;
    assert_eq!(row.row_li.len(), 3);
    assert_eq!(cell(&row, 0, 0), "root_fk");
    assert_eq!(cell(&row, 1, 0), "mid_fk");
    for i in 1..3 {
      assert_eq!(cell(&row, i, 2), cell(&row, i - 1, 1));
      assert_eq!(cell(&row, i, 3), "f");
      assert_eq!(cell(&row, i, 4), "1");
      assert_eq!(cell(&row, i, 5), "t");
    }
    assert_eq!(
      run_err(&mut s, "ALTER TABLE mid DROP CONSTRAINT mid_fk")
        .await?
        .sqlstate,
      "42P16"
    );
    assert_eq!(
      run_err(&mut s, "ALTER TABLE leaf DROP COLUMN pid")
        .await?
        .sqlstate,
      "42P16"
    );
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c DROP CONSTRAINT root_fk, DROP CONSTRAINT missing"
      )
      .await?
      .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(&mut s, "INSERT INTO leaf VALUES(1,9)")
        .await?
        .sqlstate,
      "23503"
    );
    run(
      &mut s,
      "
      INSERT INTO p VALUES(1);
      INSERT INTO leaf VALUES(2,1);
      ALTER TABLE c DROP CONSTRAINT root_fk;
      INSERT INTO leaf VALUES(3,9);
      DELETE FROM p WHERE id=1
    ",
    )
    .await?;
    assert_eq!(
      cell(&run(&mut s, "SELECT count(*) FROM leaf").await?, 0, 0),
      "2"
    );
    assert_eq!(
      cell(
        &run(
          &mut s,
          "SELECT count(*) FROM pg_constraint WHERE contype='f'"
        )
        .await?,
        0,
        0
      ),
      "0"
    );
    let local = run(
      &mut s,
      "SELECT convalidated FROM pg_constraint WHERE conname='rel' AND conrelid='leaf'::regclass",
    )
    .await?;
    assert_eq!(cell(&local, 0, 0), "f");
    Ok(())
  })
}

#[test]
fn detached_fk_becomes_local_and_keeps_cascading() -> TestResult {
  run_block(async {
    let (parent_id, is_local, inh_count, insert_state, leaf_cnt) = run_detached_fk_case().await?;
    assert_eq!(parent_id, "0");
    assert_eq!(is_local, "t");
    assert_eq!(inh_count, "0");
    assert_eq!(insert_state, "23503");
    assert_eq!(leaf_cnt, "0");
    Ok(())
  })
}
