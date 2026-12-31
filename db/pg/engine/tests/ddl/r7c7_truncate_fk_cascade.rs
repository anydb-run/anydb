//! Regression coverage for card `r7c7`: `TRUNCATE` incoming foreign-key checks,
//! recursive `CASCADE`, explicit-target permissions, `RESTART IDENTITY`,
//! self-referential cycles and `ONLY` on partitioned tables.

use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_catalog::{Catalog, SchemaDiffKind};
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvErr;

use crate::{
  auth::login,
  probe_store::ProbeStore,
  statement::{cell_str, exec_all},
};

#[path = "r7c7_truncate_fk_cascade/helper.rs"]
mod helper;

use helper::*;

#[test]
fn truncate_checks_incoming_fks_and_cascades() -> TestResult {
  run_test(async {
    let (_e, _m, mut session) = setup("r7c7_fk_org", "r7c7_fk_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE fk_parent (id int PRIMARY KEY);
      CREATE TABLE fk_child (id int PRIMARY KEY, pid int REFERENCES fk_parent(id));
      CREATE TABLE fk_grand (id int PRIMARY KEY, cid int REFERENCES fk_child(id));
      INSERT INTO fk_parent VALUES (1);
      INSERT INTO fk_child VALUES (10, 1);
      INSERT INTO fk_grand VALUES (100, 10);
      CREATE VIEW fk_view AS SELECT id FROM fk_parent;
      "#,
    )
    .await?;

    for sql in ["TRUNCATE fk_parent", "TRUNCATE fk_parent RESTRICT"] {
      let diag = expect_diag(&mut session, sql).await?;
      assert_eq!(diag.sqlstate, "0A000", "{sql}");
      assert_eq!(
        diag.message.as_str(),
        "cannot truncate a table referenced in a foreign key constraint",
        "{sql}"
      );
      assert_eq!(
        diag.detail.as_deref(),
        Some("Table \"fk_child\" references \"fk_parent\"."),
        "{sql}"
      );
      assert_eq!(
        diag.hint.as_deref(),
        Some("Truncate table \"fk_child\" at the same time, or use TRUNCATE ... CASCADE."),
        "{sql}"
      );
      for tbl in ["fk_parent", "fk_child", "fk_grand"] {
        assert_eq!(count(&mut session, tbl).await?, "1", "{sql}");
      }
    }

    let diag = expect_diag(&mut session, "TRUNCATE fk_view").await?;
    assert_eq!(diag.sqlstate, "42809");
    assert_eq!(diag.message.as_str(), "\"fk_view\" is not a table");
    assert_eq!(count(&mut session, "fk_parent").await?, "1");

    exec_all(&mut session, "TRUNCATE fk_parent CASCADE").await?;
    for tbl in ["fk_parent", "fk_child", "fk_grand"] {
      assert_eq!(count(&mut session, tbl).await?, "0");
    }

    exec_all(
      &mut session,
      r#"
      INSERT INTO fk_parent VALUES (2);
      INSERT INTO fk_child VALUES (20, 2);
      INSERT INTO fk_grand VALUES (200, 20);
      CREATE TABLE pair_p (id int PRIMARY KEY);
      CREATE TABLE pair_c (pid int REFERENCES pair_p(id));
      INSERT INTO pair_p VALUES (1);
      INSERT INTO pair_c VALUES (1);
      TRUNCATE pair_p, pair_c;
      "#,
    )
    .await?;
    assert_eq!(count(&mut session, "pair_p").await?, "0");
    assert_eq!(count(&mut session, "pair_c").await?, "0");

    // Explicitly listing every referencing table also satisfies the check.
    exec_all(&mut session, "TRUNCATE fk_parent, fk_grand, fk_child;").await?;
    for tbl in ["fk_parent", "fk_child", "fk_grand"] {
      assert_eq!(count(&mut session, tbl).await?, "0");
    }

    // A self-referential foreign key stays inside the target set.
    exec_all(
      &mut session,
      r#"
      CREATE TABLE self_ref (id int PRIMARY KEY, parent_id int REFERENCES self_ref(id));
      INSERT INTO self_ref VALUES (1, NULL), (2, 1);
      TRUNCATE self_ref;
      "#,
    )
    .await?;
    assert_eq!(count(&mut session, "self_ref").await?, "0");
    Ok(())
  })
}

#[test]
fn truncate_cascade_permission_failure_rolls_back_all_targets() -> TestResult {
  run_test(async {
    let (engine, _m, mut admin) = setup("r7c7_perm_org", "r7c7_perm_db").await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("r7c7_perm_org"));
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE trunc_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE r7c7_perm_db TO trunc_u;
      GRANT USAGE ON SCHEMA public TO trunc_u;
      CREATE TABLE perm_p (id int PRIMARY KEY);
      CREATE TABLE perm_c (id int PRIMARY KEY, pid int REFERENCES perm_p(id));
      INSERT INTO perm_p VALUES (1);
      INSERT INTO perm_c VALUES (10, 1);
      CREATE TABLE perm_p2 (id int PRIMARY KEY);
      CREATE TABLE perm_c2 (id int PRIMARY KEY, pid int REFERENCES perm_p2(id));
      INSERT INTO perm_p2 VALUES (1);
      INSERT INTO perm_c2 VALUES (10, 1);
      GRANT TRUNCATE ON perm_p, perm_p2 TO trunc_u;
      "#,
    )
    .await?;

    let identity = login(&org_auth, "r7c7_perm_org", "trunc_u", "r7c7_perm_db").await?;
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);

    for (sql, missing, p_tbl, c_tbl) in [
      ("TRUNCATE perm_p CASCADE", "perm_c", "perm_p", "perm_c"),
      ("TRUNCATE perm_p2, perm_c2", "perm_c2", "perm_p2", "perm_c2"),
    ] {
      let diag = expect_diag(&mut user, sql).await?;
      assert_eq!(diag.sqlstate, "42501");
      assert!(diag.message.contains(missing), "{}", diag.message);
      assert_eq!(count(&mut admin, p_tbl).await?, "1");
      assert_eq!(count(&mut admin, c_tbl).await?, "1");
    }

    exec_all(&mut admin, "GRANT TRUNCATE ON perm_c TO trunc_u").await?;
    exec_all(&mut user, "TRUNCATE perm_p CASCADE").await?;
    assert_eq!(count(&mut admin, "perm_p").await?, "0");
    assert_eq!(count(&mut admin, "perm_c").await?, "0");
    Ok(())
  })
}

#[test]
fn truncate_only_partitioned_semantics() -> TestResult {
  run_test(async {
    let (_e, _m, mut session) = setup("r7c7_part_org", "r7c7_part_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE part_t (id int, k int) PARTITION BY LIST (k);
      CREATE TABLE part_t_a PARTITION OF part_t FOR VALUES IN (1);
      CREATE TABLE part_t_b PARTITION OF part_t FOR VALUES IN (2);
      INSERT INTO part_t VALUES (1, 1), (2, 2);
      CREATE TABLE plain_only (id int);
      INSERT INTO plain_only VALUES (1);
      "#,
    )
    .await?;

    let diag = expect_diag(&mut session, "TRUNCATE ONLY part_t").await?;
    assert_eq!(diag.sqlstate, "42809");
    assert_eq!(
      diag.message.as_str(),
      "cannot truncate only a partitioned table"
    );
    assert_eq!(
      diag.hint.as_deref(),
      Some("Do not specify the ONLY keyword, or use TRUNCATE ONLY on the partitions directly.")
    );
    assert_eq!(count(&mut session, "part_t_a").await?, "1");
    assert_eq!(count(&mut session, "part_t_b").await?, "1");

    exec_all(&mut session, "TRUNCATE ONLY part_t_a").await?;
    assert_eq!(count(&mut session, "part_t_a").await?, "0");
    assert_eq!(count(&mut session, "part_t_b").await?, "1");
    assert_eq!(count(&mut session, "part_t").await?, "1");

    exec_all(&mut session, "TRUNCATE ONLY plain_only").await?;
    assert_eq!(count(&mut session, "plain_only").await?, "0");

    exec_all(&mut session, "TRUNCATE part_t").await?;
    for tbl in ["part_t_a", "part_t_b", "part_t"] {
      assert_eq!(count(&mut session, tbl).await?, "0");
    }
    Ok(())
  })
}

#[test]
fn truncate_restart_identity_covers_cascaded_tables() -> TestResult {
  run_test(async {
    let (_e, _m, mut session) = setup("r7c7_seq_org", "r7c7_seq_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE seq_p (id serial PRIMARY KEY, v text);
      CREATE TABLE seq_c (id serial PRIMARY KEY, pid int REFERENCES seq_p(id), v text);
      INSERT INTO seq_p (v) VALUES ('a'), ('b');
      INSERT INTO seq_c (pid, v) VALUES (1, 'x'), (2, 'y');
      TRUNCATE seq_p RESTART IDENTITY CASCADE;
      INSERT INTO seq_p (v) VALUES ('c');
      INSERT INTO seq_c (pid, v) VALUES (1, 'z');
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT id FROM seq_p WHERE v = 'c'").await?,
      Some(String::from("1"))
    );
    assert_eq!(
      cell_str(&mut session, "SELECT id FROM seq_c WHERE v = 'z'").await?,
      Some(String::from("1"))
    );
    Ok(())
  })
}

#[test]
fn truncate_cascade_terminates_on_cycles_and_partitioned_children() -> TestResult {
  run_test(async {
    let (_e, _m, mut session) = setup("r7c7_cycle_org", "r7c7_cycle_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE cyc_a (id int PRIMARY KEY, b_id int);
      CREATE TABLE cyc_b (id int PRIMARY KEY, a_id int REFERENCES cyc_a(id));
      ALTER TABLE cyc_a ADD FOREIGN KEY (b_id) REFERENCES cyc_b(id);
      INSERT INTO cyc_a VALUES (1, NULL);
      INSERT INTO cyc_b VALUES (2, 1);
      UPDATE cyc_a SET b_id = 2 WHERE id = 1;
      CREATE TABLE part_p (id int PRIMARY KEY);
      CREATE TABLE part_c (id int PRIMARY KEY, pid int REFERENCES part_p(id)) PARTITION BY RANGE (id);
      CREATE TABLE part_c1 PARTITION OF part_c FOR VALUES FROM (0) TO (10);
      INSERT INTO part_p VALUES (1);
      INSERT INTO part_c VALUES (1, 1);
      "#,
    )
    .await?;

    exec_all(&mut session, "TRUNCATE cyc_a CASCADE").await?;
    assert_eq!(count(&mut session, "cyc_a").await?, "0");
    assert_eq!(count(&mut session, "cyc_b").await?, "0");

    exec_all(&mut session, "TRUNCATE part_p CASCADE").await?;
    assert_eq!(count(&mut session, "part_p").await?, "0");
    assert_eq!(count(&mut session, "part_c1").await?, "0");
    Ok(())
  })
}

#[test]
fn fd1_13_truncate_schema_diff_carries_atomic_swap_contract() -> TestResult {
  run_test(async {
    let (engine, _m, mut session) = setup("r7c7_diff_org", "r7c7_diff_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE ROLE diff_owner NOLOGIN;
      CREATE TABLE diff_t (id int PRIMARY KEY, k int);
      INSERT INTO diff_t VALUES (1, 10), (2, 20);
      "#,
    )
    .await?;
    let (org_id, db_id) = org_db_ids(&engine, "r7c7_diff_org", "r7c7_diff_db")?;
    let (old_phys, old_ver) = table_state(&engine, org_id, db_id, "diff_t")?;

    exec_all(&mut session, "TRUNCATE diff_t").await?;
    let (new_phys, new_ver) = table_state(&engine, org_id, db_id, "diff_t")?;
    assert_ne!(new_phys, old_phys, "truncate must swap phys id");
    assert_eq!(new_ver, old_ver + 1);
    assert_eq!(count(&mut session, "diff_t").await?, "0");

    let diff_li = table_diff_li(&engine, org_id, db_id).await?;
    let item_li = decode_truncate_diffs::<ProbeStore>(&diff_li)?;
    assert_eq!(item_li.len(), 1);
    let (_, version, (table_version, diff_old, diff_new, pg_oid, cascade, restart)) = item_li[0];
    let meta_oid = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "diff_t")
      .ok_or_else(|| String::from("diff_t disappeared"))?
      .meta
      .pg_oid;
    assert_eq!(
      (table_version, diff_old, diff_new, pg_oid),
      (new_ver, old_phys, new_phys, meta_oid)
    );
    assert!(!cascade && !restart);
    let schema_ver = engine
      .probe()
      .kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .map_or(0, |item| item.version);
    assert_eq!(schema_ver, version);

    // A later truncate records its own options in a newer diff.
    exec_all(&mut session, "TRUNCATE diff_t RESTART IDENTITY").await?;
    let (second_phys, second_ver) = table_state(&engine, org_id, db_id, "diff_t")?;
    let diff_li = table_diff_li(&engine, org_id, db_id).await?;
    let item_li = decode_truncate_diffs::<ProbeStore>(&diff_li)?;
    assert_eq!(item_li.len(), 2);
    let (_, second_version, (table_version, diff_old, diff_new, _, cascade, restart)) = item_li[1];
    assert!(second_version > version);
    assert_eq!(
      (table_version, diff_old, diff_new),
      (second_ver, new_phys, second_phys)
    );
    assert!(!cascade && restart);
    assert_eq!(item_li[0].2.1, old_phys);

    // Diffs outside the truncate path never decode as truncate payloads.
    for sql in [
      "ALTER TABLE diff_t ADD COLUMN v int",
      "ALTER TABLE diff_t OWNER TO diff_owner",
      "ALTER TABLE diff_t RENAME COLUMN k TO k2",
    ] {
      exec_all(&mut session, sql).await?;
      let next_li = table_diff_li(&engine, org_id, db_id).await?;
      assert_eq!(
        decode_truncate_diffs::<ProbeStore>(&next_li)?,
        item_li,
        "{sql}"
      );
    }

    // The decoder rejects a tampered truncate payload.
    let valid = diff_li
      .iter()
      .find(|d| {
        Catalog::<ProbeStore>::decode_truncate_diff(d)
          .ok()
          .flatten()
          .is_some()
      })
      .cloned()
      .ok_or_else(|| String::from("missing valid truncate diff"))?;
    assert!(valid.payload.starts_with(b"TRNC"));
    let mut bad = valid.clone();
    bad.payload[5] = 0x80;
    assert!(Catalog::<ProbeStore>::decode_truncate_diff(&bad).is_err());
    let mut ver = valid.clone();
    ver.payload[4] = 9;
    assert!(Catalog::<ProbeStore>::decode_truncate_diff(&ver).is_err());
    let mut short = valid.clone();
    short.payload.pop();
    assert!(Catalog::<ProbeStore>::decode_truncate_diff(&short).is_err());
    let mut wrong = valid;
    wrong.kind = SchemaDiffKind::Create;
    assert!(Catalog::<ProbeStore>::decode_truncate_diff(&wrong).is_err());
    Ok(())
  })
}

#[test]
fn fd1_16_multi_table_truncate_resets_owned_sequences_atomically() -> TestResult {
  run_test(async {
    let (engine, _metric, mut session) = setup("r7c7_multi_org", "r7c7_multi_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE SEQUENCE sa MINVALUE 1 START WITH 10;
      CREATE SEQUENCE sb MINVALUE 1 START WITH 20;
      CREATE SEQUENCE sp MINVALUE 1 START WITH 30;
      CREATE TABLE ta (id bigint, k int);
      CREATE TABLE tb (id bigint, k int);
      CREATE TABLE tp (id bigint, k int) PARTITION BY LIST (k);
      CREATE TABLE tp_1 PARTITION OF tp FOR VALUES IN (1);
      CREATE TABLE tp_2 PARTITION OF tp FOR VALUES IN (2);
      ALTER SEQUENCE sa OWNED BY ta.id;
      ALTER SEQUENCE sb OWNED BY tb.id;
      ALTER SEQUENCE sp OWNED BY tp_1.id;
      INSERT INTO ta VALUES (1, 1), (2, 2);
      INSERT INTO tb VALUES (3, 3);
      INSERT INTO tp VALUES (10, 1), (20, 2);
      "#,
    )
    .await?;
    for (seq, want) in [("sa", 10), ("sa", 11), ("sb", 20), ("sp", 30)] {
      assert_eq!(nextval_i64(&mut session, seq).await?, want);
    }
    let (org_id, db_id) = org_db_ids(&engine, "r7c7_multi_org", "r7c7_multi_db")?;
    let (a_phys, a_ver) = table_state(&engine, org_id, db_id, "ta")?;
    let (b_phys, b_ver) = table_state(&engine, org_id, db_id, "tb")?;
    let (p1_phys, _) = table_state(&engine, org_id, db_id, "tp_1")?;
    let (p2_phys, _) = table_state(&engine, org_id, db_id, "tp_2")?;

    exec_all(&mut session, "TRUNCATE ta, tb, tp RESTART IDENTITY").await?;
    for tbl in ["ta", "tb", "tp", "tp_1", "tp_2"] {
      assert_eq!(count(&mut session, tbl).await?, "0");
    }
    let (a_new_phys, a_new_ver) = table_state(&engine, org_id, db_id, "ta")?;
    let (b_new_phys, b_new_ver) = table_state(&engine, org_id, db_id, "tb")?;
    let (p1_new_phys, _) = table_state(&engine, org_id, db_id, "tp_1")?;
    let (p2_new_phys, _) = table_state(&engine, org_id, db_id, "tp_2")?;
    assert_ne!(a_new_phys, a_phys);
    assert_ne!(b_new_phys, b_phys);
    assert_eq!((a_new_ver, b_new_ver), (a_ver + 1, b_ver + 1));
    assert_eq!(sequence_state(&engine, org_id, db_id, "sa")?, (10, false));
    assert_eq!(sequence_state(&engine, org_id, db_id, "sb")?, (20, false));
    assert_eq!(sequence_state(&engine, org_id, db_id, "sp")?, (30, false));
    let tasks = gc_tasks(&engine).await?;
    for retired in [a_phys, b_phys, p1_phys, p2_phys] {
      assert!(gc_has_range(&tasks, retired));
    }

    // All four physical targets publish contiguous diffs inside one version run.
    let diff_li = table_diff_li(&engine, org_id, db_id).await?;
    let decoded = decode_truncate_diffs::<ProbeStore>(&diff_li)?;
    assert_eq!(decoded.len(), 4);
    for (idx, (_, version, item)) in decoded.iter().enumerate() {
      assert!(item.5, "RESTART IDENTITY must be recorded");
      if idx > 0 {
        assert_eq!(*version, decoded[idx - 1].1 + 1);
      }
      let expected = [
        (a_phys, a_new_phys),
        (b_phys, b_new_phys),
        (p1_phys, p1_new_phys),
        (p2_phys, p2_new_phys),
      ];
      assert!(expected.contains(&(item.1, item.2)));
    }

    // A cold reopen on a fresh EngineCtx preserves empty tables and reset cursors.
    let (_reopened, mut cold) = cold_session(&engine, "r7c7_multi_org", "r7c7_multi_db").await?;
    for tbl in ["ta", "tb", "tp"] {
      assert_eq!(count(&mut cold, tbl).await?, "0");
    }
    for (seq, want) in [("sa", 10), ("sb", 20), ("sp", 30)] {
      assert_eq!(nextval_i64(&mut cold, seq).await?, want);
    }
    Ok(())
  })
}

#[test]
fn fd1_16_failed_multi_table_truncate_keeps_rows_sequences_and_gc_tasks() -> TestResult {
  run_test(async {
    let (engine, metric, mut admin) = setup("r7c7_fail_org", "r7c7_fail_db").await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("r7c7_fail_org"));
    exec_all(
      &mut admin,
      r#"
      CREATE TABLE tmp_w (id int);
      DROP TABLE tmp_w;
      CREATE SEQUENCE fa MINVALUE 1 START WITH 100;
      CREATE TABLE fa_t (id bigint, k int);
      CREATE TABLE fb_t (id bigint, k int);
      ALTER SEQUENCE fa OWNED BY fa_t.id;
      INSERT INTO fa_t VALUES (1, 1), (2, 2);
      INSERT INTO fb_t VALUES (3, 3);
      CREATE FUNCTION fb_guard() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN RAISE EXCEPTION 'truncate blocked'; END $$;
      CREATE TRIGGER fb_guard_b BEFORE TRUNCATE ON fb_t
        FOR EACH STATEMENT EXECUTE FUNCTION fb_guard();
      "#,
    )
    .await?;
    assert_eq!(nextval_i64(&mut admin, "fa").await?, 100);
    let (org_id, db_id) = org_db_ids(&engine, "r7c7_fail_org", "r7c7_fail_db")?;
    let a_state = table_state(&engine, org_id, db_id, "fa_t")?;
    let b_state = table_state(&engine, org_id, db_id, "fb_t")?;
    let expected = [("fa_t", "2", a_state), ("fb_t", "1", b_state)];
    let seq_before = sequence_state(&engine, org_id, db_id, "fa")?;
    assert_eq!(seq_before, (100, true));
    // nextval advances the local cursor but persists only a reserved range.
    // Compare each reopened catalog with the pre-failure cold view.
    let (cold_seq_before, reserved_before) = {
      let (baseline, mut session) = cold_session(&engine, "r7c7_fail_org", "r7c7_fail_db").await?;
      assert_eq!(count(&mut session, "fa_t").await?, "2");
      (
        sequence_state(&baseline, org_id, db_id, "fa")?,
        independent_watermark(&baseline, org_id, db_id, "fa").await?,
      )
    };
    assert!(reserved_before >= seq_before.0);
    let gc_before = gc_ids(&gc_tasks(&engine).await?);

    // 1. Trigger abort on the second table keeps both tables, sequence, and GC clean.
    let diag = expect_diag(&mut admin, "TRUNCATE fa_t, fb_t RESTART IDENTITY").await?;
    assert_eq!(diag.sqlstate, "P0001", "{}", diag.message);
    assert_fail_unchanged(
      &engine,
      &mut admin,
      (org_id, db_id),
      seq_before,
      &gc_before,
      &expected,
    )
    .await?;

    // 2. Missing TRUNCATE privilege on the second table aborts identically.
    exec_all(
      &mut admin,
      r#"
      DROP TRIGGER fb_guard_b ON fb_t;
      CREATE ROLE fb_reader LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE r7c7_fail_db TO fb_reader;
      GRANT USAGE ON SCHEMA public TO fb_reader;
      GRANT SELECT, INSERT, UPDATE, DELETE ON fa_t, fb_t TO fb_reader;
      GRANT TRUNCATE ON fa_t TO fb_reader;
      "#,
    )
    .await?;
    let identity = login(&org_auth, "r7c7_fail_org", "fb_reader", "r7c7_fail_db").await?;
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let gc_before = gc_ids(&gc_tasks(&engine).await?);
    let diag = expect_diag(&mut user, "TRUNCATE fa_t, fb_t RESTART IDENTITY").await?;
    assert_eq!(diag.sqlstate, "42501", "{}", diag.message);
    assert!(diag.message.contains("fb_t"), "{}", diag.message);
    assert_fail_unchanged(
      &engine,
      &mut admin,
      (org_id, db_id),
      seq_before,
      &gc_before,
      &expected,
    )
    .await?;

    // 3. A KV failure at the single atomic commit barrier preserves both tables,
    //    sequence cursor, zero diffs, and zero orphaned GC tasks across cold reopen.
    metric.reset();
    metric
      .data_commit_fault_q
      .borrow_mut()
      .push_back(KvErr::Internal("injected commit barrier failure".into()));
    let diag = expect_diag(&mut admin, "TRUNCATE fa_t, fb_t RESTART IDENTITY").await?;
    assert!(
      diag.message.contains("injected commit barrier failure"),
      "{}",
      diag.message
    );
    assert!(metric.data_commit_fault_q.borrow().is_empty());
    assert!(metric.rollback_cnt.get() >= 1);
    assert_fail_unchanged(
      &engine,
      &mut admin,
      (org_id, db_id),
      seq_before,
      &gc_before,
      &expected,
    )
    .await?;
    assert!(
      decode_truncate_diffs::<ProbeStore>(&table_diff_li(&engine, org_id, db_id).await?)?
        .is_empty()
    );

    let (reopened, mut cold) = cold_session(&engine, "r7c7_fail_org", "r7c7_fail_db").await?;
    assert_fail_unchanged(
      &reopened,
      &mut cold,
      (org_id, db_id),
      cold_seq_before,
      &gc_before,
      &expected,
    )
    .await?;
    assert_eq!(
      independent_watermark(&reopened, org_id, db_id, "fa").await?,
      reserved_before
    );
    assert!(nextval_i64(&mut cold, "fa").await? > reserved_before);

    // Retrying cleanly commits both swaps, GC tasks, and sequence reset.
    exec_all(&mut admin, "TRUNCATE fa_t, fb_t RESTART IDENTITY").await?;
    assert_eq!(count(&mut admin, "fa_t").await?, "0");
    assert_eq!(count(&mut admin, "fb_t").await?, "0");
    let tasks = gc_tasks(&engine).await?;
    assert!(gc_has_range(&tasks, a_state.0) && gc_has_range(&tasks, b_state.0));
    assert_eq!(nextval_i64(&mut admin, "fa").await?, 100);
    Ok(())
  })
}

#[test]
fn foreign_key_binding_requires_references_even_with_checks_off() -> TestResult {
  run_test(async {
    let (engine, _m, mut admin) = setup("fk_org", "fk_db").await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("fk_org"));
    exec_all(
      &mut admin,
      "
      CREATE ROLE fk_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE fk_db TO fk_u;
      GRANT USAGE, CREATE ON SCHEMA public TO fk_u;
      CREATE TABLE parent (id int PRIMARY KEY, code int);
      GRANT SELECT ON parent TO fk_u;
    ",
    )
    .await?;
    let identity = login(&org_auth, "fk_org", "fk_u", "fk_db").await?;
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);
    user.set_foreign_key_checks(false);
    exec_all(&mut user, "CREATE TABLE child (p int)").await?;
    let declarations = [
      "CREATE TABLE new_child (p int REFERENCES parent)",
      "ALTER TABLE child ADD FOREIGN KEY (p) REFERENCES parent NOT VALID",
      "ALTER TABLE child ADD COLUMN q int REFERENCES parent",
    ];
    for sql in declarations {
      let diag = expect_diag(&mut user, sql).await?;
      assert_eq!(diag.sqlstate, "42501", "{sql}: {}", diag.message);
      assert!(diag.message.contains("parent"), "{}", diag.message);
    }
    exec_all(&mut admin, "GRANT REFERENCES ON parent TO fk_u").await?;
    for sql in declarations {
      exec_all(&mut user, sql).await?;
    }
    for (target, state) in [("code", "42830"), ("absent", "42703")] {
      let sql = format!("CREATE TABLE invalid (p int REFERENCES parent({target}))");
      assert_eq!(expect_diag(&mut user, &sql).await?.sqlstate, state);
    }
    assert_eq!(
      expect_diag(&mut user, "CREATE TABLE invalid (p text REFERENCES parent)")
        .await?
        .sqlstate,
      "42804"
    );
    exec_all(
      &mut admin,
      "CREATE TYPE shade AS ENUM ('blue');
       CREATE TYPE hue AS ENUM ('blue');
       CREATE TABLE palette (id shade PRIMARY KEY);
       CREATE TABLE paint (id shade REFERENCES palette)",
    )
    .await?;
    for sql in [
      "CREATE TABLE wrong_shade (id hue REFERENCES palette)",
      "ALTER TABLE paint ADD COLUMN other text REFERENCES palette",
    ] {
      assert_eq!(expect_diag(&mut admin, sql).await?.sqlstate, "42804");
    }
    exec_all(&mut user, "INSERT INTO child VALUES (1, 2)").await?;
    Ok(())
  })
}

#[test]
fn truncate_leaf_follows_root_foreign_keys_without_truncating_siblings() -> TestResult {
  run_test(async {
    let (_e, _m, mut session) = setup("leaf_org", "leaf_db").await?;
    exec_all(
      &mut session,
      "
      CREATE TABLE p (id int PRIMARY KEY) PARTITION BY RANGE (id);
      CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10);
      CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20);
      CREATE TABLE c (pid int REFERENCES p(id));
      INSERT INTO p VALUES (1), (11);
      INSERT INTO c VALUES (1), (11);
    ",
    )
    .await?;
    assert_eq!(
      expect_diag(&mut session, "TRUNCATE p1").await?.sqlstate,
      "0A000"
    );
    exec_all(&mut session, "TRUNCATE p1 CASCADE").await?;
    assert_eq!(count(&mut session, "p1").await?, "0");
    assert_eq!(count(&mut session, "p2").await?, "1");
    assert_eq!(count(&mut session, "c").await?, "0");
    Ok(())
  })
}
