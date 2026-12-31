//! Regression coverage for `r10p11`: dropping a constraint, column, or NOT NULL
//! must clean up backing indexes, foreign keys, and primary-key handles.

use std::error;

use anydb_base::TimeoutBudget;
use anydb_pg_engine::QueryOutcome;
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query, support::MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Returns the first column of every row as text.
fn first_column_li(out: &QueryOutcome) -> Vec<String> {
  out
    .row_li
    .iter()
    .map(|row| {
      row.first().and_then(|value| value.as_ref()).map_or_else(
        || String::from("NULL"),
        |raw| String::from_utf8_lossy(raw).into_owned(),
      )
    })
    .collect()
}

/// Runs one single-column query and returns its values in row order.
async fn scalar_li(
  session: &mut MockSession,
  sql_text: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = run(session, sql_text).await?;
  Ok(first_column_li(&out))
}

/// Whether one catalog query returns a single scalar value.
async fn scalar(
  session: &mut MockSession,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let mut value_li = scalar_li(session, sql_text).await?;
  assert_eq!(value_li.len(), 1, "{sql_text} must return one row");
  Ok(
    value_li
      .pop()
      .ok_or_else(|| format!("{sql_text} returned no value"))?,
  )
}

/// Asserts that a failed `CREATE TABLE` left no relation, index or constraint.
async fn assert_relation_absent(session: &mut MockSession, name: &str) -> TestResult {
  assert_eq!(
    scalar(
      session,
      &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'"),
    )
    .await?,
    "0",
    "{name} must leave no relation behind"
  );
  assert_eq!(
    scalar(
      session,
      &format!(
        "SELECT count(*) FROM pg_index \
         WHERE indrelid IN (SELECT oid FROM pg_class WHERE relname = '{name}')"
      ),
    )
    .await?,
    "0",
    "{name} must leave no index behind"
  );
  assert_eq!(
    scalar(
      session,
      &format!(
        "SELECT count(*) FROM pg_constraint \
         WHERE conrelid IN (SELECT oid FROM pg_class WHERE relname = '{name}')"
      ),
    )
    .await?,
    "0",
    "{name} must leave no constraint behind"
  );
  Ok(())
}

#[test]
fn r10p11_drop_unique_constraint_removes_backing_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE t (id int PRIMARY KEY, a int, CONSTRAINT uq_a UNIQUE(a))",
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1, 10)").await?;
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT uq_a").await?;
    // The unique index backing `uq_a` must be gone, so duplicates are accepted.
    run(&mut session, "INSERT INTO t VALUES (2, 10)").await?;
    let out = run(&mut session, "SELECT count(*) FROM t").await?;
    assert_eq!(cell(&out, 0, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_drop_foreign_key_constraint_and_column_clear_fk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE p (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE c (id int PRIMARY KEY, pid int, CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p(id))",
    )
    .await?;
    run(&mut session, "INSERT INTO p VALUES (1)").await?;
    run(&mut session, "INSERT INTO c VALUES (10, 1)").await?;
    run(&mut session, "ALTER TABLE c DROP CONSTRAINT fk_p").await?;
    run(&mut session, "INSERT INTO c VALUES (11, 999)").await?;
    run(&mut session, "TRUNCATE p").await?;
    let out = run(&mut session, "SELECT count(*) FROM p").await?;
    assert_eq!(cell(&out, 0, 0), "0");

    run(&mut session, "CREATE TABLE pd (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE cd (id int PRIMARY KEY, pid int, CONSTRAINT fk_cd FOREIGN KEY (pid) REFERENCES pd(id))",
    )
    .await?;
    run(&mut session, "INSERT INTO pd VALUES (1)").await?;
    run(&mut session, "INSERT INTO cd VALUES (1, 1)").await?;
    run(&mut session, "ALTER TABLE cd DROP COLUMN pid").await?;
    run(&mut session, "INSERT INTO cd (id) VALUES (2)").await?;
    run(&mut session, "TRUNCATE pd").await?;
    let out = run(&mut session, "SELECT count(*) FROM pd").await?;
    assert_eq!(cell(&out, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_drop_primary_key_rekeys_rows_and_all_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int PRIMARY KEY, v int)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 10)").await?;
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT t_pkey").await?;
    // Old row must move off Handle::Int(1) so a new id=1 row does not collide.
    run(&mut session, "INSERT INTO t VALUES (1, 20)").await?;
    let out = run(
      &mut session,
      "SELECT string_agg(id::text || ':' || v, ',' ORDER BY v) FROM t",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "1:10,1:20");

    run(
      &mut session,
      "CREATE TABLE ti (id int PRIMARY KEY, tag text, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO ti VALUES (10, 'same', 'alpha beta'), (20, 'same', 'gamma delta')",
    )
    .await?;
    run(&mut session, "CREATE INDEX ti_tag_idx ON ti (tag)").await?;
    run(
      &mut session,
      "CREATE INDEX ti_body_gin ON ti USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(&mut session, "ALTER TABLE ti DROP CONSTRAINT ti_pkey").await?;
    run(
      &mut session,
      "INSERT INTO ti VALUES (10, 'new', 'delta epsilon')",
    )
    .await?;
    let total = run(&mut session, "SELECT count(*) FROM ti").await?;
    assert_eq!(cell(&total, 0, 0), "3");
    let tag = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE tag = 'same'",
    )
    .await?;
    assert_eq!(cell(&tag, 0, 0), "10,20");
    let alpha = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&alpha, 0, 0), "10");
    let gamma = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'gamma')",
    )
    .await?;
    assert_eq!(cell(&gamma, 0, 0), "20");
    run(&mut session, "DELETE FROM ti WHERE tag = 'new'").await?;
    let alpha = run(
      &mut session,
      "SELECT id::text FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&alpha, 0, 0), "10");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_drop_primary_key_rejects_incoming_fk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE fp (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE fc (id int PRIMARY KEY, pid int REFERENCES fp(id))",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE fp DROP CONSTRAINT fp_pkey")
        .await?
        .sqlstate,
      "2BP01"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv4_36_drop_index_rejects_incoming_fk_reference() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE fp (id int NOT NULL)").await?;
    run(&mut session, "CREATE UNIQUE INDEX fp_id_uq ON fp (id)").await?;
    run(
      &mut session,
      "CREATE TABLE fc (id int PRIMARY KEY, pid int REFERENCES fp(id))",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "DROP INDEX fp_id_uq").await?.sqlstate,
      "2BP01"
    );
    run(&mut session, "DROP TABLE fc").await?;
    run(&mut session, "DROP INDEX fp_id_uq").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv4_36_add_column_default_fk_drop_index_and_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE fp (id int NOT NULL)").await?;
    run(&mut session, "CREATE UNIQUE INDEX fp_id_uq ON fp (id)").await?;
    run(&mut session, "INSERT INTO fp VALUES (7)").await?;
    run(&mut session, "CREATE TABLE fc (id int PRIMARY KEY)").await?;
    run(&mut session, "CREATE TABLE fc2 (id int PRIMARY KEY)").await?;
    run(&mut session, "CREATE TABLE fc3 (id int PRIMARY KEY)").await?;
    // A single-action NOT NULL FK add takes the barrier rewrite path.
    run(
      &mut session,
      "ALTER TABLE fc ADD COLUMN pid int NOT NULL REFERENCES fp (id)",
    )
    .await?;
    // A multi-action NOT NULL FK add stages the column behind the barrier.
    run(
      &mut session,
      "ALTER TABLE fc2 ADD COLUMN pid int NOT NULL REFERENCES fp (id), \
       ADD COLUMN note text",
    )
    .await?;
    // The reverse column order stages the nullable column before the barrier one.
    run(
      &mut session,
      "ALTER TABLE fc3 ADD COLUMN note text, \
       ADD COLUMN pid int NOT NULL REFERENCES fp (id)",
    )
    .await?;
    run(&mut session, "INSERT INTO fc VALUES (1, 7)").await?;
    run(&mut session, "INSERT INTO fc2 VALUES (1, 7, 'ok')").await?;
    run(&mut session, "INSERT INTO fc3 VALUES (1, 'ok', 7)").await?;
    assert_eq!(
      run_err(&mut session, "DROP INDEX fp_id_uq").await?.sqlstate,
      "2BP01"
    );
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let out = run(&mut session, "SELECT pid FROM fc").await?;
    assert_eq!(cell(&out, 0, 0), "7");
    let out = run(&mut session, "SELECT pid FROM fc2").await?;
    assert_eq!(cell(&out, 0, 0), "7");
    let out = run(&mut session, "SELECT pid FROM fc3").await?;
    assert_eq!(cell(&out, 0, 0), "7");
    assert_eq!(
      run_err(&mut session, "DROP INDEX fp_id_uq").await?.sqlstate,
      "2BP01"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_drop_column_drops_expr_and_partial_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE tp (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX tp_part ON tp (a) WHERE b > 0").await?;
    run(&mut session, "INSERT INTO tp VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE tp DROP COLUMN b").await?;
    run(&mut session, "INSERT INTO tp VALUES (2, 7)").await?;
    let out = run(&mut session, "SELECT count(*) FROM tp").await?;
    assert_eq!(cell(&out, 0, 0), "2");

    run(
      &mut session,
      "CREATE TABLE te (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX te_expr ON te ((b + 1))").await?;
    run(&mut session, "INSERT INTO te VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE te DROP COLUMN b").await?;
    run(&mut session, "INSERT INTO te VALUES (2, 7)").await?;
    let out = run(&mut session, "SELECT count(*) FROM te").await?;
    assert_eq!(cell(&out, 0, 0), "2");

    // Dropping a column unrelated to the expression must keep the index.
    run(
      &mut session,
      "CREATE TABLE tk (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE UNIQUE INDEX tk_expr ON tk ((a + 1))").await?;
    run(&mut session, "INSERT INTO tk VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE tk DROP COLUMN b").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO tk VALUES (2, 5)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_drop_not_null_rejects_primary_key_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE tn (id int PRIMARY KEY, v int NOT NULL)",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE tn ALTER COLUMN id DROP NOT NULL")
        .await?
        .sqlstate,
      "42P16"
    );
    run(&mut session, "ALTER TABLE tn ALTER COLUMN v DROP NOT NULL").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p11_failing_multi_action_keeps_dir_and_kv_synced() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE parted_conflict_test (a int unique, b char) PARTITION BY LIST (a)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE parted_conflict_test_1 PARTITION OF parted_conflict_test (b unique) FOR VALUES IN (1, 2)",
    )
    .await?;
    let err = run_err(
      &mut session,
      "ALTER TABLE parted_conflict_test DROP b, ADD b char",
    )
    .await?;
    assert_eq!(err.sqlstate, "0A000");
    run(
      &mut session,
      "INSERT INTO parted_conflict_test (a, b) VALUES (1, 'a')",
    )
    .await?;
    run(&mut session, "DROP TABLE parted_conflict_test").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_05_key_constraints_keep_declared_positions_and_column_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE SCHEMA sd").await?;
    for sql in [
      "CREATE TABLE sd.u_pre (UNIQUE (k), id int, k int)",
      "CREATE TABLE sd.u_mid (id int, UNIQUE (k), k int)",
      "CREATE TABLE sd.u_post (id int, k int, UNIQUE (k))",
    ] {
      run(&mut session, sql).await?;
    }
    for table in ["sd.u_pre", "sd.u_mid", "sd.u_post"] {
      assert_eq!(
        scalar_li(
          &mut session,
          &format!(
            "SELECT unnest(conkey) FROM pg_constraint \
             WHERE conrelid = '{table}'::regclass AND contype = 'u'"
          ),
        )
        .await?,
        vec![String::from("2")],
        "{table} unique key column order"
      );
      assert_eq!(
        scalar_li(
          &mut session,
          &format!("SELECT unnest(indkey) FROM pg_index WHERE indrelid = '{table}'::regclass"),
        )
        .await?,
        vec![String::from("2")],
        "{table} unique index key order"
      );
      assert_eq!(
        scalar(
          &mut session,
          &format!(
            "SELECT indnatts FROM pg_index WHERE indrelid = '{table}'::regclass"
          ),
        )
        .await?,
        "1",
        "{table} unique index key count"
      );
    }

    for sql in [
      "CREATE TABLE sd.p_pre (PRIMARY KEY (id), id int, k int)",
      "CREATE TABLE sd.p_mid (id int, PRIMARY KEY (k), k int)",
      "CREATE TABLE sd.p_post (id int, k int, PRIMARY KEY (id))",
    ] {
      run(&mut session, sql).await?;
    }
    for (table, want) in [("sd.p_pre", "1"), ("sd.p_mid", "2"), ("sd.p_post", "1")] {
      assert_eq!(
        scalar_li(
          &mut session,
          &format!(
            "SELECT unnest(conkey) FROM pg_constraint \
             WHERE conrelid = '{table}'::regclass AND contype = 'p'"
          ),
        )
        .await?,
        vec![String::from(want)],
        "{table} primary key column order"
      );
      assert_eq!(
        scalar_li(
          &mut session,
          &format!("SELECT unnest(indkey) FROM pg_index WHERE indrelid = '{table}'::regclass"),
        )
        .await?,
        vec![String::from(want)],
        "{table} primary key index order"
      );
      assert_eq!(
        scalar(
          &mut session,
          &format!(
            "SELECT count(*) FROM pg_index WHERE indrelid = '{table}'::regclass"
          ),
        )
        .await?,
        "1",
        "{table} primary key index count"
      );
    }

    // A composite key keeps the exact declared column order in both catalogs.
    run(
      &mut session,
      "CREATE TABLE sd.ord_t (a int, b int, UNIQUE (b, a))",
    )
    .await?;
    for sql in [
      "SELECT unnest(conkey) FROM pg_constraint WHERE conrelid = 'sd.ord_t'::regclass AND contype = 'u'",
      "SELECT unnest(indkey) FROM pg_index WHERE indrelid = 'sd.ord_t'::regclass",
    ] {
      assert_eq!(
        scalar_li(&mut session, sql).await?,
        vec![String::from("2"), String::from("1")],
        "{sql}"
      );
    }
    assert_eq!(
      scalar(
        &mut session,
        "SELECT indnatts FROM pg_index WHERE indrelid = 'sd.ord_t'::regclass",
      )
      .await?,
      "2"
    );

    // Single and composite duplicates are rejected by the declared keys.
    run(
      &mut session,
      "CREATE TABLE sd.uq_b (a int, b int, UNIQUE (b))",
    )
    .await?;
    run(&mut session, "INSERT INTO sd.uq_b VALUES (1, 7)").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.uq_b VALUES (2, 7)")
        .await?
        .sqlstate,
      "23505"
    );
    run(
      &mut session,
      "CREATE TABLE sd.uq_comp (a int, b int, c int, UNIQUE (b, c))",
    )
    .await?;
    run(&mut session, "INSERT INTO sd.uq_comp VALUES (1, 1, 1)")
      .await?;
    run(&mut session, "INSERT INTO sd.uq_comp VALUES (2, 1, 2)")
      .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.uq_comp VALUES (3, 1, 1)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_05_key_resolution_errors_and_failed_create_residue_free() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE SCHEMA sd").await?;

    for (sql, want, label) in [
      (
        "CREATE TABLE sd.miss_u (a int, UNIQUE (nope))",
        "42703",
        "unique key with a missing column",
      ),
      (
        "CREATE TABLE sd.miss_p (a int, PRIMARY KEY (nope))",
        "42703",
        "primary key with a missing column",
      ),
      (
        "CREATE TABLE sd.dup_key (a int, UNIQUE (a, a))",
        "42701",
        "duplicate column inside a unique key",
      ),
      (
        "CREATE TABLE sd.dup_key_p (a int, PRIMARY KEY (a, a))",
        "42701",
        "duplicate column inside a primary key",
      ),
      (
        "CREATE TABLE sd.dup_col (a int, a int)",
        "42701",
        "duplicate table column",
      ),
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, want, "{label}");
    }
    for name in ["miss_u", "miss_p", "dup_key", "dup_key_p", "dup_col"] {
      assert_relation_absent(&mut session, name).await?;
    }

    // Quoted mixed-case columns match exactly and reject a folded spelling.
    run(
      &mut session,
      r#"CREATE TABLE sd.mix_t (a int, "MixCol" int, UNIQUE ("MixCol"))"#,
    )
    .await?;
    assert_eq!(
      scalar_li(
        &mut session,
        "SELECT unnest(conkey) FROM pg_constraint \
         WHERE conrelid = 'sd.mix_t'::regclass AND contype = 'u'"
      )
      .await?,
      vec![String::from("2")]
    );
    run(&mut session, "INSERT INTO sd.mix_t VALUES (1, 5)").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.mix_t VALUES (2, 5)")
        .await?
        .sqlstate,
      "23505"
    );
    for sql in [
      r#"CREATE TABLE sd.mix_fold (a int, "MixCol" int, UNIQUE (MixCol))"#,
      r#"CREATE TABLE sd.mix_lower (a int, "MixCol" int, UNIQUE ("mixcol"))"#,
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "42703", "{sql}");
    }
    for name in ["mix_fold", "mix_lower"] {
      assert_relation_absent(&mut session, name).await?;
    }

    // A failed statement inside an explicit transaction leaves nothing behind
    // either, so the same name can be rebuilt after `ROLLBACK`.
    run(&mut session, "BEGIN").await?;
    assert_eq!(
      run_err(&mut session, "CREATE TABLE sd.rb_t (a int, UNIQUE (nope))")
        .await?
        .sqlstate,
      "42703"
    );
    run(&mut session, "ROLLBACK").await?;
    assert_relation_absent(&mut session, "rb_t").await?;
    run(
      &mut session,
      "CREATE TABLE sd.rb_t (a int, b int, UNIQUE (b))",
    )
    .await?;
    run(&mut session, "INSERT INTO sd.rb_t VALUES (1, 5)").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.rb_t VALUES (2, 5)")
        .await?
        .sqlstate,
      "23505"
    );

    // The rebuilt names and their duplicate checks survive a catalog reload.
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.mix_t VALUES (3, 5)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO sd.rb_t VALUES (3, 5)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
