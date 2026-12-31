//! ST1_29: exact normalized identifier matching for ALTER COLUMN, RENAME and
//! self-referencing foreign-key table names.

use std::error;

use anydb_pg_engine::engine::DEFAULT_SCHEMA_ID;
use anydb_spi_type::SqlType;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn live_col<'a>(
  meta: &'a anydb_catalog::TableMeta,
  name: &str,
) -> Option<&'a anydb_catalog::ColumnMeta> {
  meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str() == name)
}

fn fk_ref_id(meta: &anydb_catalog::TableMeta, name: &str) -> Option<anydb_base::TableId> {
  meta
    .foreign_key_li
    .iter()
    .find(|fk| fk.name.as_str() == name)
    .map(|fk| fk.ref_table_id)
}

fn has_constraint(meta: &anydb_catalog::TableMeta, name: &str) -> bool {
  meta
    .constraint_li
    .iter()
    .any(|con| con.name.as_str() == name)
}

fn has_index(meta: &anydb_catalog::TableMeta, name: &str) -> bool {
  meta.index_li.iter().any(|idx| idx.name.as_str() == name)
}

#[test]
fn st1_29_alter_column_matches_exact_normalized_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int NOT NULL DEFAULT 7, b text)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t(id, b) VALUES (1, 'row')").await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let upper = live_col(&base, "B").cloned().ok_or("missing B")?;
    assert_eq!(upper.pg_type, SqlType::Int4);
    for sql in [
      "ALTER TABLE t ALTER COLUMN b SET DEFAULT 'hi'",
      "ALTER TABLE t ALTER COLUMN b SET NOT NULL",
      "ALTER TABLE t ALTER COLUMN b TYPE varchar(16)",
      "ALTER TABLE t ALTER COLUMN b DROP NOT NULL",
      "ALTER TABLE t ALTER COLUMN b DROP DEFAULT",
    ] {
      run(&mut session, sql).await?;
      let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
      assert_eq!(live_col(&meta, "B"), Some(&upper), "{sql}");
    }
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let lower = live_col(&meta, "b").ok_or("missing b")?;
    assert_eq!(lower.pg_type, SqlType::Varchar);
    assert!(!lower.not_null);
    assert!(lower.default_val.is_none());
    let out = run(&mut session, r#"SELECT "B", b FROM t"#).await?;
    assert_eq!(cell(&out, 0, 0), "7");
    assert_eq!(cell(&out, 0, 1), "row");

    // Unquoted uppercase B folds to lowercase b and leaves quoted "B" alone.
    run(
      &mut session,
      r#"CREATE TABLE u(id int PRIMARY KEY, "B" int, b text)"#,
    )
    .await?;
    run(
      &mut session,
      r#"INSERT INTO u(id, "B", b) VALUES (1, 42, 'x')"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "u").ok_or("missing u")?;
    let upper = live_col(&base, "B").cloned().ok_or("missing B")?;
    run(&mut session, "ALTER TABLE u ALTER COLUMN B SET NOT NULL").await?;
    run(
      &mut session,
      "ALTER TABLE u ALTER COLUMN B SET DEFAULT 'folded'",
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "u").ok_or("missing u")?;
    assert_eq!(live_col(&meta, "B"), Some(&upper));
    let lower = live_col(&meta, "b").ok_or("missing b")?;
    assert!(lower.not_null);
    assert!(lower.default_val.is_some());

    // Missing unquoted target when only quoted "B" exists.
    run(
      &mut session,
      r#"CREATE TABLE m(id int PRIMARY KEY, "B" int)"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "m").ok_or("missing m")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, "ALTER TABLE m ALTER COLUMN b SET DEFAULT 1")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "m").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_29_rename_column_matches_exact_normalized_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int NOT NULL DEFAULT 7, b text)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t(id, b) VALUES (1, 'keep')").await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let upper = live_col(&base, "B").cloned().ok_or("missing B")?;
    run(&mut session, "ALTER TABLE t RENAME COLUMN b TO c").await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(live_col(&meta, "b").is_none());
    assert!(live_col(&meta, "c").is_some());
    assert_eq!(live_col(&meta, "B"), Some(&upper));
    let out = run(&mut session, r#"SELECT "B", c FROM t"#).await?;
    assert_eq!(cell(&out, 0, 0), "7");
    assert_eq!(cell(&out, 0, 1), "keep");

    // Unquoted uppercase B folds to lowercase b when naming the old column.
    run(
      &mut session,
      r#"CREATE TABLE u(id int PRIMARY KEY, "B" int NOT NULL DEFAULT 7, b text)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO u(id, b) VALUES (1, 'row')").await?;
    let base = dir_meta(&engine, org, db, "u").ok_or("missing u")?;
    let upper = live_col(&base, "B").cloned().ok_or("missing B")?;
    run(&mut session, "ALTER TABLE u RENAME COLUMN B TO c2").await?;
    let meta = dir_meta(&engine, org, db, "u").ok_or("missing u")?;
    assert!(live_col(&meta, "b").is_none());
    assert!(live_col(&meta, "c2").is_some());
    assert_eq!(live_col(&meta, "B"), Some(&upper));

    // Missing unquoted column must not touch the catalog epoch.
    run(
      &mut session,
      r#"CREATE TABLE m(id int PRIMARY KEY, "B" int)"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "m").ok_or("missing m")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, "ALTER TABLE m RENAME COLUMN b TO c")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "m").as_ref(), Some(&base));

    // Duplicate destination column name is rejected before mutating anything.
    run(
      &mut session,
      r#"CREATE TABLE d(id int PRIMARY KEY, "B" int, b text)"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "d").ok_or("missing d")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE d RENAME COLUMN b TO "B""#)
        .await?
        .sqlstate,
      "42701"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "d").as_ref(), Some(&base));

    // Renaming a quoted column to itself is a catalog no-op.
    run(
      &mut session,
      r#"CREATE TABLE n(id int PRIMARY KEY, "B" int)"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "n").ok_or("missing n")?;
    let epoch = engine.db_epoch(org, db);
    run(&mut session, r#"ALTER TABLE n RENAME COLUMN "B" TO "B""#).await?;
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "n").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_29_rename_constraint_matches_exact_normalized_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int, b text,
         CONSTRAINT "C" CHECK ("B" > 0), CONSTRAINT c UNIQUE (b))"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1, 42, 'x')").await?;
    run(&mut session, "ALTER TABLE t RENAME CONSTRAINT c TO c2").await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(has_constraint(&meta, "C"));
    assert!(has_constraint(&meta, "c2"));
    assert!(!has_constraint(&meta, "c"));
    assert!(has_index(&meta, "c2"));
    assert!(!has_index(&meta, "c"));
    run(&mut session, "ALTER TABLE t RENAME CONSTRAINT C2 TO c3").await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(has_constraint(&meta, "C"));
    assert!(has_constraint(&meta, "c3"));
    assert!(!has_constraint(&meta, "c2"));
    assert!(has_index(&meta, "c3"));
    assert!(!has_index(&meta, "c2"));
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (2, 43, 'x')")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, -1, 'y')")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT c3").await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(has_constraint(&meta, "C"));
    assert!(!has_constraint(&meta, "c3"));
    assert!(!has_index(&meta, "c3"));
    run(&mut session, "INSERT INTO t VALUES (4, 44, 'x')").await?;
    let count = run(&mut session, "SELECT count(*) FROM t WHERE b = 'x'").await?;
    assert_eq!(cell(&count, 0, 0), "2");
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (5, -1, 'z')")
        .await?
        .sqlstate,
      "23514"
    );

    // Missing unquoted constraint must not touch the catalog epoch.
    run(
      &mut session,
      r#"CREATE TABLE mc(id int PRIMARY KEY, CONSTRAINT "C" CHECK (id > 0))"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "mc").ok_or("missing mc")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, "ALTER TABLE mc RENAME CONSTRAINT c TO c2")
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "mc").as_ref(), Some(&base));

    // Duplicate constraint name is rejected without changing the epoch.
    run(
      &mut session,
      r#"CREATE TABLE d(id int PRIMARY KEY, b text,
         CONSTRAINT "C" CHECK (id > 0), CONSTRAINT c UNIQUE (b))"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "d").ok_or("missing d")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE d RENAME CONSTRAINT c TO "C""#)
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "d").as_ref(), Some(&base));

    // Renaming a unique constraint also claims the relation namespace.
    run(
      &mut session,
      "CREATE TABLE rn(id int PRIMARY KEY, b text, CONSTRAINT c UNIQUE (b))",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE taken(id int PRIMARY KEY, x int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX taken_idx ON taken(x)").await?;
    let base = dir_meta(&engine, org, db, "rn").ok_or("missing rn")?;
    let epoch = engine.db_epoch(org, db);
    for sql in [
      "ALTER TABLE rn RENAME CONSTRAINT c TO taken",
      "ALTER TABLE rn RENAME CONSTRAINT c TO taken_idx",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "42P07", "{sql}");
    }
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "rn").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_29_rename_table_case_folding_is_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t(id int PRIMARY KEY)").await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let epoch = engine.db_epoch(org, db);
    // Unquoted T folds to t, so this rename is a no-op.
    run(&mut session, "ALTER TABLE t RENAME TO T").await?;
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&base));
    assert!(dir_meta(&engine, org, db, "T").is_none());
    run(&mut session, r#"ALTER TABLE t RENAME TO "T""#).await?;
    assert!(engine.db_epoch(org, db) > epoch);
    assert!(dir_meta(&engine, org, db, "t").is_none());
    assert!(dir_meta(&engine, org, db, "T").is_some());
    run(&mut session, "CREATE TABLE t(id int PRIMARY KEY)").await?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE "T" RENAME TO t"#)
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    run(&mut session, "DROP TABLE t").await?;
    run(&mut session, r#"ALTER TABLE "T" RENAME TO t"#).await?;
    assert!(dir_meta(&engine, org, db, "T").is_none());
    assert!(dir_meta(&engine, org, db, "t").is_some());
    Ok(())
  }))
}

#[test]
fn st1_29_fk_self_reference_binds_exact_case() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t(id int PRIMARY KEY)").await?;
    run(
      &mut session,
      r#"CREATE TABLE "T"(id int PRIMARY KEY,
         p int REFERENCES "T"(id), q int REFERENCES t(id), r int REFERENCES T(id))"#,
    )
    .await?;
    let fk_li = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org, db, "T")
        .map(|embed| embed.fk_li.clone())
    }
    .ok_or("missing T")?;
    let ref_of = |name: &str| {
      fk_li
        .iter()
        .find(|fk| fk.name.as_str() == name)
        .map(|fk| {
          (
            fk.ref_table.to_string(),
            fk.ref_schema.as_ref().map(|schema| schema.to_string()),
          )
        })
    };
    assert_eq!(
      ref_of("p_fkey"),
      Some((String::from("T"), Some(String::from("public"))))
    );
    assert_eq!(
      ref_of("q_fkey"),
      Some((String::from("t"), Some(String::from("public"))))
    );
    assert_eq!(
      ref_of("r_fkey"),
      Some((String::from("t"), Some(String::from("public"))))
    );

    let lower = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let upper = dir_meta(&engine, org, db, "T").ok_or("missing T")?;
    for sql in [
      r#"ALTER TABLE "T" ADD CONSTRAINT fk_self FOREIGN KEY (id) REFERENCES public."T"(id)"#,
      r#"ALTER TABLE "T" ADD CONSTRAINT fk_self_unqualified FOREIGN KEY (p) REFERENCES "T"(id)"#,
      r#"ALTER TABLE "T" ADD CONSTRAINT fk_lower FOREIGN KEY (p) REFERENCES t(id)"#,
      r#"ALTER TABLE "T" ADD CONSTRAINT fk_qualified_lower FOREIGN KEY (p) REFERENCES public.t(id)"#,
      r#"ALTER TABLE "T" ADD COLUMN c_self int REFERENCES "T"(id)"#,
      r#"ALTER TABLE "T" ADD COLUMN c_lower int REFERENCES T(id)"#,
      r#"ALTER TABLE t ADD CONSTRAINT fk_upper FOREIGN KEY (id) REFERENCES public."T"(id)"#,
    ] {
      run(&mut session, sql).await?;
    }
    let upper_meta = dir_meta(&engine, org, db, "T").ok_or("missing T")?;
    assert_eq!(fk_ref_id(&upper_meta, "fk_self"), Some(upper.table_id));
    assert_eq!(
      fk_ref_id(&upper_meta, "fk_self_unqualified"),
      Some(upper.table_id)
    );
    assert_eq!(fk_ref_id(&upper_meta, "fk_lower"), Some(lower.table_id));
    assert_eq!(
      fk_ref_id(&upper_meta, "fk_qualified_lower"),
      Some(lower.table_id)
    );
    assert_eq!(
      fk_ref_id(&upper_meta, "T_c_self_fkey"),
      Some(upper.table_id)
    );
    assert_eq!(
      fk_ref_id(&upper_meta, "T_c_lower_fkey"),
      Some(lower.table_id)
    );
    let lower_meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert_eq!(fk_ref_id(&lower_meta, "fk_upper"), Some(upper.table_id));
    Ok(())
  }))
}

#[test]
fn st1_29_fk_missing_case_sibling_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(&mut session, r#"CREATE TABLE "T"(id int PRIMARY KEY)"#).await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE "T" ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES t(id)"#,
      )
      .await?
      .sqlstate,
      "42P01"
    );
    Ok(())
  }))
}

#[test]
fn st1_29_inline_fk_missing_case_sibling_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(&mut session, r#"CREATE TABLE "T"(id int PRIMARY KEY)"#).await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE "T" ADD COLUMN p int REFERENCES t(id)"#,
      )
      .await?
      .sqlstate,
      "42P01"
    );
    Ok(())
  }))
}

#[test]
fn st1_29_fk_quoted_sibling_without_target_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(&mut session, "CREATE TABLE t(id int PRIMARY KEY)").await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES "T"(id)"#,
      )
      .await?
      .sqlstate,
      "42P01"
    );
    Ok(())
  }))
}

#[test]
fn st1_29_rename_pk_constraint_claims_relation_namespace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pk_t(id int, CONSTRAINT pk_c PRIMARY KEY (id))",
    )
    .await?;
    run(&mut session, "INSERT INTO pk_t VALUES (1)").await?;
    run(
      &mut session,
      "CREATE TABLE pk_other(id int PRIMARY KEY, x int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX pk_other_idx ON pk_other(x)").await?;
    let base = dir_meta(&engine, org, db, "pk_t").ok_or("missing pk_t")?;
    let epoch = engine.db_epoch(org, db);
    for sql in [
      "ALTER TABLE pk_t RENAME CONSTRAINT pk_c TO pk_other",
      "ALTER TABLE pk_t RENAME CONSTRAINT pk_c TO pk_other_idx",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "42P07", "{sql}");
    }
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "pk_t").as_ref(), Some(&base));
    run(
      &mut session,
      "ALTER TABLE pk_t RENAME CONSTRAINT pk_c TO pk_c2",
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "pk_t").ok_or("missing pk_t")?;
    assert!(has_constraint(&meta, "pk_c2"));
    assert!(!has_constraint(&meta, "pk_c"));
    let out = run(&mut session, "SELECT id FROM pk_t").await?;
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(
      run_err(&mut session, "INSERT INTO pk_t VALUES (1)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok(())
  }))
}

#[test]
fn st1_29_rename_unique_collides_with_other_pk_constraint_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pk_src(id int, CONSTRAINT shared_pk PRIMARY KEY (id))",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE ux_t(id int PRIMARY KEY, b text, CONSTRAINT uq_c UNIQUE (b))",
    )
    .await?;
    let base = dir_meta(&engine, org, db, "ux_t").ok_or("missing ux_t")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE ux_t RENAME CONSTRAINT uq_c TO shared_pk"
      )
      .await?
      .sqlstate,
      "42P07"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "ux_t").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_29_rename_fk_constraint_keeps_enforcement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE fk_parent(id int PRIMARY KEY)").await?;
    run(&mut session, "INSERT INTO fk_parent VALUES (1)").await?;
    run(
      &mut session,
      "CREATE TABLE fk_child(id int PRIMARY KEY, pid int)",
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE fk_child ADD CONSTRAINT fk_old FOREIGN KEY (pid) REFERENCES fk_parent(id)",
    )
    .await?;
    run(&mut session, "INSERT INTO fk_child VALUES (1, 1)").await?;
    run(
      &mut session,
      "ALTER TABLE fk_child RENAME CONSTRAINT fk_old TO fk_new",
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "fk_child").ok_or("missing fk_child")?;
    assert!(has_constraint(&meta, "fk_new"));
    assert!(!has_constraint(&meta, "fk_old"));
    let fk_name_li: Vec<String> = meta
      .foreign_key_li
      .iter()
      .map(|fk| fk.name.as_str().to_owned())
      .collect();
    assert_eq!(fk_name_li, vec![String::from("fk_new")]);
    let embed_fk_name_li: Vec<String> = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org, db, "fk_child")
        .map(|embed| {
          embed
            .fk_li
            .iter()
            .map(|fk| fk.name.as_str().to_owned())
            .collect()
        })
        .unwrap_or_default()
    };
    assert_eq!(embed_fk_name_li, vec![String::from("fk_new")]);
    assert_eq!(
      run_err(&mut session, "INSERT INTO fk_child VALUES (2, 99)")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "INSERT INTO fk_child VALUES (3, 1)").await?;
    run(&mut session, "ALTER TABLE fk_child DROP CONSTRAINT fk_new").await?;
    let meta = dir_meta(&engine, org, db, "fk_child").ok_or("missing fk_child")?;
    assert!(!has_constraint(&meta, "fk_new"));
    assert!(meta.foreign_key_li.is_empty());
    run(&mut session, "INSERT INTO fk_child VALUES (4, 99)").await?;
    Ok(())
  }))
}

#[test]
fn st1_29_alter_view_rename_column_is_lexical() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE vt(a int, b int)").await?;
    run(&mut session, "CREATE VIEW v AS SELECT a, b FROM vt").await?;
    assert_eq!(
      run_err(&mut session, "ALTER VIEW v RENAME COLUMN a TO b")
        .await?
        .sqlstate,
      "0A000"
    );
    run(&mut session, r#"ALTER VIEW v RENAME TO "column""#).await?;
    let has_view = |name: &str| {
      engine
        .probe()
        .dir
        .borrow()
        .view_in(org, db, DEFAULT_SCHEMA_ID, name)
        .is_some()
    };
    assert!(has_view("column"));
    assert!(!has_view("v"));
    run(&mut session, "CREATE VIEW v AS SELECT a FROM vt").await?;
    run(&mut session, "ALTER VIEW v RENAME TO v2 /* column */").await?;
    assert!(has_view("v2"));
    assert!(!has_view("v"));
    let out = run(&mut session, r#"SELECT a FROM "column""#).await?;
    assert!(out.row_li.is_empty());
    Ok(())
  }))
}

#[test]
fn lg5_36_quoted_rename_structural_words_are_not_keywords() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE qw(
           id int PRIMARY KEY,
           b int,
           "COLUMN" int,
           "CONSTRAINT" int,
           CONSTRAINT con_c CHECK (id > 0)
         )"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "qw").ok_or("missing qw")?;
    let epoch = engine.db_epoch(org, db);

    for sql in [
      r#"ALTER TABLE qw "RENAME" COLUMN b TO c"#,
      r#"ALTER TABLE qw "rename" COLUMN b TO c"#,
      r#"ALTER TABLE qw "RENAME" TO qw2"#,
      r#"ALTER TABLE qw RENAME "COLUMN" b TO c"#,
      r#"ALTER TABLE qw RENAME "column" b TO c"#,
      r#"ALTER TABLE qw RENAME "CONSTRAINT" con_c TO con_c2"#,
      r#"ALTER TABLE qw RENAME "constraint" con_c TO con_c2"#,
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
    }
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "qw").as_ref(), Some(&base));
    assert!(dir_meta(&engine, org, db, "qw2").is_none());

    // Quoted "COLUMN" and "CONSTRAINT" act as ordinary column names in RENAME <old> TO <new>.
    run(&mut session, r#"ALTER TABLE qw RENAME "COLUMN" TO c_col"#).await?;
    run(
      &mut session,
      r#"ALTER TABLE qw RENAME "CONSTRAINT" TO c_con"#,
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "qw").ok_or("missing qw")?;
    assert!(live_col(&meta, "COLUMN").is_none());
    assert!(live_col(&meta, "c_col").is_some());
    assert!(live_col(&meta, "CONSTRAINT").is_none());
    assert!(live_col(&meta, "c_con").is_some());
    assert!(has_constraint(&meta, "con_c"));
    Ok(())
  }))
}
