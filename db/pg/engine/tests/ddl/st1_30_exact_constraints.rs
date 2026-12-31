//! ST1_30: exact normalized identifier matching for SET SCHEMA, multi-action
//! RENAME CONSTRAINT, and ADD/VALIDATE/PRIMARY KEY constraints.

use std::error;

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

fn find_constraint<'a>(
  meta: &'a anydb_catalog::TableMeta,
  name: &str,
) -> Option<&'a anydb_catalog::ConstraintMeta> {
  meta
    .constraint_li
    .iter()
    .find(|con| con.name.as_str() == name)
}

fn has_index(meta: &anydb_catalog::TableMeta, name: &str) -> bool {
  meta.index_li.iter().any(|idx| idx.name.as_str() == name)
}

#[test]
fn st1_30_set_schema_lexical_folding_and_quotes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE SCHEMA s1").await?;
    run(&mut session, r#"CREATE SCHEMA "S1""#).await?;
    run(&mut session, r#"CREATE SCHEMA "q""s""#).await?;
    run(&mut session, "CREATE TABLE t(id int PRIMARY KEY, v text)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 'ok')").await?;

    let table_in_schema = |schema_name: &str, table_name: &str| {
      let dir = engine.probe().dir.borrow();
      let Some(schema) = dir.schema(org, db, schema_name) else {
        return false;
      };
      dir
        .table_in(org, db, schema.schema_id, table_name)
        .is_some()
    };

    // Unquoted S1 folds to s1 instead of matching quoted "S1".
    run(&mut session, "ALTER TABLE t SET SCHEMA S1").await?;
    assert!(table_in_schema("s1", "t"));
    assert!(!table_in_schema("S1", "t"));
    assert!(!table_in_schema("public", "t"));

    // Comments around keywords and a quoted uppercase target stay intact.
    run(
      &mut session,
      r#"ALTER TABLE s1.t SET /* c1 */ SCHEMA /* c2 */ "S1" /* c3 */"#,
    )
    .await?;
    assert!(table_in_schema("S1", "t"));
    assert!(!table_in_schema("s1", "t"));

    // Doubled quotes inside a quoted target schema unescape cleanly.
    run(&mut session, r#"ALTER TABLE "S1".t SET SCHEMA "q""s""#).await?;
    assert!(table_in_schema("q\"s", "t"));
    assert!(!table_in_schema("S1", "t"));
    let out = run(&mut session, r#"SELECT v FROM "q""s".t"#).await?;
    assert_eq!(cell(&out, 0, 0), "ok");

    // Empty quoted identifiers, missing targets, and trailing tokens are rejected.
    let epoch = engine.db_epoch(org, db);
    for sql in [
      r#"ALTER TABLE "q""s".t SET SCHEMA """#,
      r#"ALTER TABLE "q""s".t SET SCHEMA"#,
      r#"ALTER TABLE "q""s".t SET SCHEMA s1 extra"#,
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "42601", "{sql}");
    }
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE "q""s".t SET SCHEMA "Missing""#)
        .await?
        .sqlstate,
      "3F000"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert!(table_in_schema("q\"s", "t"));
    Ok(())
  }))
}

#[test]
fn st1_30_multi_action_rename_constraint_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(
           id int PRIMARY KEY,
           "C" int,
           c int,
           CONSTRAINT "U" CHECK ("C" > 0),
           CONSTRAINT u UNIQUE (c)
         )"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1, 10, 20)").await?;

    run(
      &mut session,
      "ALTER TABLE t ADD COLUMN extra text DEFAULT 'ok', RENAME CONSTRAINT u TO u2",
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(live_col(&meta, "extra").is_some());
    assert!(find_constraint(&meta, "U").is_some());
    assert!(find_constraint(&meta, "u").is_none());
    assert!(find_constraint(&meta, "u2").is_some());
    assert!(!has_index(&meta, "u"));
    assert!(has_index(&meta, "u2"));

    // Unquoted uppercase U2 folds to u2 and leaves quoted "U" intact.
    run(
      &mut session,
      "ALTER TABLE t ADD COLUMN extra2 int DEFAULT 7, RENAME CONSTRAINT U2 TO u3",
    )
    .await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    assert!(live_col(&meta, "extra2").is_some());
    assert!(find_constraint(&meta, "U").is_some());
    assert!(find_constraint(&meta, "u2").is_none());
    assert!(find_constraint(&meta, "u3").is_some());
    assert!(has_index(&meta, "u3"));
    assert_eq!(
      run_err(
        &mut session,
        "INSERT INTO t(id, \"C\", c) VALUES (2, 10, 20)"
      )
      .await?
      .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(
        &mut session,
        "INSERT INTO t(id, \"C\", c) VALUES (3, -1, 30)"
      )
      .await?
      .sqlstate,
      "23514"
    );

    // Multi-action failure must roll back the earlier ADD COLUMN as well.
    let before = dir_meta(&engine, org, db, "t").ok_or("missing t")?;
    let epoch = engine.db_epoch(org, db);
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE t ADD COLUMN rolled_back int, RENAME CONSTRAINT u TO u4"
      )
      .await?
      .sqlstate,
      "42704"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&before));
    Ok(())
  }))
}

#[test]
fn st1_30_add_and_validate_constraint_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;

    // Column and index name exact matching in ADD CONSTRAINT.
    run(
      &mut session,
      r#"CREATE TABLE cols(id int PRIMARY KEY, "C" int, c text)"#,
    )
    .await?;
    run(
      &mut session,
      r#"INSERT INTO cols VALUES (1, 10, 'a'), (2, 10, 'b')"#,
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE cols ADD CONSTRAINT "U" UNIQUE ("C")"#
      )
      .await?
      .sqlstate,
      "23505"
    );
    run(&mut session, "ALTER TABLE cols ADD CONSTRAINT u UNIQUE (c)").await?;
    let cols_meta = dir_meta(&engine, org, db, "cols").ok_or("missing cols")?;
    assert!(find_constraint(&cols_meta, "u").is_some());
    assert!(has_index(&cols_meta, "u"));

    // Sibling index "Idx" does not collide with unquoted idx, while quoted "Idx" does.
    run(
      &mut session,
      "CREATE TABLE idx_sib(id int PRIMARY KEY, x int, y int)",
    )
    .await?;
    run(&mut session, r#"CREATE INDEX "Idx" ON idx_sib(x)"#).await?;
    run(
      &mut session,
      "ALTER TABLE idx_sib ADD CONSTRAINT idx UNIQUE (y)",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE idx_sib ADD CONSTRAINT "Idx" UNIQUE (x)"#
      )
      .await?
      .sqlstate,
      "42P07"
    );

    // Missing unquoted column must not bind to quoted sibling "C".
    run(
      &mut session,
      r#"CREATE TABLE only_upper(id int PRIMARY KEY, "C" int)"#,
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE only_upper ADD CONSTRAINT c_uq UNIQUE (c)"
      )
      .await?
      .sqlstate,
      "42703"
    );

    // VALIDATE CONSTRAINT isolates "U" vs u on CHECK constraints.
    run(
      &mut session,
      r#"CREATE TABLE val_t(id int PRIMARY KEY, "C" int, c int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO val_t VALUES (1, -5, 10)").await?;
    run(
      &mut session,
      r#"ALTER TABLE val_t ADD CONSTRAINT "U" CHECK ("C" > 0) NOT VALID"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE val_t ADD CONSTRAINT u CHECK (c > 0) NOT VALID",
    )
    .await?;
    run(&mut session, "ALTER TABLE val_t VALIDATE CONSTRAINT u").await?;
    let val_meta = dir_meta(&engine, org, db, "val_t").ok_or("missing val_t")?;
    assert!(
      val_meta
        .constraint_li
        .iter()
        .find(|con| con.name.as_str() == "u")
        .is_some_and(|con| con.convalidated)
    );
    assert!(
      val_meta
        .constraint_li
        .iter()
        .find(|con| con.name.as_str() == "U")
        .is_some_and(|con| !con.convalidated)
    );
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE val_t VALIDATE CONSTRAINT "U""#)
        .await?
        .sqlstate,
      "23514"
    );

    // VALIDATE CONSTRAINT isolates "FK" vs fk sharing the same local column.
    run(&mut session, "CREATE TABLE p_upper(id int PRIMARY KEY)").await?;
    run(&mut session, "INSERT INTO p_upper VALUES (1)").await?;
    run(&mut session, "CREATE TABLE p_lower(id int PRIMARY KEY)").await?;
    run(&mut session, "INSERT INTO p_lower VALUES (2)").await?;
    run(&mut session, "CREATE TABLE fk_t(id int PRIMARY KEY, k int)").await?;
    run(&mut session, "INSERT INTO fk_t VALUES (1, 2)").await?;
    run(
      &mut session,
      r#"ALTER TABLE fk_t ADD CONSTRAINT "FK" FOREIGN KEY (k) REFERENCES p_upper(id) NOT VALID"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE fk_t ADD CONSTRAINT fk FOREIGN KEY (k) REFERENCES p_lower(id) NOT VALID",
    )
    .await?;
    run(&mut session, "ALTER TABLE fk_t VALIDATE CONSTRAINT fk").await?;
    let fk_meta = dir_meta(&engine, org, db, "fk_t").ok_or("missing fk_t")?;
    assert!(find_constraint(&fk_meta, "fk").is_some_and(|con| con.convalidated));
    assert!(find_constraint(&fk_meta, "FK").is_some_and(|con| !con.convalidated));
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE fk_t VALIDATE CONSTRAINT "FK""#)
        .await?
        .sqlstate,
      "23503"
    );
    Ok(())
  }))
}

#[test]
fn st1_30_partition_constraints_and_pk_rekey_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE pt(id int, "C" int, c int) PARTITION BY RANGE (id)"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pt_p1 PARTITION OF pt FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(&mut session, "INSERT INTO pt VALUES (1, -5, 10)").await?;

    run(
      &mut session,
      r#"ALTER TABLE pt ADD CONSTRAINT "U" CHECK ("C" > 0) NOT VALID"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE pt ADD CONSTRAINT u CHECK (c > 0) NOT VALID",
    )
    .await?;
    run(&mut session, "ALTER TABLE pt VALIDATE CONSTRAINT u").await?;

    let leaf_meta = dir_meta(&engine, org, db, "pt_p1").ok_or("missing pt_p1")?;
    assert!(find_constraint(&leaf_meta, "u").is_some_and(|con| con.convalidated));
    assert!(find_constraint(&leaf_meta, "U").is_some_and(|con| !con.convalidated));
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE pt VALIDATE CONSTRAINT "U""#)
        .await?
        .sqlstate,
      "23514"
    );

    // Both "Idx" and idx unique constraints propagate to the partition leaf.
    run(
      &mut session,
      r#"ALTER TABLE pt ADD CONSTRAINT "Idx" UNIQUE (id, "C")"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE pt ADD CONSTRAINT idx UNIQUE (id, c)",
    )
    .await?;
    let leaf_meta = dir_meta(&engine, org, db, "pt_p1").ok_or("missing pt_p1")?;
    assert!(has_index(&leaf_meta, "Idx"));
    assert!(has_index(&leaf_meta, "idx"));
    // Enforced CHECK ("C" > 0) rejects -5 even when NOT VALID, while valid positive
    // rows isolate "Idx" (id, "C") from idx (id, c) uniqueness collisions.
    assert_eq!(
      run_err(&mut session, "INSERT INTO pt VALUES (3, -5, 99)")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO pt VALUES (2, 5, 10)").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO pt VALUES (2, 5, 99)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO pt VALUES (1, 5, 10)")
        .await?
        .sqlstate,
      "23505"
    );

    // ADD PRIMARY KEY rekeys rows using the exact quoted column "C".
    run(&mut session, r#"CREATE TABLE rk(id int, "C" int, c text)"#).await?;
    run(
      &mut session,
      "INSERT INTO rk VALUES (1, 100, 'dup'), (2, 200, 'dup')",
    )
    .await?;
    run(
      &mut session,
      r#"ALTER TABLE rk ADD CONSTRAINT rk_pk PRIMARY KEY ("C")"#,
    )
    .await?;
    let rk_meta = dir_meta(&engine, org, db, "rk").ok_or("missing rk")?;
    let upper_cid = live_col(&rk_meta, "C").ok_or("missing C")?.col_id;
    let pk = find_constraint(&rk_meta, "rk_pk").ok_or("missing rk_pk")?;
    assert_eq!(pk.col_li, vec![upper_cid]);
    let out = run(&mut session, r#"SELECT id, "C", c FROM rk ORDER BY "C""#).await?;
    assert_eq!(cell(&out, 0, 1), "100");
    assert_eq!(cell(&out, 1, 1), "200");
    assert_eq!(
      run_err(&mut session, "INSERT INTO rk VALUES (3, 100, 'other')")
        .await?
        .sqlstate,
      "23505"
    );
    Ok(())
  }))
}

#[test]
fn lg5_36_quoted_set_schema_and_constraint_words_are_not_keywords() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE SCHEMA s1").await?;
    run(
      &mut session,
      "CREATE TABLE qt(id int PRIMARY KEY, v int, CONSTRAINT c CHECK (v > 0))",
    )
    .await?;

    let in_schema = |schema_name: &str, table_name: &str| {
      let dir = engine.probe().dir.borrow();
      let Some(schema) = dir.schema(org, db, schema_name) else {
        return false;
      };
      dir
        .table_in(org, db, schema.schema_id, table_name)
        .is_some()
    };

    let base = dir_meta(&engine, org, db, "qt").ok_or("missing qt")?;
    let epoch = engine.db_epoch(org, db);
    for sql in [
      r#"ALTER TABLE qt "SET" SCHEMA s1"#,
      r#"ALTER TABLE qt "set" SCHEMA s1"#,
      r#"ALTER TABLE qt SET "SCHEMA" s1"#,
      r#"ALTER TABLE qt SET "schema" s1"#,
      r#"ALTER TABLE qt "RENAME" CONSTRAINT c TO c2"#,
      r#"ALTER TABLE qt RENAME "CONSTRAINT" c TO c2"#,
      r#"ALTER TABLE qt RENAME "constraint" c TO c2"#,
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
    }
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert!(in_schema("public", "qt"));
    assert!(!in_schema("s1", "qt"));
    assert_eq!(dir_meta(&engine, org, db, "qt").as_ref(), Some(&base));
    Ok(())
  }))
}
