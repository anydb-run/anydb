//! ST1_30: exact normalized identifier matching for CREATE TABLE self-referencing
//! foreign keys across schemas, partition key columns, and ATTACH/DETACH PARTITION.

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

fn find_index<'a>(
  meta: &'a anydb_catalog::TableMeta,
  name: &str,
) -> Option<&'a anydb_catalog::IndexMeta> {
  meta.index_li.iter().find(|idx| idx.name.as_str() == name)
}

#[test]
fn st1_30_create_table_fk_cross_schema_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE SCHEMA s1").await?;
    run(&mut session, "CREATE SCHEMA s2").await?;
    run(&mut session, "CREATE TABLE s1.t (id int PRIMARY KEY)").await?;
    run(&mut session, "SET search_path = s2, s1").await?;
    run(
      &mut session,
      r#"CREATE TABLE s2."T" (
           id int PRIMARY KEY,
           p int REFERENCES t(id),
           q int REFERENCES "T"(id),
           r int REFERENCES T(id)
         )"#,
    )
    .await?;

    let s2_id = engine
      .probe()
      .dir
      .borrow()
      .schema(org, db, "s2")
      .ok_or("missing schema s2")?
      .schema_id;
    let fk_li = {
      let dir = engine.probe().dir.borrow();
      dir
        .table_in(org, db, s2_id, "T")
        .map(|embed| embed.fk_li.clone())
        .ok_or("missing s2.T")?
    };
    let ref_of = |name: &str| {
      fk_li.iter().find(|fk| fk.name.as_str() == name).map(|fk| {
        (
          fk.ref_table.to_string(),
          fk.ref_schema.as_ref().map(|schema| schema.to_string()),
        )
      })
    };
    assert_eq!(
      ref_of("p_fkey"),
      Some((String::from("t"), Some(String::from("s1"))))
    );
    assert_eq!(
      ref_of("q_fkey"),
      Some((String::from("T"), Some(String::from("s2"))))
    );
    assert_eq!(
      ref_of("r_fkey"),
      Some((String::from("t"), Some(String::from("s1"))))
    );

    // Verify runtime FK enforcement follows the resolved cross-schema targets.
    run(&mut session, "INSERT INTO s1.t VALUES (10)").await?;
    run(&mut session, r#"INSERT INTO s2."T" VALUES (1, 10, 1, 10)"#).await?;
    assert_eq!(
      run_err(&mut session, r#"INSERT INTO s2."T" VALUES (2, 1, 1, 10)"#)
        .await?
        .sqlstate,
      "23503"
    );

    // Same-name table earlier in search_path shadows self-reference at CREATE TABLE time.
    run(&mut session, "CREATE TABLE s1.u (id int PRIMARY KEY)").await?;
    run(&mut session, "SET search_path = s1, s2").await?;
    run(
      &mut session,
      "CREATE TABLE s2.u (id int PRIMARY KEY, p int REFERENCES u(id))",
    )
    .await?;
    let u_fk = {
      let dir = engine.probe().dir.borrow();
      dir
        .table_in(org, db, s2_id, "u")
        .and_then(|embed| embed.fk_li.first().cloned())
        .ok_or("missing s2.u fk")?
    };
    assert_eq!(u_fk.ref_table.as_str(), "u");
    assert_eq!(u_fk.ref_schema.as_ref().map(|s| s.as_str()), Some("s1"));

    run(&mut session, "SET search_path = s2, s1").await?;
    run(
      &mut session,
      "CREATE TABLE s2.v (id int PRIMARY KEY, p int REFERENCES v(id))",
    )
    .await?;
    let v_fk = {
      let dir = engine.probe().dir.borrow();
      dir
        .table_in(org, db, s2_id, "v")
        .and_then(|embed| embed.fk_li.first().cloned())
        .ok_or("missing s2.v fk")?
    };
    assert_eq!(v_fk.ref_table.as_str(), "v");
    assert_eq!(v_fk.ref_schema.as_ref().map(|s| s.as_str()), Some("s2"));
    Ok(())
  }))
}

#[test]
fn st1_30_partition_key_column_matches_exact_case() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;

    // Quoted "K" binds to the int column rather than lowercase text sibling k.
    run(
      &mut session,
      r#"CREATE TABLE pk_sib ("K" int, k text) PARTITION BY RANGE ("K")"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pk_sib_p1 PARTITION OF pk_sib FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    let sib_meta = dir_meta(&engine, org, db, "pk_sib").ok_or("missing pk_sib")?;
    let upper_cid = live_col(&sib_meta, "K").ok_or("missing K")?.col_id;
    assert_eq!(
      engine
        .tier2
        .partition_key_col_li(org, db, sib_meta.table_id),
      Some(vec![upper_cid])
    );
    run(&mut session, "INSERT INTO pk_sib VALUES (42, 'non_int')").await?;
    let out = run(&mut session, r#"SELECT "K", k FROM pk_sib_p1"#).await?;
    assert_eq!(cell(&out, 0, 0), "42");
    assert_eq!(cell(&out, 0, 1), "non_int");
    assert_eq!(
      run_err(&mut session, "INSERT INTO pk_sib VALUES (200, 'out')")
        .await?
        .sqlstate,
      "23514"
    );

    // Unquoted K folds to lowercase k and leaves quoted text sibling "K" alone.
    run(
      &mut session,
      r#"CREATE TABLE pk_fold ("K" text, k int) PARTITION BY RANGE (K)"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pk_fold_p1 PARTITION OF pk_fold FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    let fold_meta = dir_meta(&engine, org, db, "pk_fold").ok_or("missing pk_fold")?;
    let lower_cid = live_col(&fold_meta, "k").ok_or("missing k")?.col_id;
    assert_eq!(
      engine
        .tier2
        .partition_key_col_li(org, db, fold_meta.table_id),
      Some(vec![lower_cid])
    );
    run(&mut session, "INSERT INTO pk_fold VALUES ('text_key', 17)").await?;
    let out = run(&mut session, r#"SELECT "K", k FROM pk_fold_p1"#).await?;
    assert_eq!(cell(&out, 0, 0), "text_key");
    assert_eq!(cell(&out, 0, 1), "17");

    // Missing case sibling in partition key must fail with SQLSTATE 42703.
    assert_eq!(
      run_err(
        &mut session,
        r#"CREATE TABLE pk_miss_lower ("K" int, v int) PARTITION BY RANGE (k)"#,
      )
      .await?
      .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(
        &mut session,
        r#"CREATE TABLE pk_miss_upper (k int, v int) PARTITION BY RANGE ("K")"#,
      )
      .await?
      .sqlstate,
      "42703"
    );
    Ok(())
  }))
}

#[test]
fn st1_30_attach_detach_partition_case_siblings_and_schemas() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pt (id int) PARTITION BY RANGE (id)",
    )
    .await?;
    run(&mut session, r#"CREATE TABLE "Part" (id int)"#).await?;
    run(&mut session, "CREATE TABLE part (id int)").await?;
    run(
      &mut session,
      r#"ALTER TABLE pt ATTACH PARTITION "Part" FOR VALUES FROM (0) TO (10)"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE pt ATTACH PARTITION part FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    run(&mut session, "INSERT INTO pt VALUES (3), (14)").await?;

    let pt_id = dir_meta(&engine, org, db, "pt")
      .ok_or("missing pt")?
      .table_id;
    let children = engine.tier2.partition_child_li(org, db, pt_id);
    assert_eq!(children.len(), 2);

    // Unquoted PART folds to lowercase part, keeping "Part" attached.
    run(&mut session, "ALTER TABLE pt DETACH PARTITION PART").await?;
    let children = engine.tier2.partition_child_li(org, db, pt_id);
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].child_name, "Part");
    assert_eq!(
      run_err(&mut session, "ALTER TABLE pt DETACH PARTITION part")
        .await?
        .sqlstate,
      "42P01"
    );

    // Cross-schema partition with the same name must match schema + table_id.
    run(&mut session, "CREATE SCHEMA s1").await?;
    run(&mut session, "CREATE SCHEMA s2").await?;
    run(&mut session, r#"CREATE TABLE s1."XPart" (id int)"#).await?;
    run(&mut session, r#"CREATE TABLE s2."XPart" (id int)"#).await?;
    run(
      &mut session,
      r#"ALTER TABLE pt ATTACH PARTITION s1."XPart" FOR VALUES FROM (20) TO (30)"#,
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"ALTER TABLE pt DETACH PARTITION s2."XPart""#
      )
      .await?
      .sqlstate,
      "42P01"
    );
    run(
      &mut session,
      r#"ALTER TABLE pt DETACH PARTITION s1."XPart""#,
    )
    .await?;
    let children = engine.tier2.partition_child_li(org, db, pt_id);
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].child_name, "Part");
    Ok(())
  }))
}

#[test]
fn st1_30_attach_partition_columns_constraints_and_indexes_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;

    // NOT NULL inheritance matches exact column case between parent and child.
    run(
      &mut session,
      r#"CREATE TABLE nn_p (id int, "B" int NOT NULL, b int) PARTITION BY RANGE (id)"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE TABLE nn_ok (id int, "B" int, b int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO nn_ok VALUES (1, 10, NULL)").await?;
    run(
      &mut session,
      "ALTER TABLE nn_p ATTACH PARTITION nn_ok FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let ok_meta = dir_meta(&engine, org, db, "nn_ok").ok_or("missing nn_ok")?;
    assert!(live_col(&ok_meta, "B").is_some_and(|col| col.not_null));
    assert!(live_col(&ok_meta, "b").is_some_and(|col| !col.not_null));

    run(
      &mut session,
      r#"CREATE TABLE nn_bad (id int, "B" int, b int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO nn_bad VALUES (12, NULL, 10)").await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE nn_p ATTACH PARTITION nn_bad FOR VALUES FROM (10) TO (20)",
      )
      .await?
      .sqlstate,
      "23502"
    );

    run(&mut session, "CREATE TABLE nn_miss (id int, b int)").await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE nn_p ATTACH PARTITION nn_miss FOR VALUES FROM (20) TO (30)",
      )
      .await?
      .sqlstate,
      "42P17"
    );

    // Case-sibling constraints and unique indexes both propagate onto the child,
    // and an unrelated sibling index on the child does not collide with parent's.
    run(
      &mut session,
      r#"CREATE TABLE idx_p (
           id int,
           "B" int,
           b int,
           CONSTRAINT "C" CHECK ("B" > 0),
           CONSTRAINT c CHECK (b > 0),
           CONSTRAINT "Idx" UNIQUE (id, "B"),
           CONSTRAINT idx UNIQUE (id, b)
         ) PARTITION BY RANGE (id)"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE TABLE idx_c (
           id int,
           "B" int,
           b int,
           CONSTRAINT "C" CHECK ("B" > 0)
         )"#,
    )
    .await?;
    run(&mut session, "INSERT INTO idx_c VALUES (1, 10, 20)").await?;
    run(
      &mut session,
      "ALTER TABLE idx_p ATTACH PARTITION idx_c FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let c_meta = dir_meta(&engine, org, db, "idx_c").ok_or("missing idx_c")?;
    assert!(find_constraint(&c_meta, "C").is_some());
    assert!(find_constraint(&c_meta, "c").is_some());
    assert!(find_index(&c_meta, "Idx").is_some());
    assert!(find_index(&c_meta, "idx").is_some());
    assert_eq!(
      run_err(&mut session, "INSERT INTO idx_p VALUES (2, 10, -1)")
        .await?
        .sqlstate,
      "23514"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO idx_p VALUES (1, 10, 99)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO idx_p VALUES (1, 99, 20)")
        .await?
        .sqlstate,
      "23505"
    );

    // Child carrying a local non-unique index "Idx" attaches to a parent with unique idx.
    run(
      &mut session,
      r#"CREATE TABLE sib_p (
           id int,
           "B" int,
           b int,
           CONSTRAINT idx UNIQUE (id, b)
         ) PARTITION BY RANGE (id)"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE TABLE sib_c (id int, "B" int, b int)"#,
    )
    .await?;
    run(&mut session, r#"CREATE INDEX "Idx" ON sib_c ("B")"#).await?;
    run(&mut session, "INSERT INTO sib_c VALUES (1, 10, 20)").await?;
    run(
      &mut session,
      "ALTER TABLE sib_p ATTACH PARTITION sib_c FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let sib_c_meta = dir_meta(&engine, org, db, "sib_c").ok_or("missing sib_c")?;
    let upper_idx = find_index(&sib_c_meta, "Idx").ok_or("missing Idx")?;
    let lower_idx = find_index(&sib_c_meta, "idx").ok_or("missing idx")?;
    assert!(!upper_idx.unique);
    assert!(lower_idx.unique);
    Ok(())
  }))
}

#[test]
fn st1_30_staged_gin_partition_case_sibling_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE gin_p (id int, "Body" text, body text) PARTITION BY RANGE (id)"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE gin_p1 PARTITION OF gin_p FOR VALUES FROM (0) TO (100)",
    )
    .await?;

    // Same-transaction GIN creation + partitioned insert stages child aliases using exact column case.
    run(&mut session, "BEGIN").await?;
    run(
      &mut session,
      "CREATE INDEX gin_p_idx ON gin_p USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO gin_p VALUES (1, 'alpha', 'beta'), (2, 'beta', 'gamma')",
    )
    .await?;
    run(&mut session, "COMMIT").await?;

    let hit_beta = run(
      &mut session,
      "SELECT id FROM gin_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'beta')",
    )
    .await?;
    assert_eq!(hit_beta.row_li.len(), 1);
    assert_eq!(cell(&hit_beta, 0, 0), "1");

    let hit_alpha = run(
      &mut session,
      "SELECT id FROM gin_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert!(hit_alpha.row_li.is_empty());
    Ok(())
  }))
}

#[test]
fn reverse_fk_edges_survive_rename_and_distinguish_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    for sql in [
      r#"CREATE TABLE "P" (id int, CONSTRAINT p_key PRIMARY KEY (id))"#,
      "CREATE TABLE p (id int PRIMARY KEY)",
      r#"CREATE TABLE c (pid int REFERENCES "P"(id) ON DELETE CASCADE) PARTITION BY RANGE (pid)"#,
      "CREATE TABLE c1 PARTITION OF c FOR VALUES FROM (0) TO (10)",
      r#"INSERT INTO "P" VALUES (1)"#,
      "INSERT INTO p VALUES (1)",
      "INSERT INTO c1 VALUES (1)",
    ] {
      run(&mut session, sql).await?;
    }
    assert_eq!(
      run_err(&mut session, "INSERT INTO c1 VALUES (2)")
        .await?
        .sqlstate,
      "23503"
    );
    for sql in ["DELETE FROM p", "TRUNCATE p CASCADE"] {
      run(&mut session, sql).await?;
      assert_eq!(
        cell(&run(&mut session, "SELECT count(*) FROM c").await?, 0, 0),
        "1"
      );
    }
    run(
      &mut session,
      r#"ALTER TABLE "P" RENAME COLUMN id TO key_id"#,
    )
    .await?;
    run(&mut session, r#"ALTER TABLE "P" RENAME TO renamed"#).await?;
    run(&mut session, "INSERT INTO c1 VALUES (1)").await?;
    assert_eq!(
      cell(
        &run(
          &mut session,
          "SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND confrelid = 'renamed'::regclass",
        )
        .await?,
        0,
        0,
      ),
      "2"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE renamed DROP CONSTRAINT p_key")
        .await?
        .sqlstate,
      "2BP01"
    );
    run(&mut session, "DELETE FROM renamed WHERE key_id = 1").await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT count(*) FROM c").await?, 0, 0),
      "0"
    );
    Ok(())
  }))
}
