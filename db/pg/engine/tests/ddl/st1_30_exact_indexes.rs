//! ST1_30: exact normalized identifier matching for expression/partial/INCLUDE
//! indexes, partition expression remapping, index/policy/trigger lifecycle,
//! maintenance statements, preflight DDL, and foreign-key declaration binding.

use std::error;

use anydb_base::ColId;
use anydb_index::compile_expr;
use anydb_trigger::Enable as TriggerEnable;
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

fn live_col_id_li(meta: &anydb_catalog::TableMeta) -> Vec<ColId> {
  meta
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect()
}

fn find_index<'a>(
  meta: &'a anydb_catalog::TableMeta,
  name: &str,
) -> Option<&'a anydb_catalog::IndexMeta> {
  meta.index_li.iter().find(|idx| idx.name.as_str() == name)
}

fn expr_ref_cols(
  meta: &anydb_catalog::TableMeta,
  raw: &[u8],
) -> Result<Vec<ColId>, Box<dyn error::Error>> {
  let plan = compile_expr(raw, live_col_id_li(meta)).map_err(|err| err.to_string())?;
  Ok(plan.referenced_col_li().to_vec())
}

#[test]
fn st1_30_expr_index_case_siblings_and_drop_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE expr_t (id int PRIMARY KEY, "C" text, c text)"#,
    )
    .await?;
    run(
      &mut session,
      r#"INSERT INTO expr_t VALUES (1, 'ALPHA', 'beta'), (2, 'GAMMA', 'delta')"#,
    )
    .await?;

    run(
      &mut session,
      r#"CREATE INDEX expr_upper_idx ON expr_t (lower("C"))"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX expr_lower_idx ON expr_t (lower(c))",
    )
    .await?;
    run(
      &mut session,
      r#"CREATE INDEX inc_upper_idx ON expr_t (id) INCLUDE ("C")"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX part_lower_idx ON expr_t (id) WHERE c = 'beta'",
    )
    .await?;

    let meta = dir_meta(&engine, org, db, "expr_t").ok_or("missing expr_t")?;
    let upper_cid = live_col(&meta, "C").ok_or("missing C")?.col_id;
    let lower_cid = live_col(&meta, "c").ok_or("missing c")?.col_id;

    let upper_expr = find_index(&meta, "expr_upper_idx")
      .and_then(|idx| idx.expr_raw.as_deref())
      .ok_or("missing expr_upper_idx expr_raw")?;
    let lower_expr = find_index(&meta, "expr_lower_idx")
      .and_then(|idx| idx.expr_raw.as_deref())
      .ok_or("missing expr_lower_idx expr_raw")?;
    assert_eq!(expr_ref_cols(&meta, upper_expr)?, vec![upper_cid]);
    assert_eq!(expr_ref_cols(&meta, lower_expr)?, vec![lower_cid]);
    assert_eq!(
      find_index(&meta, "inc_upper_idx")
        .ok_or("missing inc_upper_idx")?
        .include_col_li,
      vec![upper_cid]
    );

    // Missing case-sibling key or INCLUDE column is rejected with 42703.
    run(
      &mut session,
      r#"CREATE TABLE only_upper_col (id int PRIMARY KEY, "C" text)"#,
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "CREATE INDEX bad_key ON only_upper_col (c)")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(
        &mut session,
        "CREATE INDEX bad_inc ON only_upper_col (id) INCLUDE (c)",
      )
      .await?
      .sqlstate,
      "42703"
    );

    // Dropping "C" drops only indexes referencing "C", leaving c's indexes intact.
    run(&mut session, r#"ALTER TABLE expr_t DROP COLUMN "C""#).await?;
    let after = dir_meta(&engine, org, db, "expr_t").ok_or("missing expr_t after drop")?;
    assert!(live_col(&after, "C").is_none());
    assert!(live_col(&after, "c").is_some());
    assert!(find_index(&after, "expr_upper_idx").is_none());
    assert!(find_index(&after, "inc_upper_idx").is_none());
    assert!(find_index(&after, "expr_lower_idx").is_some());
    assert!(find_index(&after, "part_lower_idx").is_some());

    let out = run(
      &mut session,
      "SELECT id FROM expr_t WHERE lower(c) = 'beta'",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "1");
    Ok(())
  }))
}

#[test]
fn st1_30_partition_remap_expr_raw_swapped_case_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE part_expr (id int, "C" text, c text) PARTITION BY RANGE (id)"#,
    )
    .await?;
    // Child reverses the column order of "C" and c so ColIds differ from parent.
    run(
      &mut session,
      r#"CREATE TABLE part_expr_c1 (id int, c text, "C" text)"#,
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE part_expr ATTACH PARTITION part_expr_c1 FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO part_expr VALUES (1, 'UPPER_VAL', 'lower_val')",
    )
    .await?;

    run(
      &mut session,
      r#"CREATE INDEX p_upper_expr ON part_expr (lower("C"))"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX p_lower_expr ON part_expr (lower(c))",
    )
    .await?;
    run(
      &mut session,
      r#"CREATE INDEX p_upper_part ON part_expr (id) WHERE "C" = 'UPPER_VAL'"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX p_lower_part ON part_expr (id) WHERE c = 'lower_val'",
    )
    .await?;

    let child_meta = dir_meta(&engine, org, db, "part_expr_c1")
      .ok_or("missing part_expr_c1")?;
    let child_upper = live_col(&child_meta, "C").ok_or("missing child C")?.col_id;
    let child_lower = live_col(&child_meta, "c").ok_or("missing child c")?.col_id;
    assert_ne!(child_upper, child_lower);

    let child_upper_expr = find_index(&child_meta, "p_upper_expr")
      .and_then(|idx| idx.expr_raw.as_deref())
      .ok_or("missing child p_upper_expr")?;
    let child_lower_expr = find_index(&child_meta, "p_lower_expr")
      .and_then(|idx| idx.expr_raw.as_deref())
      .ok_or("missing child p_lower_expr")?;
    let child_upper_pred = find_index(&child_meta, "p_upper_part")
      .and_then(|idx| idx.pred_raw.as_deref())
      .ok_or("missing child p_upper_part")?;
    let child_lower_pred = find_index(&child_meta, "p_lower_part")
      .and_then(|idx| idx.pred_raw.as_deref())
      .ok_or("missing child p_lower_part")?;

    assert_eq!(expr_ref_cols(&child_meta, child_upper_expr)?, vec![child_upper]);
    assert_eq!(expr_ref_cols(&child_meta, child_lower_expr)?, vec![child_lower]);
    assert_eq!(expr_ref_cols(&child_meta, child_upper_pred)?, vec![child_upper]);
    assert_eq!(expr_ref_cols(&child_meta, child_lower_pred)?, vec![child_lower]);

    let hit = run(
      &mut session,
      r#"SELECT id FROM part_expr WHERE lower("C") = 'upper_val'"#,
    )
    .await?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");

    let miss = run(
      &mut session,
      "SELECT id FROM part_expr WHERE lower(c) = 'upper_val'",
    )
    .await?;
    assert!(miss.row_li.is_empty());

    // In-transaction GIN creation on swapped-column partition projects exact column.
    run(&mut session, "BEGIN").await?;
    run(
      &mut session,
      r#"CREATE INDEX p_gin_upper ON part_expr USING gin (to_tsvector('simple', "C"))"#,
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO part_expr VALUES (2, 'needle', 'haystack')",
    )
    .await?;
    run(&mut session, "COMMIT").await?;

    let gin_hit = run(
      &mut session,
      r#"SELECT id FROM part_expr WHERE to_tsvector('simple', "C") @@ to_tsquery('simple', 'needle')"#,
    )
    .await?;
    assert_eq!(gin_hit.row_li.len(), 1);
    assert_eq!(cell(&gin_hit, 0, 0), "2");

    let gin_miss = run(
      &mut session,
      r#"SELECT id FROM part_expr WHERE to_tsvector('simple', "C") @@ to_tsquery('simple', 'haystack')"#,
    )
    .await?;
    assert!(gin_miss.row_li.is_empty());
    Ok(())
  }))
}

#[test]
fn st1_30_index_create_drop_reindex_cluster_comment_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE idx_iso (id int PRIMARY KEY, "C" int, c int)"#,
    )
    .await?;
    run(&mut session, r#"CREATE INDEX "Idx" ON idx_iso ("C")"#).await?;
    run(&mut session, "CREATE INDEX idx ON idx_iso (c)").await?;

    assert_eq!(
      run_err(&mut session, r#"CREATE INDEX IDX ON idx_iso ("C")"#)
        .await?
        .sqlstate,
      "42P07"
    );
    run(
      &mut session,
      r#"CREATE INDEX IF NOT EXISTS IDX ON idx_iso ("C")"#,
    )
    .await?;

    let meta = dir_meta(&engine, org, db, "idx_iso").ok_or("missing idx_iso")?;
    assert!(find_index(&meta, "Idx").is_some());
    assert!(find_index(&meta, "idx").is_some());

    for sql in [
      r#"REINDEX INDEX "Idx""#,
      "REINDEX INDEX idx",
      "REINDEX INDEX IDX",
      r#"CLUSTER idx_iso USING "Idx""#,
      "CLUSTER idx_iso USING IDX",
      r#"COMMENT ON INDEX "Idx" IS 'upper'"#,
      "COMMENT ON INDEX IDX IS 'lower'",
      r#"COMMENT ON COLUMN idx_iso."C" IS 'upper_col'"#,
      "COMMENT ON COLUMN idx_iso.C IS 'lower_col'",
    ] {
      run(&mut session, sql).await?;
    }

    // Missing lowercase sibling must not match quoted "Idx" / "C".
    run(
      &mut session,
      r#"CREATE TABLE only_upper_idx (id int PRIMARY KEY, "C" int)"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE INDEX "OnlyUpperIdx" ON only_upper_idx ("C")"#,
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "REINDEX INDEX onlyupperidx")
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(&mut session, "CLUSTER only_upper_idx USING onlyupperidx")
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(&mut session, "COMMENT ON INDEX onlyupperidx IS 'x'")
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(&mut session, "COMMENT ON COLUMN only_upper_idx.c IS 'x'")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(&mut session, "DROP INDEX onlyupperidx")
        .await?
        .sqlstate,
      "42P01"
    );

    // Dropping "Idx" leaves idx intact, then unquoted IDX folds to idx and drops it.
    run(&mut session, r#"DROP INDEX "Idx""#).await?;
    let after_upper_drop = dir_meta(&engine, org, db, "idx_iso").ok_or("missing idx_iso")?;
    assert!(find_index(&after_upper_drop, "Idx").is_none());
    assert!(find_index(&after_upper_drop, "idx").is_some());
    run(&mut session, "DROP INDEX IDX").await?;
    let after_lower_drop = dir_meta(&engine, org, db, "idx_iso").ok_or("missing idx_iso")?;
    assert!(find_index(&after_lower_drop, "idx").is_none());

    // Partitioned index drop isolates "PIdx" vs pidx across parent and child.
    run(
      &mut session,
      "CREATE TABLE pidx_p (id int, x int) PARTITION BY RANGE (id)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pidx_c1 PARTITION OF pidx_p FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(&mut session, r#"CREATE INDEX "PIdx" ON pidx_p (x)"#).await?;
    run(&mut session, "CREATE INDEX pidx ON pidx_p (x)").await?;
    run(&mut session, r#"DROP INDEX "PIdx""#).await?;

    let p_meta = dir_meta(&engine, org, db, "pidx_p").ok_or("missing pidx_p")?;
    let c_meta = dir_meta(&engine, org, db, "pidx_c1").ok_or("missing pidx_c1")?;
    assert!(find_index(&p_meta, "PIdx").is_none());
    assert!(find_index(&c_meta, "PIdx").is_none());
    assert!(find_index(&p_meta, "pidx").is_some());
    assert!(find_index(&c_meta, "pidx").is_some());
    Ok(())
  }))
}

#[test]
fn st1_30_policy_create_replace_drop_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pol_iso (id int PRIMARY KEY, tag text)",
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE pol_iso ENABLE ROW LEVEL SECURITY",
    )
    .await?;

    run(
      &mut session,
      r#"CREATE POLICY "P" ON pol_iso FOR SELECT USING (tag = 'upper')"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE POLICY p ON pol_iso FOR SELECT USING (tag = 'lower')",
    )
    .await?;

    assert_eq!(
      run_err(
        &mut session,
        "CREATE POLICY P ON pol_iso FOR SELECT USING (tag = 'dup')",
      )
      .await?
      .sqlstate,
      "42710"
    );

    run(
      &mut session,
      r#"CREATE OR REPLACE POLICY "P" ON pol_iso FOR SELECT USING (tag = 'upper2')"#,
    )
    .await?;

    let policy_li = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org, db, "pol_iso")
        .ok_or("missing pol_iso")?
        .policy_li
        .clone()
    };
    assert_eq!(policy_li.len(), 2);
    assert!(
      policy_li
        .iter()
        .any(|pol| pol.name.as_str() == "P" && pol.using_expr.as_deref() == Some("tag = 'upper2'"))
    );
    assert!(
      policy_li
        .iter()
        .any(|pol| pol.name.as_str() == "p" && pol.using_expr.as_deref() == Some("tag = 'lower'"))
    );
    let policies = run(
      &mut session,
      "SELECT policyname FROM pg_policies WHERE tablename = 'pol_iso' ORDER BY policyname",
    )
    .await?;
    assert_eq!(policies.row_li.len(), 2);
    assert_eq!(cell(&policies, 0, 0), "P");
    assert_eq!(cell(&policies, 1, 0), "p");

    // Dropping "P" removes only "P", keeping p intact.
    run(&mut session, r#"DROP POLICY "P" ON pol_iso"#).await?;
    let remaining: Vec<String> = {
      let dir = engine.probe().dir.borrow();
      let embed = dir.table(org, db, "pol_iso").ok_or("missing pol_iso")?;
      embed
        .policy_li
        .iter()
        .map(|pol| pol.name.to_string())
        .collect()
    };
    assert_eq!(remaining, vec![String::from("p")]);
    let after_drop = run(
      &mut session,
      "SELECT policyname FROM pg_policies WHERE tablename = 'pol_iso' ORDER BY policyname",
    )
    .await?;
    assert_eq!(after_drop.row_li.len(), 1);
    assert_eq!(cell(&after_drop, 0, 0), "p");

    assert_eq!(
      run_err(&mut session, r#"DROP POLICY "P" ON pol_iso"#)
        .await?
        .sqlstate,
      "42704"
    );
    run(&mut session, r#"DROP POLICY IF EXISTS "P" ON pol_iso"#).await?;
    let still_p = run(
      &mut session,
      "SELECT count(*) FROM pg_policies WHERE tablename = 'pol_iso'",
    )
    .await?;
    assert_eq!(cell(&still_p, 0, 0), "1");

    // Unquoted P folds to lowercase p and drops it cleanly.
    run(&mut session, "DROP POLICY P ON pol_iso").await?;
    let after_all = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org, db, "pol_iso")
        .ok_or("missing pol_iso")?
        .policy_li
        .len()
    };
    assert_eq!(after_all, 0);
    let empty = run(
      &mut session,
      "SELECT count(*) FROM pg_policies WHERE tablename = 'pol_iso'",
    )
    .await?;
    assert_eq!(cell(&empty, 0, 0), "0");
    Ok(())
  }))
}

#[test]
fn st1_30_trigger_create_alter_drop_case_siblings() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE trg_iso (id int PRIMARY KEY, "C" int, c int)"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE FUNCTION trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .await?;

    run(
      &mut session,
      r#"CREATE TRIGGER "T" BEFORE UPDATE OF "C" ON trg_iso FOR EACH ROW EXECUTE FUNCTION trg_fn()"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TRIGGER t BEFORE UPDATE OF c ON trg_iso FOR EACH ROW EXECUTE FUNCTION trg_fn()",
    )
    .await?;

    assert_eq!(
      run_err(
        &mut session,
        "CREATE TRIGGER T BEFORE INSERT ON trg_iso FOR EACH ROW EXECUTE FUNCTION trg_fn()",
      )
      .await?
      .sqlstate,
      "42710"
    );

    // Missing case-sibling column in UPDATE OF list must fail with 42703.
    run(
      &mut session,
      r#"CREATE TABLE trg_upper_only (id int PRIMARY KEY, "C" int)"#,
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "CREATE TRIGGER bad_u BEFORE UPDATE OF c ON trg_upper_only FOR EACH ROW EXECUTE FUNCTION trg_fn()",
      )
      .await?
      .sqlstate,
      "42703"
    );

    let meta = dir_meta(&engine, org, db, "trg_iso")
      .ok_or("missing trg_iso")?;
    let tid = meta.table_id.get();
    let upper_cid = live_col(&meta, "C").ok_or("missing C")?.col_id;
    let lower_cid = live_col(&meta, "c").ok_or("missing c")?.col_id;

    {
      let set = engine.tier2.trigger_set(tid).ok_or("missing trigger_set")?;
      let li = set.trigger_li();
      assert_eq!(li.len(), 2);
      let upper_t = li
        .iter()
        .find(|item| item.name.as_str() == "T")
        .ok_or("missing T")?;
      let lower_t = li
        .iter()
        .find(|item| item.name.as_str() == "t")
        .ok_or("missing t")?;
      assert_eq!(upper_t.update_col_li, vec![upper_cid]);
      assert_eq!(lower_t.update_col_li, vec![lower_cid]);
    }

    // DISABLE TRIGGER "T" only affects "T", leaving t active.
    run(&mut session, r#"ALTER TABLE trg_iso DISABLE TRIGGER "T""#).await?;
    {
      let set = engine.tier2.trigger_set(tid).ok_or("missing trigger_set")?;
      let li = set.trigger_li();
      assert_eq!(
        li.iter()
          .find(|item| item.name.as_str() == "T")
          .map(|item| item.enable),
        Some(TriggerEnable::Disabled)
      );
      assert_eq!(
        li.iter()
          .find(|item| item.name.as_str() == "t")
          .map(|item| item.enable),
        Some(TriggerEnable::Origin)
      );
    }

    // Rename lowercase t -> t2; "T" stays intact and colliding rename is rejected.
    run(&mut session, "ALTER TRIGGER T ON trg_iso RENAME TO t2").await?;
    assert_eq!(
      run_err(&mut session, r#"ALTER TRIGGER "T" ON trg_iso RENAME TO t2"#)
        .await?
        .sqlstate,
      "42710"
    );

    // Drop "T" leaves t2 intact, then unquoted T2 folds to t2 and drops it.
    run(&mut session, r#"DROP TRIGGER "T" ON trg_iso"#).await?;
    {
      let set = engine.tier2.trigger_set(tid).ok_or("missing trigger_set")?;
      let names: Vec<&str> = set
        .trigger_li()
        .iter()
        .map(|item| item.name.as_str())
        .collect();
      assert_eq!(names, vec!["t2"]);
    }
    assert_eq!(
      run_err(&mut session, r#"DROP TRIGGER "T" ON trg_iso"#)
        .await?
        .sqlstate,
      "42704"
    );
    run(&mut session, "DROP TRIGGER T2 ON trg_iso").await?;
    assert!(!engine.tier2.has_trigger(tid));
    Ok(())
  }))
}

#[test]
fn st1_30_ddl_fk_missing_case_sibling_and_preflight_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;

    // Reject missing case siblings before publishing the referencing table.
    for sql in [
      r#"CREATE TABLE "RefT" (id int PRIMARY KEY)"#,
      "CREATE TABLE reft_low (id int PRIMARY KEY)",
      r#"CREATE SCHEMA "RefS""#,
      r#"CREATE TABLE "RefS".t (id int PRIMARY KEY)"#,
      "CREATE SCHEMA refs",
      r#"CREATE TABLE refs."T" (id int PRIMARY KEY)"#,
    ] {
      run(&mut session, sql).await?;
    }
    for target in ["reft", r#""Reft_Low""#, "refs.t", r#""RefS"."T""#] {
      let sql =
        format!("CREATE TABLE fk_missing (id int PRIMARY KEY, p int REFERENCES {target}(id))");
      assert_eq!(
        run_err(&mut session, &sql).await?.sqlstate,
        "42P01",
        "{sql}"
      );
      assert!(dir_meta(&engine, org, db, "fk_missing").is_none());
    }

    // PL/pgSQL DO preflight keeps "PreT" and pret distinct and rejects missing case-sibling DROP.
    run(
      &mut session,
      r#"DO $$ BEGIN CREATE TABLE "PreT"(id int); CREATE TABLE pret(id int); END $$"#,
    )
    .await?;
    assert!(dir_meta(&engine, org, db, "PreT").is_some());
    assert!(dir_meta(&engine, org, db, "pret").is_some());
    assert_eq!(
      run_err(
        &mut session,
        r#"DO $$ BEGIN CREATE TABLE "PreD"(id int); DROP TABLE pred; END $$"#,
      )
      .await?
      .sqlstate,
      "42P01"
    );

    // Unqualified CREATE FUNCTION resolves mixed-case search_path schema without lowercasing.
    run(&mut session, r#"CREATE SCHEMA "MySchema""#).await?;
    run(&mut session, r#"SET search_path = "MySchema""#).await?;
    run(
      &mut session,
      "CREATE FUNCTION f_mixed(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 1 $$",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "CREATE FUNCTION f_mixed(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 1 $$",
      )
      .await?
      .sqlstate,
      "42723"
    );
    run(
      &mut session,
      "CREATE OR REPLACE FUNCTION f_mixed(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 2 $$",
    )
    .await?;
    Ok(())
  }))
}
