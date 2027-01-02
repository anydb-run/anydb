//! ST1_31: exact normalized identifier matching in `tier2` (policies,
//! triggers, SQL/PLpgSQL routines, GIN/HNSW drop-by-name) and `ANALYZE`
//! column targets.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
use anydb_exec::stats_key;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
  support::{self, MockEngine, MockSession, SimEngine},
};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn seed_node_a() -> Result<
  (
    AnyDbConfig,
    Rc<MockEngine>,
    MockSession,
    anydb_spi_tenant::SessionIdentity,
    OrgId,
    DatabaseId,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg)?);
  let (org, database, role) = engine
    .seed("st131", "st131_db", "alice", TimeoutCeiling::default())
    .await?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .map_err(|err| format!("auth lookup failed: {err:?}"))?
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  Ok((cfg, engine, session, auth, org_id, db_id))
}

#[test]
fn st1_31_policy_case_siblings_cold_reload_move_and_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cfg, node_a, mut sess_a, auth, org_id, db_id) = seed_node_a().await?;
    run(&mut sess_a, "CREATE SCHEMA s2").await?;
    run(
      &mut sess_a,
      "CREATE TABLE pol_persist (id int PRIMARY KEY, tag text)",
    )
    .await?;
    run(
      &mut sess_a,
      "ALTER TABLE pol_persist ENABLE ROW LEVEL SECURITY",
    )
    .await?;
    run(
      &mut sess_a,
      r#"CREATE POLICY "P" ON pol_persist FOR SELECT USING (tag = 'upper')"#,
    )
    .await?;
    run(
      &mut sess_a,
      "CREATE POLICY p ON pol_persist FOR SELECT USING (tag = 'lower')",
    )
    .await?;

    // Cold-reload on a second core sharing the cluster, then move table to s2.
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    node_b.mark_db_stale(org_id, db_id, 0, None);
    node_b
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());

    let reloaded = run(
      &mut sess_b,
      "SELECT policyname FROM pg_policies WHERE tablename = 'pol_persist' ORDER BY policyname",
    )
    .await?;
    assert_eq!(reloaded.row_li.len(), 2);
    assert_eq!(cell(&reloaded, 0, 0), "P");
    assert_eq!(cell(&reloaded, 1, 0), "p");

    run(&mut sess_b, "ALTER TABLE pol_persist SET SCHEMA s2").await?;

    // Cold-reload again on a third core to verify both policy rows moved to s2.
    let node_c = Rc::new(node_a.clone_core(&cfg)?);
    node_c.mark_db_stale(org_id, db_id, 0, None);
    node_c
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_c = EmbedSqlSession::new(Rc::clone(&node_c), auth.clone());

    let moved = run(
      &mut sess_c,
      "SELECT schemaname, policyname FROM pg_policies WHERE tablename = 'pol_persist' ORDER BY policyname",
    )
    .await?;
    assert_eq!(moved.row_li.len(), 2);
    assert_eq!(cell(&moved, 0, 0), "s2");
    assert_eq!(cell(&moved, 0, 1), "P");
    assert_eq!(cell(&moved, 1, 0), "s2");
    assert_eq!(cell(&moved, 1, 1), "p");

    // Dropping "P" removes only the exact-case policy; "p" survives a cold reload.
    run(&mut sess_c, r#"DROP POLICY "P" ON s2.pol_persist"#).await?;
    assert_eq!(
      run_err(&mut sess_c, r#"DROP POLICY "P" ON s2.pol_persist"#)
        .await?
        .sqlstate,
      "42704"
    );
    let node_d = Rc::new(node_a.clone_core(&cfg)?);
    node_d.mark_db_stale(org_id, db_id, 0, None);
    node_d
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_d = EmbedSqlSession::new(Rc::clone(&node_d), auth.clone());
    let after_drop = run(
      &mut sess_d,
      "SELECT schemaname, policyname FROM pg_policies WHERE tablename = 'pol_persist' ORDER BY policyname",
    )
    .await?;
    assert_eq!(after_drop.row_li.len(), 1);
    assert_eq!(cell(&after_drop, 0, 0), "s2");
    assert_eq!(cell(&after_drop, 0, 1), "p");

    run(&mut sess_d, "DROP TABLE s2.pol_persist").await?;
    let gone = run(
      &mut sess_d,
      "SELECT count(*) FROM pg_policies WHERE tablename = 'pol_persist'",
    )
    .await?;
    assert_eq!(cell(&gone, 0, 0), "0");

    // Schema-level lazy refresh preserves case-sibling policies "P" vs p.
    run(
      &mut sess_a,
      "CREATE TABLE pol_lazy (id int PRIMARY KEY, tag text)",
    )
    .await?;
    run(&mut sess_a, "ALTER TABLE pol_lazy ENABLE ROW LEVEL SECURITY").await?;
    let node_lazy = Rc::new(node_a.clone_core(&cfg)?);
    node_lazy.mark_db_stale(org_id, db_id, 0, None);
    node_lazy
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;

    run(
      &mut sess_a,
      r#"CREATE POLICY "P" ON pol_lazy FOR SELECT USING (tag = 'upper')"#,
    )
    .await?;
    run(
      &mut sess_a,
      "CREATE POLICY p ON pol_lazy FOR SELECT USING (tag = 'lower')",
    )
    .await?;
    let pol_lazy_tid = dir_meta(&node_a, org_id, db_id, "pol_lazy")
      .ok_or("missing pol_lazy")?
      .table_id
      .get();
    node_lazy.apply_invalidation(CatalogInvalidation::Table {
      org_id: org_id.get(),
      db_id: db_id.get(),
      schema_id: DEFAULT_SCHEMA_ID.get(),
      table_id: pol_lazy_tid,
      new_epoch: node_a.db_epoch(org_id, db_id),
    });
    node_lazy.apply_invalidation(CatalogInvalidation::schema(
      org_id.get(),
      db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
    ));
    assert!(
      node_lazy
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await?
    );

    let mut sess_lazy = EmbedSqlSession::new(Rc::clone(&node_lazy), auth);
    run(&mut sess_lazy, "ALTER TABLE pol_lazy SET SCHEMA s2").await?;
    let lazy_moved = run(
      &mut sess_lazy,
      "SELECT schemaname, policyname FROM pg_policies WHERE tablename = 'pol_lazy' ORDER BY policyname",
    )
    .await?;
    assert_eq!(lazy_moved.row_li.len(), 2);
    assert_eq!(cell(&lazy_moved, 0, 0), "s2");
    assert_eq!(cell(&lazy_moved, 0, 1), "P");
    assert_eq!(cell(&lazy_moved, 1, 0), "s2");
    assert_eq!(cell(&lazy_moved, 1, 1), "p");
    Ok(())
  }))
}

#[test]
fn st1_31_trigger_mixed_case_fn_resolution_and_enable_disable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, r#"CREATE SCHEMA "MyTrigSchema""#).await?;
    run(
      &mut session,
      r#"CREATE FUNCTION "MyTrigSchema"."MyTrigFn"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 100; RETURN NEW; END $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE FUNCTION public."MyTrigFn"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1000; RETURN NEW; END $$"#,
    )
    .await?;
    run(&mut session, "CREATE TABLE trg_res (id int PRIMARY KEY, v int)").await?;

    // Qualified and search_path resolution match exact mixed-case schema and function names.
    run(
      &mut session,
      r#"CREATE TRIGGER "T" BEFORE INSERT ON trg_res FOR EACH ROW EXECUTE FUNCTION "MyTrigSchema"."MyTrigFn"()"#,
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        r#"CREATE TRIGGER bad1 BEFORE INSERT ON trg_res FOR EACH ROW EXECUTE FUNCTION "MyTrigSchema".mytrigfn()"#,
      )
      .await?
      .sqlstate,
      "42883"
    );
    assert_eq!(
      run_err(
        &mut session,
        "CREATE TRIGGER bad2 BEFORE INSERT ON trg_res FOR EACH ROW EXECUTE FUNCTION MyTrigSchema.MyTrigFn()",
      )
      .await?
      .sqlstate,
      "3F000"
    );
    assert_eq!(
      run_err(
        &mut session,
        r#"CREATE TRIGGER bad3 BEFORE INSERT ON trg_res FOR EACH ROW EXECUTE FUNCTION "MyTrigSchema".MyTrigFn()"#,
      )
      .await?
      .sqlstate,
      "42883"
    );

    run(&mut session, r#"SET search_path = "MyTrigSchema""#).await?;
    run(
      &mut session,
      r#"CREATE TRIGGER t_unqual BEFORE UPDATE ON public.trg_res FOR EACH ROW EXECUTE FUNCTION "MyTrigFn"()"#,
    )
    .await?;
    run(&mut session, "RESET search_path").await?;

    // DML execution resolves and invokes mixed-case "MyTrigSchema"."MyTrigFn"().
    run(&mut session, "INSERT INTO trg_res VALUES (1, 5)").await?;
    let ins_out = run(&mut session, "SELECT v FROM trg_res WHERE id = 1").await?;
    assert_eq!(cell(&ins_out, 0, 0), "105");
    run(&mut session, "UPDATE trg_res SET v = 20 WHERE id = 1").await?;
    let upd_out = run(&mut session, "SELECT v FROM trg_res WHERE id = 1").await?;
    assert_eq!(cell(&upd_out, 0, 0), "120");

    let tid = dir_meta(&engine, org, db, "trg_res")
      .ok_or("missing trg_res")?
      .table_id
      .get();
    let set = engine.tier2.trigger_set(tid).ok_or("missing trigger_set")?;
    assert_eq!(set.trigger_li().len(), 2);
    for meta in set.trigger_li() {
      assert_eq!(meta.function.as_str(), "MyTrigSchema.MyTrigFn");
    }

    // Firing behavior with case-sibling triggers "T" vs t and ENABLE/DISABLE.
    run(&mut session, "CREATE TABLE audit_t (tag text)").await?;
    run(&mut session, "CREATE TABLE trg_fire (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE FUNCTION trg_upper_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_t VALUES ('U'); RETURN NEW; END $$",
    )
    .await?;
    run(
      &mut session,
      "CREATE FUNCTION trg_lower_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_t VALUES ('L'); RETURN NEW; END $$",
    )
    .await?;
    run(
      &mut session,
      r#"CREATE TRIGGER "T" AFTER INSERT ON trg_fire FOR EACH ROW EXECUTE FUNCTION trg_upper_fn()"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE TRIGGER t AFTER INSERT ON trg_fire FOR EACH ROW EXECUTE FUNCTION trg_lower_fn()",
    )
    .await?;

    run(&mut session, r#"ALTER TABLE trg_fire DISABLE TRIGGER "T""#).await?;
    run(&mut session, "INSERT INTO trg_fire VALUES (1)").await?;
    let rows = run(&mut session, "SELECT tag FROM audit_t ORDER BY tag").await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "L");

    run(&mut session, r#"ALTER TABLE trg_fire ENABLE TRIGGER "T""#).await?;
    run(&mut session, "ALTER TABLE trg_fire DISABLE TRIGGER t").await?;
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE trg_fire DISABLE TRIGGER "Missing""#)
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(&mut session, r#"DROP TRIGGER "Missing" ON trg_fire"#)
        .await?
        .sqlstate,
      "42704"
    );
    run(&mut session, "INSERT INTO trg_fire VALUES (2)").await?;
    let rows2 = run(&mut session, "SELECT tag FROM audit_t ORDER BY tag").await?;
    assert_eq!(rows2.row_li.len(), 2);
    assert_eq!(cell(&rows2, 0, 0), "L");
    assert_eq!(cell(&rows2, 1, 0), "U");

    // Direct Tier2State::drop_trigger isolates "T" vs t.
    let fire_tid = dir_meta(&engine, org, db, "trg_fire")
      .ok_or("missing trg_fire")?
      .table_id
      .get();
    assert!(engine.tier2.drop_trigger(fire_tid, "T"));
    let left = engine
      .tier2
      .trigger_set(fire_tid)
      .ok_or("missing trg_fire set")?;
    assert_eq!(left.trigger_li().len(), 1);
    assert_eq!(left.trigger_li()[0].name.as_str(), "t");
    Ok(())
  }))
}

#[test]
fn st1_31_mixed_case_sql_and_plpgsql_routines() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, r#"CREATE SCHEMA "FnS""#).await?;

    run(
      &mut session,
      r#"CREATE FUNCTION "FnS"."SqlFn"(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 10 $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE FUNCTION "FnS".sqlfn(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 20 $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE PROCEDURE "FnS"."PlProc"(INOUT x int) LANGUAGE plpgsql AS $$ BEGIN x := x + 100; END $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE PROCEDURE "FnS".plproc(INOUT x int) LANGUAGE plpgsql AS $$ BEGIN x := x + 200; END $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE PROCEDURE "FnS"."CheckSql"(a int, INOUT out_v int) LANGUAGE plpgsql AS $$
         DECLARE v1 int; v2 int;
         BEGIN
           SELECT "FnS"."SqlFn"(a) INTO v1;
           SELECT "FnS".sqlfn(a) INTO v2;
           out_v := v1 * 100 + v2;
         END $$"#,
    )
    .await?;

    // Top-level SELECT and CALL isolate mixed-case schema and routine names.
    let s1 = run(&mut session, r#"SELECT "FnS"."SqlFn"(5)"#).await?;
    assert_eq!(cell(&s1, 0, 0), "15");
    let s2 = run(&mut session, r#"SELECT "FnS".sqlfn(5)"#).await?;
    assert_eq!(cell(&s2, 0, 0), "25");
    let c1 = run(&mut session, r#"CALL "FnS"."PlProc"(1)"#).await?;
    assert_eq!(cell(&c1, 0, 0), "101");
    let c2 = run(&mut session, r#"CALL "FnS".plproc(1)"#).await?;
    assert_eq!(cell(&c2, 0, 0), "201");
    let c3 = run(&mut session, r#"CALL "FnS"."CheckSql"(5, 0)"#).await?;
    assert_eq!(cell(&c3, 0, 0), "1525");

    // Unqualified SELECT and CALL honor mixed-case search_path without folding.
    run(&mut session, r#"SET search_path = "FnS""#).await?;
    let s3 = run(&mut session, r#"SELECT "SqlFn"(5)"#).await?;
    assert_eq!(cell(&s3, 0, 0), "15");
    let s4 = run(&mut session, "SELECT sqlfn(5)").await?;
    assert_eq!(cell(&s4, 0, 0), "25");
    let c4 = run(&mut session, r#"CALL "PlProc"(2)"#).await?;
    assert_eq!(cell(&c4, 0, 0), "102");
    let c5 = run(&mut session, "CALL plproc(2)").await?;
    assert_eq!(cell(&c5, 0, 0), "202");
    run(&mut session, "RESET search_path").await?;

    run(
      &mut session,
      r#"CREATE FUNCTION "FnS"."OnlyUpper"(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 1 $$"#,
    )
    .await?;
    assert!(
      run_err(&mut session, r#"SELECT "FnS".onlyupper(5)"#)
        .await
        .is_ok()
    );
    assert!(
      run_err(&mut session, "SELECT fns.\"OnlyUpper\"(5)")
        .await
        .is_ok()
    );

    // Dropping "SqlFn" or "PlProc" leaves lowercase sibling intact.
    run(&mut session, r#"DROP FUNCTION "FnS"."SqlFn"(int)"#).await?;
    assert_eq!(
      run_err(&mut session, r#"DROP FUNCTION "FnS"."SqlFn"(int)"#)
        .await?
        .sqlstate,
      "42883"
    );
    run(&mut session, r#"DROP FUNCTION "FnS".sqlfn(int)"#).await?;

    run(&mut session, r#"DROP PROCEDURE "FnS"."PlProc"(int)"#).await?;
    assert_eq!(
      run_err(&mut session, r#"CALL "FnS"."PlProc"(1)"#)
        .await?
        .sqlstate,
      "42883"
    );
    let c6 = run(&mut session, r#"CALL "FnS".plproc(3)"#).await?;
    assert_eq!(cell(&c6, 0, 0), "203");
    run(&mut session, r#"DROP PROCEDURE "FnS".plproc(int)"#).await?;

    // Cross-schema sibling isolation: dropping "FnS"."CrossFn" keeps public."CrossFn".
    run(
      &mut session,
      r#"CREATE FUNCTION "FnS"."CrossFn"(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 1 $$"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE FUNCTION public."CrossFn"(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 500 $$"#,
    )
    .await?;
    assert_eq!(
      cell(&run(&mut session, r#"SELECT "FnS"."CrossFn"(5)"#).await?, 0, 0),
      "6"
    );
    assert_eq!(
      cell(&run(&mut session, r#"SELECT public."CrossFn"(5)"#).await?, 0, 0),
      "505"
    );
    run(&mut session, r#"DROP FUNCTION "FnS"."CrossFn"(int)"#).await?;
    assert_eq!(
      run_err(&mut session, r#"SELECT "FnS"."CrossFn"(5)"#)
        .await?
        .sqlstate,
      "42883"
    );
    assert_eq!(
      cell(&run(&mut session, r#"SELECT public."CrossFn"(5)"#).await?, 0, 0),
      "505"
    );
    run(&mut session, r#"DROP FUNCTION public."CrossFn"(int)"#).await?;

    // RETURNS TABLE preserves quoted column casing.
    run(
      &mut session,
      r#"CREATE FUNCTION tbl_ret_fn() RETURNS TABLE ("UpperCol" int, lowercol text) LANGUAGE sql AS $$ SELECT 1, 'a' $$"#,
    )
    .await?;
    let routine = engine
      .tier2
      .sql_function_li(org, db)
      .into_iter()
      .find(|r| r.name == "tbl_ret_fn")
      .ok_or("missing tbl_ret_fn")?;
    assert_eq!(
      routine.out_col_li,
      vec![
        (String::from("UpperCol"), SqlType::Int4),
        (String::from("lowercol"), SqlType::Text),
      ]
    );
    Ok(())
  }))
}

#[test]
fn st1_31_alter_table_drop_column_cleans_gin_hnsw_and_analyze_exact_col() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;

    // ALTER TABLE DROP COLUMN isolates "GinIdx" vs ginidx.
    run(
      &mut session,
      r#"CREATE TABLE gin_alt (id int PRIMARY KEY, "Body" text, body text)"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE INDEX "GinIdx" ON gin_alt USING gin (to_tsvector('simple', "Body"))"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX ginidx ON gin_alt USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO gin_alt VALUES (1, 'alpha', 'beta')",
    )
    .await?;
    let gin_tid = dir_meta(&engine, org, db, "gin_alt")
      .ok_or("missing gin_alt")?
      .table_id
      .get();

    run(&mut session, r#"ALTER TABLE gin_alt DROP COLUMN "Body""#).await?;
    assert!(engine.tier2.has_gin(gin_tid));
    let hit = run(
      &mut session,
      "SELECT id FROM gin_alt WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'beta')",
    )
    .await?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");

    run(&mut session, "ALTER TABLE gin_alt DROP COLUMN body").await?;
    assert!(!engine.tier2.has_gin(gin_tid));

    // ALTER TABLE DROP COLUMN isolates "HnswIdx" vs hnswidx.
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      r#"CREATE TABLE hnsw_alt (id int PRIMARY KEY, "Vec" vector(2), vec vector(2))"#,
    )
    .await?;
    run(
      &mut session,
      r#"CREATE INDEX "HnswIdx" ON hnsw_alt USING hnsw ("Vec" vector_l2_ops)"#,
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX hnswidx ON hnsw_alt USING hnsw (vec vector_l2_ops)",
    )
    .await?;
    let hnsw_tid = dir_meta(&engine, org, db, "hnsw_alt")
      .ok_or("missing hnsw_alt")?
      .table_id
      .get();

    run(&mut session, r#"ALTER TABLE hnsw_alt DROP COLUMN "Vec""#).await?;
    assert!(engine.tier2.has_hnsw(hnsw_tid));
    run(&mut session, "ALTER TABLE hnsw_alt DROP COLUMN vec").await?;
    assert!(!engine.tier2.has_hnsw(hnsw_tid));

    // ANALYZE with explicit column list matches exact normalized column names.
    run(
      &mut session,
      r#"CREATE TABLE ana_sib (id int PRIMARY KEY, "C" int, c text)"#,
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO ana_sib VALUES (1, 10, 'a'), (2, 20, 'b')",
    )
    .await?;
    run(&mut session, r#"ANALYZE ana_sib("C")"#).await?;
    let ana_meta = dir_meta(&engine, org, db, "ana_sib").ok_or("missing ana_sib")?;
    let upper_cid = ana_meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str() == "C")
      .map(|col| col.col_id)
      .ok_or("missing C")?;
    let lower_cid = ana_meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str() == "c")
      .map(|col| col.col_id)
      .ok_or("missing c")?;
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    assert!(
      txn
        .get(&stats_key(
          org,
          db,
          ana_meta.phys_table_id,
          i64::from(upper_cid.get())
        ))
        .await?
        .is_some()
    );
    assert!(
      txn
        .get(&stats_key(
          org,
          db,
          ana_meta.phys_table_id,
          i64::from(lower_cid.get())
        ))
        .await?
        .is_none()
    );
    let _ = txn.rollback().await;

    run(
      &mut session,
      r#"CREATE TABLE ana_upper (id int PRIMARY KEY, "C" int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO ana_upper VALUES (1, 10)").await?;
    assert_eq!(
      run_err(&mut session, "ANALYZE ana_upper(c)")
        .await?
        .sqlstate,
      "42703"
    );
    run(&mut session, r#"ANALYZE ana_upper("C")"#).await?;
    Ok(())
  }))
}
