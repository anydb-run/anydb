//! GV1_39 regression tests for Tier-2 secondary indexes and `public`-schema
//! table lookup fast-path across multi-tenant/multi-database workloads.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, EmbedSqlSession, auth::try_session_identity};
use anydb_spi_tenant::{CapMask, TenantMeta};
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

#[path = "support/pl_sql.rs"]
mod pl_sql;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

struct TenantHandle {
  org: OrgId,
  db: DatabaseId,
  org_meta: TenantMeta,
  db_meta: DatabaseMeta,
  sess: support::MockSession,
}

async fn open_tenants(
  engine: &Rc<support::MockEngine>,
  prefix: &str,
  count: usize,
) -> Result<Vec<TenantHandle>, Box<dyn Error>> {
  let mut out = Vec::with_capacity(count);
  for i in 0..count {
    let org_name = format!("{prefix}_org_{i}");
    let db_name = format!("{prefix}_db_{i}");
    let role_name = format!("{prefix}_role_{i}");
    let (org_meta, db_meta, role) = engine
      .seed(&org_name, &db_name, &role_name, TimeoutCeiling::default())
      .await?;
    let org = OrgId::new(org_meta.tenant_id);
    let db = db_meta.db_id;
    let auth = try_session_identity(&org_meta, &db_meta, &role)?;
    let sess = EmbedSqlSession::new(Rc::clone(engine), auth);
    out.push(TenantHandle {
      org,
      db,
      org_meta,
      db_meta,
      sess,
    });
  }
  Ok(out)
}

fn table_id_of(
  engine: &support::MockEngine,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<u64, Box<dyn Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, name)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| format!("missing table {name}").into())
}

#[test]
fn gv1_39_multi_tenant_routine_overload_and_eviction() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_fn", 12).await?;

    for (idx, t) in tenants.iter_mut().enumerate() {
      let bias = (idx as i32) * 100;
      let setup = format!(
        "CREATE SCHEMA s1; \
         CREATE FUNCTION calc(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN x + {bias}; END $$; \
         CREATE FUNCTION calc(t text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN t || '_t{idx}'; END $$; \
         CREATE FUNCTION sql_calc(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + {bias} $$; \
         CREATE FUNCTION sql_calc(x int, y int) RETURNS int LANGUAGE sql AS $$ SELECT x + y + {bias} $$; \
         CREATE FUNCTION s1.calc(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN x * 10 + {bias}; END $$; \
         CREATE FUNCTION noise_0(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 1 $$; \
         CREATE FUNCTION noise_1(x int) RETURNS int LANGUAGE sql AS $$ SELECT x + 2 $$;"
      );
      exec_all(&mut t.sess, &setup).await?;
      assert_eq!(
        cell_str(&mut t.sess, "SELECT calc(5)").await?.as_deref(),
        Some(format!("{}", 5 + bias).as_str())
      );
      assert_eq!(
        cell_str(&mut t.sess, "SELECT calc('hi')").await?.as_deref(),
        Some(format!("hi_t{idx}").as_str())
      );
      assert_eq!(
        cell_str(&mut t.sess, "SELECT sql_calc(5, 7)").await?.as_deref(),
        Some(format!("{}", 12 + bias).as_str())
      );
      assert_eq!(
        cell_str(&mut t.sess, "SELECT s1.calc(3)").await?.as_deref(),
        Some(format!("{}", 30 + bias).as_str())
      );
    }

    // Evict one overload and one schema in tenant 0 while verifying neighbors stay isolated.
    exec_all(&mut tenants[0].sess, "DROP FUNCTION calc(int);").await?;
    let _ = exec_err(&mut tenants[0].sess, "SELECT calc(5)").await?;
    assert_eq!(
      cell_str(&mut tenants[0].sess, "SELECT calc('keep')").await?.as_deref(),
      Some("keep_t0")
    );

    exec_all(&mut tenants[0].sess, "DROP SCHEMA s1 CASCADE;").await?;
    let _ = exec_err(&mut tenants[0].sess, "SELECT s1.calc(3)").await?;
    assert_eq!(
      cell_str(&mut tenants[0].sess, "SELECT sql_calc(4, 6)").await?.as_deref(),
      Some("10")
    );

    engine.mark_db_stale(tenants[0].org, tenants[0].db, 0, None);
    engine
      .ensure_db_loaded(tenants[0].org, tenants[0].db, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      cell_str(&mut tenants[0].sess, "SELECT calc('reloaded')").await?.as_deref(),
      Some("reloaded_t0")
    );

    for (idx, t) in tenants.iter_mut().enumerate().skip(1) {
      let bias = (idx as i32) * 100;
      assert_eq!(
        cell_str(&mut t.sess, "SELECT calc(5)").await?.as_deref(),
        Some(format!("{}", 5 + bias).as_str())
      );
      assert_eq!(
        cell_str(&mut t.sess, "SELECT s1.calc(3)").await?.as_deref(),
        Some(format!("{}", 30 + bias).as_str())
      );
    }
    Ok(())
  }))
}

#[test]
fn gv1_39_multi_tenant_partition_rename_detach_and_evict() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_part", 10).await?;
    let mut part_ids = Vec::with_capacity(tenants.len());

    for (idx, t) in tenants.iter_mut().enumerate() {
      exec_all(
        &mut t.sess,
        "CREATE TABLE events (id int, payload text) PARTITION BY RANGE (id); \
         CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100); \
         CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200); \
         CREATE INDEX idx_events_gin ON events USING gin (to_tsvector('english', payload));",
      )
      .await?;
      exec_all(
        &mut t.sess,
        &format!(
          "INSERT INTO events VALUES (10, 'alpha tenant{idx}'), (150, 'beta tenant{idx}');"
        ),
      )
      .await?;
      let root_tid = table_id_of(&engine, t.org, t.db, "events")?;
      let p0_tid = table_id_of(&engine, t.org, t.db, "events_p0")?;
      let p1_tid = table_id_of(&engine, t.org, t.db, "events_p1")?;
      assert_eq!(
        engine
          .tier2
          .parent_of_child(t.org, t.db, TableId::new(p0_tid)),
        Some(TableId::new(root_tid))
      );
      assert_eq!(
        engine
          .tier2
          .parent_of_child(t.org, t.db, TableId::new(p1_tid)),
        Some(TableId::new(root_tid))
      );
      assert!(engine.tier2.has_gin(root_tid));
      part_ids.push((root_tid, p0_tid, p1_tid));
    }

    // Rename and detach partitions on tenant 0, verifying child->parent index maintenance.
    let (root0, p0_0, p1_0) = part_ids[0];
    exec_all(
      &mut tenants[0].sess,
      "ALTER TABLE events_p0 RENAME TO events_p0_v2;",
    )
    .await?;
    assert_eq!(
      engine
        .tier2
        .parent_of_child(tenants[0].org, tenants[0].db, TableId::new(p0_0)),
      Some(TableId::new(root0))
    );
    exec_all(
      &mut tenants[0].sess,
      "INSERT INTO events VALUES (20, 'alpha second');",
    )
    .await?;
    let hits = cell_str(
      &mut tenants[0].sess,
      "SELECT count(*) FROM events WHERE to_tsvector('english', payload) @@ to_tsquery('english', 'alpha')",
    )
    .await?;
    assert_eq!(hits.as_deref(), Some("2"));

    exec_all(&mut tenants[0].sess, "DROP TABLE events_p1;").await?;
    assert_eq!(
      engine
        .tier2
        .parent_of_child(tenants[0].org, tenants[0].db, TableId::new(p1_0)),
      None
    );
    let _ = exec_err(
      &mut tenants[0].sess,
      "INSERT INTO events VALUES (155, 'missing child');",
    )
    .await?;

    exec_all(&mut tenants[0].sess, "DROP TABLE events;").await?;
    assert!(!engine.tier2.has_gin(root0));
    assert_eq!(
      engine
        .tier2
        .parent_of_child(tenants[0].org, tenants[0].db, TableId::new(p0_0)),
      None
    );

    // Other tenants must keep their partition mappings and GIN index results intact.
    for (idx, t) in tenants.iter_mut().enumerate().skip(1) {
      let (root_tid, p0_tid, p1_tid) = part_ids[idx];
      assert!(engine.tier2.has_gin(root_tid));
      assert_eq!(
        engine
          .tier2
          .parent_of_child(t.org, t.db, TableId::new(p0_tid)),
        Some(TableId::new(root_tid))
      );
      assert_eq!(
        engine
          .tier2
          .parent_of_child(t.org, t.db, TableId::new(p1_tid)),
        Some(TableId::new(root_tid))
      );
      let cnt = cell_str(
        &mut t.sess,
        "SELECT count(*) FROM events WHERE to_tsvector('english', payload) @@ to_tsquery('english', 'alpha')",
      )
      .await?;
      assert_eq!(cnt.as_deref(), Some("1"));
    }
    Ok(())
  }))
}

#[test]
fn gv1_39_multi_tenant_rls_policy_drop_and_reload() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_rls", 10).await?;
    let mut doc_tids = Vec::with_capacity(tenants.len());
    let mut readers = Vec::with_capacity(tenants.len());

    for t in tenants.iter_mut() {
      let reader_role = engine
        .create_role(CreateRoleSpec::login(
          t.org,
          t.db,
          "reader",
          false,
          CapMask::EMPTY,
          None,
        ))
        .await?;
      let reader_auth = try_session_identity(&t.org_meta, &t.db_meta, &reader_role)?;
      exec_all(
        &mut t.sess,
        "CREATE TABLE docs (id int, tag text); \
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY; \
         CREATE POLICY p_keep ON docs FOR SELECT USING (tag = 'pub'); \
         CREATE POLICY p_drop ON docs FOR SELECT USING (tag = 'vip'); \
         CREATE INDEX idx_docs_gin ON docs USING gin (to_tsvector('simple', tag)); \
         INSERT INTO docs VALUES (1, 'pub'), (2, 'vip'), (3, 'secret'); \
         GRANT USAGE ON SCHEMA public TO reader; \
         GRANT SELECT ON TABLE public.docs TO reader;",
      )
      .await?;
      let tid = table_id_of(&engine, t.org, t.db, "docs")?;
      assert!(engine.tier2.has_gin(tid));
      doc_tids.push(tid);
      readers.push(EmbedSqlSession::new(Rc::clone(&engine), reader_auth));
    }

    exec_all(&mut tenants[0].sess, "DROP POLICY p_drop ON docs;").await?;
    assert_eq!(
      cell_str(&mut readers[0], "SELECT count(*) FROM docs;")
        .await?
        .as_deref(),
      Some("1")
    );

    engine.mark_db_stale(tenants[0].org, tenants[0].db, 0, None);
    engine
      .ensure_db_loaded(tenants[0].org, tenants[0].db, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_gin(doc_tids[0]));
    assert_eq!(
      cell_str(&mut readers[0], "SELECT count(*) FROM docs;")
        .await?
        .as_deref(),
      Some("1")
    );

    exec_all(&mut tenants[0].sess, "DROP INDEX idx_docs_gin;").await?;
    assert!(!engine.tier2.has_gin(doc_tids[0]));
    exec_all(&mut tenants[0].sess, "DROP TABLE docs;").await?;

    for (idx, reader) in readers.iter_mut().enumerate().skip(1) {
      assert!(engine.tier2.has_gin(doc_tids[idx]));
      assert_eq!(
        cell_str(reader, "SELECT count(*) FROM docs;")
          .await?
          .as_deref(),
        Some("2")
      );
    }
    Ok(())
  }))
}

#[test]
fn gv1_39_default_schema_table_lookup_prefers_public() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_dir", 1).await?;
    let t = &mut tenants[0];

    exec_all(
      &mut t.sess,
      "CREATE SCHEMA z_custom; \
       CREATE TABLE items (id int, src text); \
       CREATE TABLE z_custom.items (id int, src text); \
       INSERT INTO public.items VALUES (1, 'from_public'); \
       INSERT INTO z_custom.items VALUES (2, 'from_custom');",
    )
    .await?;

    assert_eq!(
      cell_str(&mut t.sess, "SELECT src FROM items;")
        .await?
        .as_deref(),
      Some("from_public")
    );
    assert_eq!(
      cell_str(&mut t.sess, "SELECT src FROM z_custom.items;")
        .await?
        .as_deref(),
      Some("from_custom")
    );
    Ok(())
  }))
}
