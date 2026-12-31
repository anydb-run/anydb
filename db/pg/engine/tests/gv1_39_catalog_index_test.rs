//! GV1_39 regression tests for `OrgCatalog` and `DbCatalogDomain` secondary
//! indexes (`database_li`, `table_by_id_any`, non-`public` `table_key_of`,
//! and `enum_by_oid`) across multi-tenant/multi-database workloads.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_session_identity};
use execute::exec_all;
use hio::MockRuntime;

#[path = "support/execute.rs"]
mod execute;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

struct TenantHandle {
  org: OrgId,
  db: DatabaseId,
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
    out.push(TenantHandle { org, db, sess });
  }
  Ok(out)
}

fn db_names_of(engine: &support::MockEngine, org: OrgId) -> Vec<String> {
  let mut names: Vec<String> = engine
    .probe()
    .dir
    .borrow()
    .database_li(org)
    .map(|(name, _)| name.to_string())
    .collect();
  names.sort();
  names
}

#[test]
fn gv1_39_org_catalog_database_li_index_sync() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_db", 8).await?;

    for (idx, t) in tenants.iter_mut().enumerate() {
      exec_all(
        &mut t.sess,
        &format!(
          "CREATE DATABASE extra_{idx}_a; \
           CREATE DATABASE extra_{idx}_b;"
        ),
      )
      .await?;
      engine
        .ensure_org_dbs_loaded(t.org, TimeoutBudget::empty())
        .await?;
      assert_eq!(
        db_names_of(&engine, t.org),
        vec![
          format!("extra_{idx}_a"),
          format!("extra_{idx}_b"),
          format!("gv1_39_db_db_{idx}"),
        ]
      );
    }

    // Rename and drop databases in org 0; neighbors must stay untouched.
    exec_all(
      &mut tenants[0].sess,
      "ALTER DATABASE extra_0_a RENAME TO extra_0_renamed;",
    )
    .await?;
    exec_all(
      &mut tenants[0].sess,
      "DROP DATABASE extra_0_b WITH (FORCE);",
    )
    .await?;
    engine
      .ensure_org_dbs_loaded(tenants[0].org, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      db_names_of(&engine, tenants[0].org),
      vec![
        String::from("extra_0_renamed"),
        String::from("gv1_39_db_db_0"),
      ]
    );

    for (idx, t) in tenants.iter().enumerate().skip(1) {
      assert_eq!(
        db_names_of(&engine, t.org),
        vec![
          format!("extra_{idx}_a"),
          format!("extra_{idx}_b"),
          format!("gv1_39_db_db_{idx}"),
        ]
      );
    }
    Ok(())
  }))
}

#[test]
fn gv1_39_table_by_id_any_tracks_move_rename_drop_and_evict() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_tbl", 10).await?;
    let mut ids = Vec::with_capacity(tenants.len());

    for (idx, t) in tenants.iter_mut().enumerate() {
      exec_all(
        &mut t.sess,
        &format!(
          "CREATE SCHEMA s_alt; \
           CREATE TABLE t_alpha_{idx} (id int); \
           CREATE TABLE s_alt.t_beta_{idx} (id int);"
        ),
      )
      .await?;
      let dir = engine.probe().dir.borrow();
      let alpha = dir
        .table(t.org, t.db, &format!("t_alpha_{idx}"))
        .ok_or("missing t_alpha")?;
      let beta = dir
        .table(t.org, t.db, &format!("t_beta_{idx}"))
        .ok_or("missing t_beta")?;
      let alpha_id = alpha.meta.table_id;
      let beta_id = beta.meta.table_id;
      let alt_schema_id = beta.meta.schema_id;
      assert_eq!(
        dir
          .table_by_id_any(alpha_id)
          .map(|tbl| tbl.meta.name.as_str()),
        Some(format!("t_alpha_{idx}").as_str())
      );
      assert_eq!(
        dir
          .table_by_id_any(beta_id)
          .map(|tbl| tbl.meta.name.as_str()),
        Some(format!("t_beta_{idx}").as_str())
      );
      ids.push((alpha_id, beta_id, alt_schema_id));
    }

    // Move, rename, reload, and drop in tenant 0; verify table_by_id_any stays exact.
    let (alpha0, beta0, alt_sid0) = ids[0];
    exec_all(
      &mut tenants[0].sess,
      "ALTER TABLE t_alpha_0 SET SCHEMA s_alt;",
    )
    .await?;
    {
      let dir = engine.probe().dir.borrow();
      let moved = dir
        .table_by_id_any(alpha0)
        .ok_or("moved table missing from table_by_id_any")?;
      assert_eq!(moved.meta.schema_id, alt_sid0);
      assert_eq!(
        dir
          .table(tenants[0].org, tenants[0].db, "t_alpha_0")
          .map(|tbl| tbl.meta.table_id),
        Some(alpha0)
      );
    }

    exec_all(
      &mut tenants[0].sess,
      "ALTER TABLE s_alt.t_alpha_0 RENAME TO t_alpha_v2;",
    )
    .await?;
    {
      let dir = engine.probe().dir.borrow();
      assert!(
        dir
          .table(tenants[0].org, tenants[0].db, "t_alpha_0")
          .is_none()
      );
      assert_eq!(
        dir
          .table_by_id_any(alpha0)
          .map(|tbl| tbl.meta.name.as_str()),
        Some("t_alpha_v2")
      );
      assert_eq!(
        dir
          .table(tenants[0].org, tenants[0].db, "t_alpha_v2")
          .map(|tbl| tbl.meta.table_id),
        Some(alpha0)
      );
    }

    exec_all(&mut tenants[0].sess, "DROP TABLE s_alt.t_alpha_v2;").await?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table_by_id_any(alpha0)
        .is_none()
    );

    engine.mark_db_stale(tenants[0].org, tenants[0].db, 0, None);
    engine
      .ensure_db_loaded(tenants[0].org, tenants[0].db, TimeoutBudget::empty())
      .await?;
    {
      let dir = engine.probe().dir.borrow();
      assert!(dir.table_by_id_any(alpha0).is_none());
      assert_eq!(
        dir.table_by_id_any(beta0).map(|tbl| tbl.meta.name.as_str()),
        Some("t_beta_0")
      );
    }

    // Drop tenant 1's second database object via direct drop_database eviction check.
    let (alpha1, beta1, _) = ids[1];
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table_by_id_any(alpha1)
        .is_some()
    );
    assert!(engine.probe().dir.borrow().table_by_id_any(beta1).is_some());
    let evicted = engine
      .probe()
      .dir
      .borrow_mut()
      .drop_database(tenants[1].org, tenants[1].db);
    assert!(evicted.is_some());
    {
      let dir = engine.probe().dir.borrow();
      assert!(dir.table_by_id_any(alpha1).is_none());
      assert!(dir.table_by_id_any(beta1).is_none());
    }

    // Remaining tenants stay intact.
    for (idx, t) in tenants.iter().enumerate().skip(2) {
      let (alpha_id, beta_id, _) = ids[idx];
      let dir = engine.probe().dir.borrow();
      assert_eq!(
        dir
          .table_by_id_any(alpha_id)
          .map(|tbl| tbl.meta.name.as_str()),
        Some(format!("t_alpha_{idx}").as_str())
      );
      assert_eq!(
        dir
          .table_by_id_any(beta_id)
          .map(|tbl| tbl.meta.name.as_str()),
        Some(format!("t_beta_{idx}").as_str())
      );
      assert!(dir.table(t.org, t.db, &format!("t_alpha_{idx}")).is_some());
    }
    Ok(())
  }))
}

#[test]
fn gv1_39_non_public_table_key_resolution_and_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_ns", 1).await?;
    let t = &mut tenants[0];

    exec_all(
      &mut t.sess,
      "CREATE SCHEMA s_a; \
       CREATE SCHEMA s_b;",
    )
    .await?;

    // SchemaId allocation is spread across shard rows, so creation order does not
    // imply SchemaId order; derive the min/max schema dynamically.
    let (sid_a, sid_b) = {
      let dir = engine.probe().dir.borrow();
      let a = dir
        .schema(t.org, t.db, "s_a")
        .ok_or("missing s_a")?
        .schema_id;
      let b = dir
        .schema(t.org, t.db, "s_b")
        .ok_or("missing s_b")?
        .schema_id;
      (a, b)
    };
    assert_ne!(sid_a, sid_b);
    let (min_sid, min_schema, max_sid, max_schema) = if sid_a < sid_b {
      (sid_a, "s_a", sid_b, "s_b")
    } else {
      (sid_b, "s_b", sid_a, "s_a")
    };
    assert!(min_sid < max_sid);

    exec_all(
      &mut t.sess,
      &format!(
        "CREATE TABLE {max_schema}.only_high (id int); \
         CREATE TABLE {max_schema}.shared_t (id int); \
         CREATE TABLE {min_schema}.shared_t (id int);"
      ),
    )
    .await?;

    {
      let dir = engine.probe().dir.borrow();
      assert_eq!(
        dir
          .table(t.org, t.db, "only_high")
          .map(|tbl| tbl.meta.schema_id),
        Some(max_sid)
      );
      assert_eq!(
        dir
          .table(t.org, t.db, "shared_t")
          .map(|tbl| tbl.meta.schema_id),
        Some(min_sid)
      );
    }

    // Creating a public-schema table overrides non-public schemas; dropping it falls back cleanly.
    exec_all(&mut t.sess, "CREATE TABLE public.shared_t (id int);").await?;
    let pub_sid = engine
      .probe()
      .dir
      .borrow()
      .table(t.org, t.db, "shared_t")
      .ok_or("missing public.shared_t")?
      .meta
      .schema_id;
    assert_ne!(pub_sid, min_sid);
    assert_ne!(pub_sid, max_sid);

    exec_all(&mut t.sess, "DROP TABLE public.shared_t;").await?;
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .table(t.org, t.db, "shared_t")
        .map(|tbl| tbl.meta.schema_id),
      Some(min_sid)
    );

    exec_all(&mut t.sess, &format!("DROP TABLE {min_schema}.shared_t;")).await?;
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .table(t.org, t.db, "shared_t")
        .map(|tbl| tbl.meta.schema_id),
      Some(max_sid)
    );

    exec_all(&mut t.sess, &format!("DROP TABLE {max_schema}.shared_t;")).await?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(t.org, t.db, "shared_t")
        .is_none()
    );
    Ok(())
  }))
}

#[test]
fn gv1_39_enum_by_oid_tracks_insert_schema_reload_and_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let mut tenants = open_tenants(&engine, "gv1_39_enum", 6).await?;
    let mut enum_oids = Vec::with_capacity(tenants.len());

    for t in tenants.iter_mut() {
      exec_all(
        &mut t.sess,
        "CREATE SCHEMA e_ns; \
         CREATE TYPE mood AS ENUM ('sad', 'ok'); \
         CREATE TYPE e_ns.tier AS ENUM ('free', 'pro');",
      )
      .await?;
      let dir = engine.probe().dir.borrow();
      let e_ns_id = dir
        .schema(t.org, t.db, "e_ns")
        .ok_or("missing e_ns")?
        .schema_id;
      let mood = dir
        .enum_li(t.org, t.db)
        .find(|item| item.name.as_str() == "mood")
        .cloned()
        .ok_or("missing mood enum")?;
      let tier = dir
        .enum_in(t.org, t.db, e_ns_id, "tier")
        .cloned()
        .ok_or("missing e_ns.tier enum")?;

      assert_eq!(
        dir.enum_by_oid(t.org, t.db, mood.pg_oid).map(|e| e.pg_oid),
        Some(mood.pg_oid)
      );
      if mood.array_oid != 0 {
        assert_eq!(
          dir
            .enum_by_oid(t.org, t.db, mood.array_oid)
            .map(|e| e.pg_oid),
          Some(mood.pg_oid)
        );
      }
      assert_eq!(
        dir.enum_by_oid(t.org, t.db, tier.pg_oid).map(|e| e.pg_oid),
        Some(tier.pg_oid)
      );
      enum_oids.push((mood, tier));
    }

    // Drop `mood` and then cascade-drop `e_ns` in tenant 0; OIDs must disappear cleanly.
    let (mood0, tier0) = &enum_oids[0];
    exec_all(&mut tenants[0].sess, "DROP TYPE mood;").await?;
    {
      let dir = engine.probe().dir.borrow();
      assert!(
        dir
          .enum_by_oid(tenants[0].org, tenants[0].db, mood0.pg_oid)
          .is_none()
      );
      if mood0.array_oid != 0 {
        assert!(
          dir
            .enum_by_oid(tenants[0].org, tenants[0].db, mood0.array_oid)
            .is_none()
        );
      }
      assert_eq!(
        dir
          .enum_by_oid(tenants[0].org, tenants[0].db, tier0.pg_oid)
          .map(|e| e.pg_oid),
        Some(tier0.pg_oid)
      );
    }

    exec_all(&mut tenants[0].sess, "DROP SCHEMA e_ns CASCADE;").await?;
    {
      let dir = engine.probe().dir.borrow();
      assert!(
        dir
          .enum_by_oid(tenants[0].org, tenants[0].db, tier0.pg_oid)
          .is_none()
      );
      if tier0.array_oid != 0 {
        assert!(
          dir
            .enum_by_oid(tenants[0].org, tenants[0].db, tier0.array_oid)
            .is_none()
        );
      }
    }

    // Reload tenant 1 and confirm enum OIDs remain indexed while neighbors stay untouched.
    engine.mark_db_stale(tenants[1].org, tenants[1].db, 0, None);
    engine
      .ensure_db_loaded(tenants[1].org, tenants[1].db, TimeoutBudget::empty())
      .await?;

    for (idx, t) in tenants.iter().enumerate().skip(1) {
      let (mood, tier) = &enum_oids[idx];
      let dir = engine.probe().dir.borrow();
      assert_eq!(
        dir.enum_by_oid(t.org, t.db, mood.pg_oid).map(|e| e.pg_oid),
        Some(mood.pg_oid)
      );
      assert_eq!(
        dir.enum_by_oid(t.org, t.db, tier.pg_oid).map(|e| e.pg_oid),
        Some(tier.pg_oid)
      );
    }
    Ok(())
  }))
}
