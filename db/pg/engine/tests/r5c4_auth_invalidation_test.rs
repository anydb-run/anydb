//! Acceptance tests for r5c4 (part 2):
//! - Cross-node role/DB/startup-role revocation
//! - Drop and recreate database generation fencing
//! - Bounded dual-limit (entry count + byte count) `tenant_cache` eviction & reconnect

mod support;

use std::{error, rc::Rc, time::Instant};

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{InvalidationKey, WatchEvent, WatchPayload};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KvClient;
use anydb_pg_engine::{
  EmbedSqlSession, PgTenantAuth, QueryOutcome, RuntimeInvalidation, auth::auth_lookup,
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{AuthLookup, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{MockInstance, SimEngine};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn try_exec<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, anydb_pg_engine::own_output),
  )
}

async fn exec<B: KvClient>(session: &mut EmbedSqlSession<B>, query: &str) -> TestResult {
  try_exec(session, query)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn login_with<B: KvClient>(
  auth: &PgTenantAuth<B>,
  role: &str,
  database: &str,
  tenant: &str,
) -> Result<AuthLookup, anydb_base::Error> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &EngineLoginReq {
        engine: EngineKind::Pg,
        role_name: role,
        database_name: database,
        tenant_hint: Some(tenant),
        sni_host: None,
        is_tls: false,
        default_tenant: Some(tenant),
      },
      TimeoutBudget::empty(),
      &token,
    )
    .await
}

fn drain_watch_li(instance: &MockInstance) -> Vec<(usize, WatchEvent)> {
  let mut out_li = Vec::new();
  for core in 1..instance.core_cnt() {
    out_li.extend(
      instance
        .drain_watch(core)
        .into_iter()
        .map(|event| (core, event)),
    );
  }
  out_li
}

async fn drain_after_commit(
  instance: &mut MockInstance,
) -> Result<Vec<(usize, WatchEvent)>, Box<dyn error::Error>> {
  let mut out_li = Vec::new();
  let mut idle = 0_u32;
  for _ in 0..64 {
    instance.infra_tick().await?;
    let batch = drain_watch_li(instance);
    if batch.is_empty() {
      idle += 1;
      if idle >= 3 {
        break;
      }
    } else {
      idle = 0;
      out_li.extend(batch);
    }
  }
  Ok(out_li)
}

#[test]
fn cross_node_revoke_updates_auth_across_sys_and_pg_domains() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (tenant, db, role) = node_a
      .seed("rev_t", "rev_db", "rev_admin", TimeoutCeiling::default())
      .await?;
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(tenant.clone(), db.clone(), role).identity,
    );
    exec(
      &mut admin_a,
      "CREATE ROLE grp_r NOLOGIN;
       CREATE ROLE u_member LOGIN;
       CREATE ROLE u_direct LOGIN;
       CREATE ROLE u_startup LOGIN;
       GRANT grp_r TO u_member;
       GRANT grp_r TO u_startup;
       GRANT CONNECT ON DATABASE rev_db TO grp_r;
       GRANT CONNECT ON DATABASE rev_db TO u_direct;
       GRANT CONNECT ON DATABASE rev_db TO u_startup;
       ALTER ROLE u_startup SET role = grp_r;",
    )
    .await?;
    let _ = drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth_b = PgTenantAuth::new(Rc::clone(&node_b), 1, Some("rev_t"))?;

    // Warm `_sys`, `_pg` DB auth, and startup role entries on node B.
    let _ = login_with(&auth_b, "u_member", "rev_db", "rev_t").await?;
    let _ = login_with(&auth_b, "u_direct", "rev_db", "rev_t").await?;
    let _ = login_with(&auth_b, "u_startup", "rev_db", "rev_t").await?;
    let before = node_b.tenant_cache_stat();
    assert!(before.sys_entry_cnt >= 1);
    assert!(before.pg_entry_cnt >= 1);

    // Case 1: `_sys` membership revoke on node A evicts `_sys` on node B,
    // keeps `_pg` intact, and denies `u_member` reconnect.
    exec(&mut admin_a, "REVOKE grp_r FROM u_member;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let after_sys = node_b.tenant_cache_stat();
    assert_eq!(after_sys.sys_entry_cnt, 0);
    assert!(
      after_sys.pg_entry_cnt >= 1,
      "_sys revoke must keep `_pg` entries resident"
    );
    let err = login_with(&auth_b, "u_member", "rev_db", "rev_t")
      .await
      .expect_err("revoked member must be denied on peer node");
    assert_eq!(err.sqlstate(), "28000");

    // Case 2: `_pg` database CONNECT revoke on node A denies `u_direct` on node B.
    exec(&mut admin_a, "REVOKE CONNECT ON DATABASE rev_db FROM u_direct;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let err = login_with(&auth_b, "u_direct", "rev_db", "rev_t")
      .await
      .expect_err("revoked CONNECT privilege must be denied on peer node");
    assert_eq!(err.sqlstate(), "28000");

    // Case 3: cross-node startup-role revoke denies `u_startup` until `SET role = NONE`.
    exec(&mut admin_a, "REVOKE grp_r FROM u_startup;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let startup_err = login_with(&auth_b, "u_startup", "rev_db", "rev_t")
      .await
      .expect_err("revoked startup role must deny login");
    assert_eq!(startup_err.sqlstate(), "42501");

    exec(&mut admin_a, "ALTER ROLE u_startup SET role = NONE;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let ok = login_with(&auth_b, "u_startup", "rev_db", "rev_t").await?;
    assert_eq!(ok.identity.role_name.as_str(), "u_startup");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn drop_recreate_database_updates_pg_generation_and_blocks_stale_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (tenant, db, admin_role) = node_a
      .seed("dr_t", "dr_main", "dr_admin", TimeoutCeiling::default())
      .await?;
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(tenant.clone(), db, admin_role).identity,
    );
    exec(&mut admin_a, "CREATE DATABASE site_db;").await?;
    let _ = drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth_b = PgTenantAuth::new(Rc::clone(&node_b), 1, Some("dr_t"))?;

    let first_lookup = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    let site_db_id = first_lookup.identity.db_id;
    let sys_before = node_b.tenant_cache_stat().sys_entry_cnt;

    // Drop and recreate under the same name (reuses deterministic DatabaseId),
    // then disable connections on the new generation.
    exec(&mut admin_a, "DROP DATABASE site_db;").await?;
    let drop_events = drain_after_commit(&mut instance).await?;
    let old_drop_ts = drop_events
      .iter()
      .filter_map(|(_, ev)| match ev.payload {
        WatchPayload::Invalidation(InvalidationKey::DatabaseDropped { db_id, .. })
          if db_id == site_db_id =>
        {
          Some(ev.resolved_ts)
        }
        _ => None,
      })
      .next()
      .unwrap_or(Tso::new(1));
    for (_, ev) in drop_events {
      let _ = node_b.apply_invalidation(ev);
    }
    assert_eq!(
      node_b.tenant_cache_stat().sys_entry_cnt,
      sys_before,
      "database drop must not evict `_sys` snapshot"
    );

    exec(&mut admin_a, "CREATE DATABASE site_db;").await?;
    exec(
      &mut admin_a,
      "ALTER DATABASE site_db ALLOW_CONNECTIONS = false;",
    )
    .await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }

    let closed_err = login_with(&auth_b, "dr_admin", "site_db", "dr_t")
      .await
      .expect_err("recreated DB with ALLOW_CONNECTIONS=false must deny login");
    assert_eq!(closed_err.sqlstate(), "28000");

    // Re-enable connections and verify login succeeds on the new generation.
    exec(
      &mut admin_a,
      "ALTER DATABASE site_db ALLOW_CONNECTIONS = true;",
    )
    .await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let second_lookup = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    assert_eq!(second_lookup.identity.db_id, site_db_id);

    // A stale delayed DatabaseDropped from before recreation must not evict
    // the freshly resolved `PgDb` entry.
    let pg_before = node_b.tenant_cache_stat().pg_entry_cnt;
    let _ = node_b.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped {
        tenant_id: tenant.tenant_id,
        db_id: site_db_id,
      },
      old_drop_ts,
    ));
    assert_eq!(node_b.tenant_cache_stat().pg_entry_cnt, pg_before);
    let after_stale = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    assert_eq!(after_stale.identity.db_id, site_db_id);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn tenant_cache_dual_limit_eviction_recovers_on_reconnect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, None)?;

    // Seed 5 independent tenants, each with its own database and login role.
    for idx in 0..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      let _ = engine
        .seed(&t_name, &d_name, &r_name, TimeoutCeiling::default())
        .await?;
    }

    // 1. Entry-count limit: cap at 3 entries, log into 5 tenants -> eviction + reconnect recovery.
    engine.set_tenant_cache_limit(3, 64 * 1024 * 1024);
    for idx in 0..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      let res = login_with(&auth, &r_name, &d_name, &t_name).await?;
      assert_eq!(res.identity.db_name.as_str(), d_name);
    }
    let stat_entry = engine.tenant_cache_stat();
    assert!(stat_entry.entry_cnt <= 3);
    assert!(stat_entry.evict_cnt > 0);
    // Reconnect to the earliest evicted tenant must reload and succeed.
    let recovered = login_with(&auth, "cap_u_0", "cap_db_0", "cap_t_0").await?;
    assert_eq!(recovered.identity.db_name.as_str(), "cap_db_0");

    // 2. Byte-count limit: raise entry cap to 1024, shrink byte cap to hold ~1 tenant.
    engine.set_tenant_cache_limit(1_024, 64 * 1024 * 1024);
    let _ = login_with(&auth, "cap_u_0", "cap_db_0", "cap_t_0").await?;
    let single_tenant_bytes = engine.tenant_cache_stat().byte_cnt;
    let tight_byte_cap = single_tenant_bytes.saturating_add(128);
    engine.set_tenant_cache_limit(1_024, tight_byte_cap);
    let baseline_evict = engine.tenant_cache_stat().evict_cnt;

    for idx in 1..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      let res = login_with(&auth, &r_name, &d_name, &t_name).await?;
      assert_eq!(res.identity.db_name.as_str(), d_name);
    }
    let stat_byte = engine.tenant_cache_stat();
    assert!(stat_byte.byte_cnt <= tight_byte_cap);
    assert!(stat_byte.entry_cnt < 1_024);
    assert!(stat_byte.evict_cnt > baseline_evict);

    // Reconnect to evicted tenant 0 under tight byte cap must succeed cleanly.
    let recovered_byte = login_with(&auth, "cap_u_0", "cap_db_0", "cap_t_0").await?;
    assert_eq!(recovered_byte.identity.db_name.as_str(), "cap_db_0");
    assert!(engine.tenant_cache_stat().byte_cnt <= tight_byte_cap);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
