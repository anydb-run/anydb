//! Ordered CDC invalidation delivery across independent nodes.
//!
//! Two `EngineCtx<MockTiKvClient>` nodes share only the TiKV mock cluster. The Infra core polls
//! the committed stream through `engine/cdc`, projects each change onto the
//! worker invalidation families, and the second node applies the drained events
//! without any node-to-node RPC.

mod support;
use std::{error, rc::Rc, time::Instant};

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{
  ColId, DatabaseId, EngineKind, Error, RoleId, RoleScope, SchemaId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget, TimeoutCeiling, Tso, now_ms,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, SYS_META_DB, TableKey, table_boundary};
use anydb_cdc::{InvalidationKey, WatchPayload};
use anydb_kv::TxnCfg;
use anydb_kv_mock::{MockTiKvClient, begin_mock};
use anydb_pg_engine::{
  EmbedSqlSession, QueryOutcome, RuntimeInvalidation, auth::auth_lookup, own_output,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::{AnyDbConfig, Error as AnydbError};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use support::{MockInstance, SimEngine};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Worker cores needed to prove per-core invalidation delivery.
const WORKER_CORE_CNT: usize = 3;

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

fn scalar(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Drains every virtual worker and returns `(core, event)` in publication order.
fn drain_in_order(instance: &MockInstance) -> Vec<(usize, anydb_cdc::WatchEvent)> {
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

/// Polls the Infra core until it stops producing invalidations and returns them.
async fn drain_after_commit(
  instance: &mut MockInstance,
) -> Result<Vec<(usize, anydb_cdc::WatchEvent)>, Box<dyn error::Error>> {
  let mut out_li = Vec::new();
  let mut idle = 0_u32;
  for _ in 0..64 {
    instance.infra_tick().await?;
    let batch = drain_in_order(instance);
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
fn single_tick_consumes_a_ready_batch() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    // Drain the bootstrap catalog writes so the next frame only carries the
    // table change under test.
    for _ in 0..8 {
      instance.infra_tick().await?;
      drain_in_order(&instance);
    }
    let engine = instance.engine_handle();
    let (tenant, db, role) = engine
      .seed("ready_t", "ready_db", "admin", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(tenant, db, role).identity);
    exec(&mut session, "CREATE TABLE ready_items (id int8)").await?;
    instance.infra_tick().await?;
    let event_li = drain_in_order(&instance);
    assert!(
      !event_li.is_empty(),
      "one infra tick must consume the ready CDC batch instead of returning None"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_invalidation_covers_every_family_in_commit_order() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: WORKER_CORE_CNT,
      ..AnyDbConfig::default()
    };
    let mut instance = support::new_instance(cfg).await?;
    let engine = instance.engine_handle();
    let tenant = engine
      .create_tenant("cdc_t", TimeoutCeiling::default())
      .await?;
    let db = engine
      .create_database(tenant.tenant_id, "cdc_db", RoleId::new(1))
      .await
      .map_err(|err| err.to_string())?;
    let role = engine
      .create_role(
        tenant.tenant_id,
        db.db_id,
        "cdc_u",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut renamed = tenant.clone();
    renamed.name = LocalHipStr::from("cdc_t2");
    engine.update_tenant(&renamed).await?;
    let mut renamed_role = role.clone();
    renamed_role.name = LocalHipStr::from("cdc_u2");
    engine.alter_role(&renamed_role).await?;

    let auth = auth_lookup(tenant.clone(), db.clone(), role.clone())
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(
      &mut session,
      "CREATE TABLE cdc_items (id int8 GENERATED ALWAYS AS IDENTITY, label text)",
    )
    .await?;
    exec(&mut session, "INSERT INTO cdc_items (label) VALUES ('a')").await?;

    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.is_empty(),
      "the Infra core must publish CDC invalidations"
    );
    let core_cnt = instance.core_cnt();
    let mut key_li_by_core: Vec<Vec<InvalidationKey>> = vec![Vec::new(); core_cnt];
    let mut last_ts = vec![Tso::ZERO; core_cnt];
    for (core, event) in &event_li {
      assert!(
        *core > 0 && *core < core_cnt,
        "an invalidation must target a worker core, got {core}"
      );
      assert!(
        event.resolved_ts >= last_ts[*core],
        "CDC invalidations must keep their commit order on core {core}"
      );
      last_ts[*core] = event.resolved_ts;
      if let Some(key) = event.invalidation() {
        key_li_by_core[*core].push(key);
      }
    }
    let reference_li = key_li_by_core[1].clone();
    assert!(
      !reference_li.is_empty(),
      "worker core 1 must receive CDC invalidations"
    );
    for (core, key_li) in key_li_by_core.iter().enumerate().skip(1) {
      assert_eq!(
        key_li, &reference_li,
        "worker core {core} must observe the same invalidation set as core 1"
      );
      assert!(
        !key_li.contains(&InvalidationKey::All),
        "worker core {core} must not degrade to a full wipe"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::Tenant { .. })),
        "tenant rows must reach TenantPlane invalidation on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::TenantName { .. })),
        "the SYS_TENANT name index must invalidate by name hash on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::Table { table_id, .. } if table_id.get() != 0)),
        "object DDL must invalidate the table handler on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::AutoId { .. })),
        "identity allocation must invalidate the auto-increment handler on core {core}"
      );
    }
    // The allocating core also applies its own committed AutoId invalidation.
    // At the window ceiling that self-echo must keep the resident range
    // instead of rebasing the next identity value onto the durable watermark.
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(tenant.tenant_id, db.db_id, "cdc_items")
      .ok_or("missing cdc_items")?
      .meta
      .clone();
    let id_col = meta
      .identity_col
      .ok_or("cdc_items must own an identity column")?;
    let seq_key = AutoIdKey::column(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.table_id.get(),
      id_col.get(),
    );
    let slot_before = engine.probe().auto_id.0.slot_of(seq_key).ok_or_else(|| {
      String::from("the identity allocation must leave a resident auto-id window")
    })?;
    // The allocating core applies its own committed AutoId invalidation. A
    // watermark at the window ceiling describes this very reservation, so the
    // self-echo must keep the range instead of rebasing the next value.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::AutoId {
        tenant_id: TenantId::new(seq_key.tenant_id()),
        db_id: DatabaseId::new(seq_key.db_id()),
        kind: seq_key.kind(),
        object_id: seq_key.object_id(),
        sub_id: seq_key.sub_id(),
        watermark: Some(slot_before.end),
      },
      Tso::new(slot_before.commit_ts.saturating_add(1)),
    ));
    let slot_after = engine.probe().auto_id.0.slot_of(seq_key).ok_or_else(|| {
      String::from("a self-echo at the window ceiling must keep the resident auto-id window")
    })?;
    assert_eq!(
      slot_after.next, slot_before.next,
      "a self-echo must keep the next identifier of the resident window"
    );
    assert_eq!(
      slot_after.end, slot_before.end,
      "a self-echo must keep the ceiling of the resident window"
    );
    assert_eq!(
      engine
        .probe()
        .auto_id
        .0
        .alloc_one(seq_key, AutoIdKind::Int8, now_ms())
        .await
        .map_err(|err| err.to_string())?,
      2,
      "a retained window must continue with the next cached value"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn second_node_converges_after_applying_cdc_invalidation() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    assert_ne!(node_a.node_id, node_b.node_id);

    let (tenant, db, role) = node_a
      .seed("wire_t", "wire_db", "wire_u", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), db.clone(), role.clone())
      .identity
      .clone();
    let mut session_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
    exec(
      &mut session_a,
      "CREATE TABLE wire_rows (id int8 GENERATED ALWAYS AS IDENTITY, label text)",
    )
    .await?;
    exec(
      &mut session_a,
      "INSERT INTO wire_rows (label) VALUES ('from-a')",
    )
    .await?;

    let event_li = drain_after_commit(&mut instance).await?;
    for (_, event) in &event_li {
      node_b.apply_invalidation(event.clone());
    }

    let mut session_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
    assert_eq!(
      scalar(&exec(&mut session_b, "SELECT count(*) FROM wire_rows").await?),
      "1"
    );
    exec(
      &mut session_b,
      "INSERT INTO wire_rows (label) VALUES ('from-b')",
    )
    .await?;
    let id_li = exec(&mut session_a, "SELECT id FROM wire_rows ORDER BY id").await?;
    assert_eq!(id_li.row_li.len(), 2);
    let mut seen_li = Vec::new();
    for row in &id_li.row_li {
      seen_li.push(
        row
          .first()
          .and_then(|cell| cell.as_deref())
          .map(<[u8]>::to_vec),
      );
    }
    assert_ne!(
      seen_li[0], seen_li[1],
      "both nodes must allocate disjoint identities"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Builds one table descriptor for cache-eviction tests.
fn partition_table(
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> anydb_catalog::TableMeta {
  anydb_catalog::TableMeta {
    tenant_id: TenantId::new(tenant_id),
    db_id: DatabaseId::new(db_id),
    schema_id: SchemaId::new(schema_id),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn partition_invalidation_evicts_a_non_zero_schema_entry() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let cache = engine.probe().kv.cache();
    cache.put(partition_table(1, 2, 7, 42));
    cache.put(partition_table(1, 2, 8, 42));
    cache.put(partition_table(1, 2, 7, 43));
    assert_eq!(cache.len(), 3);

    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Partition {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(2),
        table_id: TableId::new(42),
      },
      Tso::new(9),
    ));

    assert_eq!(
      cache.len(),
      1,
      "every schema entry of the partitioned table must be evicted"
    );
    let survivor = TableKey::new(
      TenantId::new(1),
      DatabaseId::new(2),
      SchemaId::new(7),
      TableId::new(43),
    );
    assert!(cache.get(survivor).is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_checkpoint_advances_on_empty_frames() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    // Drain the bootstrap catalog writes so later frames carry no metadata row.
    for _ in 0..8 {
      instance.infra_tick().await?;
      drain_in_order(&instance);
    }
    let engine = instance.engine_handle();
    engine.probe().tso.tso().await?;
    let before = instance.cdc_checkpoint();
    instance.infra_tick().await?;
    assert!(
      instance.cdc_checkpoint() > before,
      "an empty resolved-timestamp frame must still advance the checkpoint"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_poll_failure_marks_engine_and_workers_dirty() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let cache = engine.probe().kv.cache();
    cache.put(partition_table(1, 2, 7, 42));

    // One transaction with more changes than the source pending bound forces a
    // bounded CDC failure on the very first Infra poll.
    let mut txn = begin_mock(
      engine.sim_cluster().expect("mock engine").clone(),
      engine.probe().keyspace.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    // The Infra feed only observes the system-table window, so the payload has
    // to stay inside it to reach the spill bound.
    let base = table_boundary(SYS_META_DB);
    for idx in 0..=anydb_cdc::DEFAULT_SPILL_CAP {
      let mut key = base.clone();
      key.extend_from_slice(&u64::try_from(idx)?.to_be_bytes());
      txn.put(&key, b"v")?;
    }
    txn.commit().await?;

    let err = instance
      .infra_tick()
      .await
      .expect_err("the oversized source frame must surface as a CDC failure");
    assert!(matches!(err, AnydbError::Cdc(_)));
    assert!(
      cache.is_empty(),
      "a poll failure must clear the local metadata cache"
    );
    let invalidation_li = instance.drain_invalidation(1);
    assert!(
      invalidation_li.contains(&InvalidationKey::All),
      "every worker must receive a full invalidation"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn runtime_invalidation_fences_the_catalog_epoch() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = support::mock_engine(&cfg)?;
    let before = engine.bump_catalog_epoch(TenantId::new(1), DatabaseId::new(1), None);
    let applied = engine.apply_invalidation(RuntimeInvalidation {
      key: InvalidationKey::Table {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(1),
        schema_id: SchemaId::new(1),
        table_id: TableId::new(7),
        new_epoch: before + 7,
      },
      commit_ts: Tso::new(5),
      new_epoch: before + 7,
    });
    assert_eq!(applied, before + 7);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn lookup(
  auth: &anydb_pg_engine::PgTenantAuth<MockTiKvClient>,
  role: &str,
  database: &str,
  tenant: &str,
) -> Result<anydb_pg_proto::AuthLookup, anydb_base::Error> {
  use anydb_engine_spi::EngineAuthSpi;
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &anydb_engine_spi::EngineLoginReq {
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

#[test]
fn tenant_role_rename_and_conn_limit_follow_cdc_invalidation() -> TestResult {
  use anydb_engine_spi::EngineAuthSpi;
  use anydb_pg_engine::{PgTenantAuth, auth::auth_lookup};

  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (tenant, db, role) = node_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut capped = tenant.clone();
    capped.max_conn = 1;
    node_a.update_tenant(&capped).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth = PgTenantAuth::new(Rc::clone(&node_b), 1, Some("acme"))?;
    let first = lookup(&auth, "alice", "acme_db", "acme").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let lease = auth
      .acquire_conn_lease(&first, TimeoutBudget::empty(), &token)
      .await
      .expect("the first slot fits the tenant cap");
    let err = auth
      .acquire_conn_lease(&first, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the second slot exceeds the tenant cap");
    assert!(matches!(err, Error::LimitExceeded(_)));
    auth.release_conn_lease(lease).await?;

    let mut renamed = tenant.clone();
    renamed.name = LocalHipStr::from("acme2");
    node_a.update_tenant(&renamed).await?;
    let mut renamed_role = role.clone();
    renamed_role.name = LocalHipStr::from("alice2");
    node_a.alter_role(&renamed_role).await?;

    let event_li = drain_after_commit(&mut instance).await?;
    for (_, event) in &event_li {
      node_b.apply_invalidation(event.clone());
    }

    let err = lookup(&auth, "alice2", "acme_db", "acme")
      .await
      .expect_err("the old tenant name must be evicted");
    assert_eq!(err.sqlstate(), "28000");
    // The evicted role name must be rejected instead of becoming an empty role.
    let denied = lookup(&auth, "alice", "acme_db", "acme2")
      .await
      .expect_err("the old role name must be evicted");
    assert_eq!(denied.sqlstate(), "28000");
    let renamed_lookup = lookup(&auth, "alice2", "acme_db", "acme2").await?;
    assert_eq!(renamed_lookup.identity.tenant_name.as_str(), "acme2");
    assert_eq!(renamed_lookup.identity.role_name.as_str(), "alice2");
    drop(auth_lookup(tenant, db, role));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_cdc_burst_keeps_sibling_db_autoid_window() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tenant, site0_db, role) = engine
      .seed("site_cdc", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = engine
      .create_database(tenant.tenant_id, "site_tpl", role.role_id)
      .await
      .map_err(|err| err.to_string())?;

    let mut site0_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), site0_db.clone(), role.clone()).identity,
    );
    exec(&mut site0_sess, "CREATE SEQUENCE site_id_seq").await?;

    // Populate the template database with >300 metadata rows (tables + routines)
    // so cloning it emits a CDC burst that exceeds the legacy 256-slot cap if
    // not coalesced per batch.
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), tpl_db.clone(), role.clone()).identity,
    );
    exec(&mut tpl_sess, "CREATE TABLE t_seed (id int8 PRIMARY KEY)").await?;
    for idx in 0..320_usize {
      exec(
        &mut tpl_sess,
        &format!(
          "CREATE FUNCTION fn_{idx}() RETURNS int8 LANGUAGE sql AS $$ SELECT {idx}::int8 $$"
        ),
      )
      .await?;
    }
    // Drain setup DDL before warming `site0`'s `AutoIdCache` window, then verify
    // cloning the heavy template preserves `site0`'s cached `[1..=8]` range.
    drain_after_commit(&mut instance).await?;

    assert_eq!(
      scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?),
      "1"
    );
    assert_eq!(
      scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?),
      "2"
    );
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant, site0_db, role).identity,
    );
    exec(&mut dst_sess, "CREATE DATABASE site_dst TEMPLATE site_tpl").await?;
    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.iter().any(|(_, event)| matches!(
        event.payload,
        WatchPayload::Invalidation(InvalidationKey::All)
      )),
      "coalesced template clone CDC burst must never overflow into InvalidationKey::All"
    );

    let third = scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?);
    assert_eq!(third, "3");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_invalidation_and_do_ddl_loop_reload_evicted_scope() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg).await?;
    let engine = instance.engine_handle();
    let (tenant, db, role) = engine
      .seed("do_t", "do_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = auth_lookup(tenant.clone(), db.clone(), role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity);

    exec(&mut sess, "CREATE ROLE bob WITH LOGIN").await?;
    exec(&mut sess, "CREATE TABLE public.agent (id int8 PRIMARY KEY)").await?;
    exec(&mut sess, "INSERT INTO public.agent VALUES (7)").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION public.admin_rm(p_uid u64) RETURNS void LANGUAGE sql AS $$ DELETE FROM public.agent WHERE id = p_uid::int8; $$",
    )
    .await?;
    let table_id = engine
      .probe().dir
      .borrow()
      .table(tenant.tenant_id, db.db_id, "agent")
      .ok_or("missing agent table")?
      .meta
      .table_id;

    // 1. Applying `InvalidationKey::Table` marks the DB scope cold so the next
    // query reloads the evicted table descriptor instead of raising 42P01.
    engine.apply_invalidation(RuntimeInvalidation {
      key: InvalidationKey::Table {
        tenant_id: tenant.tenant_id,
        db_id: db.db_id,
        schema_id: SchemaId::new(1),
        table_id,
        new_epoch: 0,
      },
      commit_ts: Tso::ZERO,
      new_epoch: 0,
    });
    assert!(!engine.db_loaded(tenant.tenant_id, db.db_id));
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM public.agent WHERE id = 7").await?),
      "7"
    );
    assert!(engine.db_loaded(tenant.tenant_id, db.db_id));

    // 2. Multi-statement DO DDL transfers must survive interleaved CDC invalidation
    // without losing table or routine metadata mid-block.
    drain_after_commit(&mut instance).await?;
    exec(
      &mut sess,
      r#"
      DO $do$
      BEGIN
        ALTER SCHEMA public OWNER TO bob;
        ALTER TABLE public.agent OWNER TO bob;
        ALTER FUNCTION public.admin_rm(p_uid u64) OWNER TO bob;
      END
      $do$;
      "#,
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM public.agent WHERE id = 7").await?),
      "7"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_template_clone_inherits_durable_sequence_watermark() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg)?);
    let (tenant, site0_db, role) = node_a
      .seed("wm_t", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = node_a
      .create_database(tenant.tenant_id, "tpl_seq", role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(tenant.clone(), tpl_db, role.clone()).identity,
    );
    exec(&mut tpl_sess, "CREATE SEQUENCE public.mig_id_seq").await?;
    exec(
      &mut tpl_sess,
      "CREATE TABLE public.mig (id int8 PRIMARY KEY DEFAULT nextval('mig_id_seq'), ver int4)",
    )
    .await?;
    exec(&mut tpl_sess, "INSERT INTO public.mig (ver) VALUES (1)").await?;

    // Clone on a fresh core whose in-memory SequenceEntry still starts at called=false.
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let mut clone_sess = EmbedSqlSession::new(
      Rc::clone(&node_b),
      auth_lookup(tenant.clone(), site0_db, role.clone()).identity,
    );
    exec(&mut clone_sess, "CREATE DATABASE dst_seq TEMPLATE tpl_seq").await?;
    let dst_db = node_b
      .probe()
      .kv
      .list_database_li(tenant.tenant_id, TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_seq")
      .ok_or("missing cloned dst_seq")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&node_b),
      auth_lookup(tenant, dst_db, role).identity,
    );
    let inserted_id: i64 = scalar(
      &exec(
        &mut dst_sess,
        "INSERT INTO public.mig (ver) VALUES (2) RETURNING id",
      )
      .await?,
    )
    .parse()?;
    assert!(
      inserted_id > 1,
      "cloned sequence must start above durable template watermark (got {inserted_id})"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn login_binding_refreshes_local_and_peer_authentication() -> TestResult {
  use anydb_pg_engine::PgTenantAuth;

  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node = instance.engine_handle();
    let (tenant, _, role) = node
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let peer = Rc::new(node.clone_core(&cfg)?);
    let local = PgTenantAuth::new(Rc::clone(&node), 0, Some("acme"))?;
    let remote = PgTenantAuth::new(Rc::clone(&peer), 1, Some("acme"))?;
    for auth in [&local, &remote] {
      assert_eq!(
        lookup(auth, "alice", "acme_db", "acme")
          .await?
          .identity
          .user_id,
        None
      );
    }
    let owner = node
      .bind_user(
        tenant.tenant_id,
        (EngineKind::Pg, role.role_id),
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      lookup(&local, "alice", "acme_db", "acme")
        .await?
        .identity
        .user_id,
      Some(owner)
    );
    for (_, event) in drain_after_commit(&mut instance).await? {
      peer.apply_invalidation(event);
    }
    assert_eq!(
      lookup(&remote, "alice", "acme_db", "acme")
        .await?
        .identity
        .user_id,
      Some(owner)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
