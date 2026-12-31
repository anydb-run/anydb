//! GV4_58 regressions: volatile per-engine state is owned by `EngineCtx`
//! instead of pointer-keyed thread-local tables. Sequentially created engines
//! that reuse a freed heap address must not observe the snapshot watermark,
//! advisory or subscription state of the engine that owned the address before.

use core::cell::RefCell;
use std::{
  collections::BTreeSet,
  error,
  rc::{Rc, Weak},
  time::Instant,
};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog};
use anydb_ddl::{SafePointPlane, SafePointSet};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_sync::{AbortSource, Notify};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use probe_store::ProbeStore;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Rounds of create-poke-drop engines sharing one thread, so the allocator
/// hands a freed engine block back at least once.
const ROUNDS: usize = 16;
/// Snapshot start timestamp used to recognize a leaked watermark.
const SNAPSHOT_TS: u64 = 4_000;
/// Repetitions of the locked and unlocked drop lifecycle paths.
const LIFECYCLE_ROUNDS: usize = 10;
/// Bounded runtime turns allowed for a spawned release task to settle.
const RELEASE_SETTLE_STEPS: usize = 128;

type MockEngineCtx<B> = Rc<EngineCtx<B, MockTenantPlane>>;

fn build_engine<B: KvStore + Clone + 'static>(
  cfg: &AnyDbConfig,
  store: &B,
  plane: &Rc<MockTenantPlane>,
  node_id: u32,
) -> Result<MockEngineCtx<B>, Box<dyn error::Error>> {
  let engine =
    EngineCtx::from_backend_for_core_with_plane(store.clone(), Rc::clone(plane), cfg, node_id, 0)?;
  Ok(Rc::new(engine))
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B, MockTenantPlane>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate).into())
}

/// Seeds one tenant, database and superuser and returns the session identity.
async fn seed_auth<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, MockTenantPlane>>,
) -> Result<(OrgId, DatabaseId, SessionIdentity), Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed(
      "gv4_58_org",
      "gv4_58_db",
      "gv4_58_user",
      TimeoutCeiling::default(),
    )
    .await?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)?.identity;
  Ok((org_id, db_id, auth))
}

/// Pins the watermark through the public safe-point plane so the registration
/// remains engine-owned until the engine drops.
fn pin_watermark<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, MockTenantPlane>>,
  keyspace_id: u32,
  barrier_id: &str,
) -> Result<u64, Box<dyn error::Error>> {
  engine
    .safe_point()
    .set_barrier(keyspace_id, barrier_id, SNAPSHOT_TS, 600, Instant::now())?;
  Ok(engine.oldest_active_start_ts())
}

/// Weak handles of every engine-owned state kind reclaimed with the engine.
struct CoreWeakRefs<B: KvStore + Clone + 'static> {
  advisory: Weak<AdvisoryLockManager<B>>,
  safe_point: Weak<SafePointSet>,
  plugin: Weak<RefCell<PluginRegistry>>,
  catalog: Weak<Catalog<B>>,
}

impl<B: KvStore + Clone + 'static> CoreWeakRefs<B> {
  fn capture(engine: &EngineCtx<B, MockTenantPlane>) -> Self {
    let probe = engine.probe();
    Self {
      advisory: Rc::downgrade(probe.advisory),
      safe_point: Rc::downgrade(engine.safe_point()),
      plugin: Rc::downgrade(engine.plugin_reg()),
      catalog: Rc::downgrade(probe.kv),
    }
  }

  fn all_dead(&self) -> bool {
    self.advisory.upgrade().is_none()
      && self.safe_point.upgrade().is_none()
      && self.plugin.upgrade().is_none()
      && self.catalog.upgrade().is_none()
  }

  fn assert_reclaimed(&self, context: &str) {
    assert!(
      self.advisory.upgrade().is_none(),
      "{context}: advisory manager outlived its engine"
    );
    assert!(
      self.safe_point.upgrade().is_none(),
      "{context}: safe-point plane outlived its engine"
    );
    assert!(
      self.plugin.upgrade().is_none(),
      "{context}: plugin registry outlived its engine"
    );
    assert!(
      self.catalog.upgrade().is_none(),
      "{context}: catalog handle outlived its engine"
    );
  }
}

/// Advances the runtime for a bounded number of turns until the durable
/// advisory release is visible and every engine-owned weak handle is gone.
async fn settle_release<B, O>(
  catalog: &Catalog<O>,
  org_id: u64,
  db_id: u64,
  lock_id: Option<AdvisoryLockId>,
  refs: &CoreWeakRefs<B>,
) -> Result<bool, Box<dyn error::Error>>
where
  B: KvStore + Clone + 'static,
  O: KvStore + Clone + 'static,
{
  let mut write_done = lock_id.is_none();
  for _ in 0..RELEASE_SETTLE_STEPS {
    hio::yield_now().await;
    if !write_done {
      write_done = match lock_id {
        Some(id) => catalog
          .get_advisory_lock(org_id, db_id, id, TimeoutBudget::empty())
          .await?
          .is_none(),
        None => true,
      };
    }
    if write_done && refs.all_dead() {
      return Ok(true);
    }
  }
  Ok(false)
}

#[test]
fn gv4_58_local_state_is_isolated_across_reused_engine_addresses() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let keyspace_id = codec.id().get();
    let store = cluster.scoped(codec);
    let plane = Rc::new(MockTenantPlane::new());

    let bootstrap = build_engine(&cfg, &store, &plane, 1)?;
    let (org_id, db_id, auth) = seed_auth(&bootstrap).await?;
    drop(bootstrap);

    let mut prev_engine: Option<MockEngineCtx<ScopedMemKvStore>> = None;
    let mut seen_addrs = BTreeSet::new();
    let mut reuse_cnt = 0_usize;
    for round in 0..ROUNDS {
      let next_raw = EngineCtx::from_backend_for_core_with_plane(
        store.clone(),
        Rc::clone(&plane),
        &cfg,
        2 + round as u32,
        0,
      )?;
      // Drop the previous RcBox right before allocating the next one so no
      // internal sub-allocation splits the freed EngineCtx chunk first.
      drop(prev_engine.take());
      let engine = Rc::new(next_raw);
      let addr = Rc::as_ptr(&engine) as usize;
      if !seen_addrs.insert(addr) {
        reuse_cnt += 1;
      }
      engine
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await?;
      // A fresh engine never observes the state of the engine that owned this
      // address before it.
      assert_eq!(
        engine.oldest_active_start_ts(),
        0,
        "snapshot watermark leaked into a reused engine address"
      );
      assert_eq!(
        engine.probe().advisory.held_cnt(),
        0,
        "advisory state leaked into a reused engine address"
      );

      // Poke every engine-owned state kind through public EngineCtx paths.
      let barrier_id = format!("anydb_ks{keyspace_id}_gv4_58_{round}");
      let pinned = pin_watermark(&engine, keyspace_id, &barrier_id)?;
      assert_eq!(
        pinned, SNAPSHOT_TS,
        "the barrier must pin this core's watermark"
      );

      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      let lock_key = 9_000_u64 + round as u64;
      exec(
        &mut session,
        &format!("SELECT pg_advisory_lock({lock_key})"),
      )
      .await?;
      assert_eq!(
        engine.probe().advisory.held_cnt(),
        1,
        "the session advisory lock must be tracked by this core"
      );
      let sub_name = format!("gv4_58_sub_{round}");
      let sub_sql = format!(
        "CREATE SUBSCRIPTION {sub_name} \
         CONNECTION 'host=127.0.0.1 port=1 dbname=postgres' \
         PUBLICATION gv4_58_pub WITH (connect = false, create_slot = false, enabled = false)"
      );
      exec(&mut session, &sub_sql).await?;
      assert!(
        engine
          .probe()
          .dir
          .borrow()
          .subscription_li(org_id, db_id)
          .any(|entry| entry.name.as_str() == sub_name.as_str()),
        "the subscription registration must land in this core directory"
      );
      drop(session);
      assert_eq!(
        engine.probe().advisory.held_cnt(),
        0,
        "dropping the session must clear its advisory lease"
      );
      assert_eq!(Rc::strong_count(&engine), 1);
      hio::yield_now().await;

      prev_engine = Some(engine);
    }
    drop(prev_engine);
    assert!(
      reuse_cnt >= 1,
      "no engine address was reused across {ROUNDS} rounds"
    );
    Ok(())
  }))
}

/// Shared fixtures of one engine-drop lifecycle round. Bundling them keeps the
/// round helper's parameter list small.
struct DropHarness<'a> {
  cfg: &'a AnyDbConfig,
  store: &'a ScopedMemKvStore,
  plane: &'a Rc<MockTenantPlane>,
  observer: &'a Catalog<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  auth: &'a SessionIdentity,
  keyspace_id: u32,
}

/// Runs one engine drop round on either the locked or the unlocked path.
async fn run_drop_round(
  harness: &DropHarness<'_>,
  node_id: u32,
  round: usize,
  with_lock: bool,
) -> TestResult {
  let DropHarness {
    cfg,
    store,
    plane,
    observer,
    org_id,
    db_id,
    auth,
    keyspace_id,
  } = *harness;
  let engine = build_engine(cfg, store, plane, node_id)?;
  engine
    .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
    .await?;
  let path = if with_lock { "locked" } else { "unlocked" };
  let barrier_id = format!("anydb_ks{keyspace_id}_gv4_58_drop_{path}_{round}");
  let pinned = pin_watermark(&engine, keyspace_id, &barrier_id)?;
  assert_eq!(
    pinned, SNAPSHOT_TS,
    "{path} round {round}: the barrier must pin this core's watermark before drop"
  );

  let lock_key = 90_000_u64 + u64::from(node_id);
  let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, lock_key);
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  if with_lock {
    exec(
      &mut session,
      &format!("SELECT pg_advisory_lock({lock_key})"),
    )
    .await?;
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      1,
      "{path} round {round}: the session advisory lock must be tracked by this core"
    );
    assert!(
      observer
        .get_advisory_lock(org_id.get(), db_id.get(), lock_id, TimeoutBudget::empty())
        .await?
        .is_some(),
      "{path} round {round}: the held advisory lock must have a durable lease before drop"
    );
  } else {
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      0,
      "{path} round {round}: the unlocked session must not track advisory locks"
    );
  }
  let sub_name = format!("gv4_58_drop_sub_{path}_{round}");
  let sub_sql = format!(
    "CREATE SUBSCRIPTION {sub_name} \
     CONNECTION 'host=127.0.0.1 port=1 dbname=postgres' \
     PUBLICATION gv4_58_pub WITH (connect = false, create_slot = false, enabled = false)"
  );
  exec(&mut session, &sub_sql).await?;

  drop(session);
  assert_eq!(
    engine.probe().advisory.held_cnt(),
    0,
    "{path} round {round}: dropping the session must clear local advisory leases synchronously"
  );

  let refs = CoreWeakRefs::capture(&engine);
  drop(engine);

  // Session release is synchronous in local counts but its durable write runs
  // on a spawned task, so reclaimed handles are observed only after bounded
  // runtime progress confirms the release write completed.
  let settled = settle_release(
    observer,
    org_id.get(),
    db_id.get(),
    with_lock.then_some(lock_id),
    &refs,
  )
  .await?;
  assert!(
    settled,
    "{path} round {round}: core state did not settle within {RELEASE_SETTLE_STEPS} steps"
  );
  refs.assert_reclaimed(&format!("{path} round {round}"));
  assert!(
    observer
      .get_advisory_lock(org_id.get(), db_id.get(), lock_id, TimeoutBudget::empty())
      .await?
      .is_none(),
    "{path} round {round}: durable advisory lease survived the completed release task"
  );

  // A fresh engine over the same storage starts with no inherited watermark
  // or advisory state from the dropped engine. Keep node_id + offset non-zero
  // under the 8-bit PID_NODE_MASK wire projection (e.g. 24 + 1000 == 1024).
  let fresh = build_engine(cfg, store, plane, node_id.saturating_add(100))?;
  fresh
    .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
    .await?;
  assert_eq!(
    fresh.oldest_active_start_ts(),
    0,
    "{path} round {round}: dropped engine watermark leaked into a fresh engine"
  );
  assert_eq!(
    fresh.probe().advisory.held_cnt(),
    0,
    "{path} round {round}: dropped engine advisory state leaked into a fresh engine"
  );
  Ok(())
}

#[test]
fn gv4_58_engine_drop_reclaims_core_state_and_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let keyspace_id = codec.id().get();
    let store = cluster.scoped(codec);
    let plane = Rc::new(MockTenantPlane::new());

    let bootstrap = build_engine(&cfg, &store, &plane, 1)?;
    let (org_id, db_id, auth) = seed_auth(&bootstrap).await?;
    drop(bootstrap);
    let observer = Catalog::new(store.clone())?;
    let harness = DropHarness {
      cfg: &cfg,
      store: &store,
      plane: &plane,
      observer: &observer,
      org_id,
      db_id,
      auth: &auth,
      keyspace_id,
    };

    for with_lock in [true, false] {
      let node_base = if with_lock { 20 } else { 60 };
      for round in 0..LIFECYCLE_ROUNDS {
        run_drop_round(&harness, node_base + round as u32, round, with_lock).await?;
      }
    }
    Ok(())
  }))
}

#[test]
fn gv4_58_blocked_release_fails_within_bounded_steps() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let keyspace_id = codec.id().get();
    let store = cluster.scoped(codec);
    let (probe_store, metric) = ProbeStore::new(store.clone());
    let plane = Rc::new(MockTenantPlane::new());

    let bootstrap = build_engine(&cfg, &store, &plane, 1)?;
    let (org_id, db_id, auth) = seed_auth(&bootstrap).await?;
    drop(bootstrap);
    let observer = Catalog::new(store.clone())?;

    let engine = build_engine(&cfg, &probe_store, &plane, 90)?;
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let barrier_id = format!("anydb_ks{keyspace_id}_gv4_58_blocked");
    let pinned = pin_watermark(&engine, keyspace_id, &barrier_id)?;
    assert_eq!(
      pinned, SNAPSHOT_TS,
      "the barrier must pin this core's watermark before the blocked drop"
    );

    let lock_key = 95_858_u64;
    let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, lock_key);
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(
      &mut session,
      &format!("SELECT pg_advisory_lock({lock_key})"),
    )
    .await?;
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      1,
      "the session advisory lock must be tracked by this core"
    );
    assert!(
      observer
        .get_advisory_lock(org_id.get(), db_id.get(), lock_id, TimeoutBudget::empty())
        .await?
        .is_some(),
      "the held advisory lock must have a durable lease before the blocked drop"
    );

    let refs = CoreWeakRefs::capture(&engine);
    let gate = Rc::new(Notify::new());
    *metric.pause_gate.borrow_mut() = Some(Rc::clone(&gate));
    drop(session);
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      0,
      "dropping the session must clear local advisory leases synchronously"
    );
    drop(engine);

    let settled =
      settle_release(&observer, org_id.get(), db_id.get(), Some(lock_id), &refs).await?;
    assert!(
      !settled,
      "a blocked release task must fail settlement within {RELEASE_SETTLE_STEPS} bounded steps"
    );
    assert!(
      observer
        .get_advisory_lock(org_id.get(), db_id.get(), lock_id, TimeoutBudget::empty())
        .await?
        .is_some(),
      "a blocked release task must keep the durable lease"
    );
    assert!(
      refs.advisory.upgrade().is_some(),
      "a blocked release task must keep its advisory manager alive"
    );

    *metric.pause_gate.borrow_mut() = None;
    gate.notify_one();
    let settled =
      settle_release(&observer, org_id.get(), db_id.get(), Some(lock_id), &refs).await?;
    assert!(
      settled,
      "unblocking the release must settle within {RELEASE_SETTLE_STEPS} bounded steps"
    );
    refs.assert_reclaimed("unblocked drop");
    assert!(
      observer
        .get_advisory_lock(org_id.get(), db_id.get(), lock_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "the unblocked release must delete the durable advisory lease"
    );
    Ok(())
  }))
}
