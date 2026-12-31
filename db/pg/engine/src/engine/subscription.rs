//! Distributed inbound subscription ownership and lifecycle coordination.

use core::{cell::Cell, marker::PhantomData};
use std::rc::Rc;

use anydb_autoid::{KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId, KeyRange, LeaseOwnerId, hlc_to_tso_u64, random_fill};
use anydb_catalog::{Catalog, CatalogInvalidation};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::KeyspaceId;
use hio_exec::{try_spawn_local, yield_now};
use hipstr::LocalHipStr;

use super::{core_state::CoreState, *};
use crate::{
  catalog_store::load_subscription_point_li,
  repl_sub::{SubscribeCtx, SubscribeRun, spawn_subscription},
  sql::pinned,
  tier2::Tier2State,
};

const CLEANUP_SCAN_LIMIT: u32 = 1_024;

mod registry;
pub(crate) use registry::SubEngineRegistry;
use registry::*;

/// Owned handles needed to launch and reconcile inbound subscription workers.
///
/// The handles let CDC invalidation tasks coordinate workers asynchronously
/// without keeping a strong `EngineCtx` or creating a second engine.
struct SubscriptionHandles<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  backend: B,
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  auto_id: Rc<AutoIdCache<B>>,
  sys_id: Rc<SysIdAllocator<KvAutoIdStore<B>>>,
  tier2: Tier2State<B>,
  keyspace_id: KeyspaceId,
  sub_abort: Rc<RefCell<SubAbortMap>>,
  owner_base: [u8; 16],
  core: Rc<CoreState>,
  reconcile_gen: Rc<Cell<u64>>,
  _plane: PhantomData<P>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SubscriptionHandles<B, P> {
  fn from_engine(engine: &EngineCtx<B, P>) -> Self {
    Self {
      backend: engine.backend.clone(),
      catalog: Rc::clone(&engine.catalog.kv),
      dir: Rc::clone(&engine.catalog.dir),
      auto_id: Rc::clone(&engine.catalog.auto_id),
      sys_id: Rc::clone(&engine.catalog.sys_id),
      tier2: engine.tier2.clone_repl_handle(),
      keyspace_id: engine.store.keyspace.id(),
      sub_abort: Rc::clone(&engine.cluster.sub_abort),
      owner_base: subscription_owner_raw(engine),
      core: Rc::clone(&engine.core),
      reconcile_gen: Rc::clone(&engine.sub_reconcile_gen),
      _plane: PhantomData,
    }
  }

  /// Builds a distinct KV lease owner for one worker run.
  ///
  /// The low core/node identity keeps reaper attribution, while the random
  /// high word makes every run a new lease generation so an old worker can
  /// never renew or release a successor's lease.
  fn owner_for_run(&self, run_id: u64) -> LeaseOwnerId {
    let mut raw = self.owner_base;
    let mut high = [0_u8; 8];
    if random_fill(&mut high).is_err() {
      high = run_id.to_be_bytes();
    }
    raw[8..16].copy_from_slice(&high);
    LeaseOwnerId::new(raw)
  }

  fn next_reconcile_gen(&self) -> u64 {
    let next = self.reconcile_gen.get().saturating_add(1);
    self.reconcile_gen.set(next);
    next
  }

  fn is_reconcile_current(&self, generation: u64) -> bool {
    self.reconcile_gen.get() == generation
  }

  fn is_running(&self, org_id: OrgId, db_id: DatabaseId, entry: &SubscriptionEntry) -> bool {
    let key = (org_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self
      .sub_abort
      .borrow()
      .get(&key)
      .is_some_and(|(id, _)| subscription_run_oid(*id) == entry.pg_oid)
  }

  fn launch_registered(
    &self,
    target: LaunchTarget<'_>,
    run: WorkerRun,
    engine_rc: Option<Rc<EngineCtx<B, P>>>,
    auth: Option<SessionIdentity>,
  ) {
    let (org_id, db_id, entry) = target;
    let (run_id, abort, done) = run;
    let weak_sub = Rc::downgrade(&self.sub_abort);
    let owner_id = self.owner_for_run(run_id);
    let on_exit: Rc<dyn Fn(u64)> = Rc::new(move |run_id| {
      done.mark_done();
      SUB_RUN_DONE.with(|done_map| {
        done_map.borrow_mut().remove(&run_id);
      });
      if let Some(map) = weak_sub.upgrade() {
        let mut map = map.borrow_mut();
        let stale_li: Vec<_> = map
          .iter()
          .filter_map(|(key, (id, _))| (*id == run_id).then_some(key.clone()))
          .collect();
        for key in stale_li {
          map.remove(&key);
        }
      }
    });
    spawn_subscription(
      SubscribeCtx {
        backend: self.backend.clone(),
        catalog: Rc::clone(&self.catalog),
        dir: Rc::clone(&self.dir),
        auto_id: Rc::clone(&self.auto_id),
        sys_id: Rc::clone(&self.sys_id),
        tier2: self.tier2.clone_repl_handle(),
        keyspace_id: self.keyspace_id,
        engine_rc,
        auth,
      },
      SubscribeRun {
        owner_id,
        org_id,
        db_id,
        entry: entry.clone(),
        run_id,
        abort,
        on_exit,
      },
    );
  }

  fn launch(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: &SubscriptionEntry,
    engine_rc: Option<Rc<EngineCtx<B, P>>>,
    auth: Option<SessionIdentity>,
  ) {
    let (run_id, abort, done) =
      register_in_map(&self.sub_abort, org_id, db_id, entry.pg_oid, &entry.name);
    self.launch_registered(
      (org_id, db_id, entry),
      (run_id, abort, done),
      engine_rc,
      auth,
    );
  }

  /// Stops workers of one database whose generation disappeared or disabled,
  /// returning the dropped generations whose durable state must be removed.
  fn stop_stale_runs(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
  ) -> StoppedRuns {
    let candidates: Vec<_> = {
      let map = self.sub_abort.borrow();
      map
        .iter()
        .filter_map(|((org, db, name), (id, _))| {
          if *org != org_id || *db != db_id {
            return None;
          }
          let pg_oid = subscription_run_oid(*id);
          let enabled = entries.iter().any(|entry| {
            entry.enabled && entry.pg_oid == pg_oid && entry.name.as_str() == name.as_str()
          });
          (!enabled).then(|| (org_id, db_id, name.clone(), *id, pg_oid))
        })
        .collect()
    };
    let mut dropped_li = Vec::new();
    let mut done_li = Vec::new();
    if candidates.is_empty() {
      return (dropped_li, done_li);
    }
    let mut map = self.sub_abort.borrow_mut();
    for (org_id, db_id, name, id, pg_oid) in candidates {
      let key = (org_id, db_id, name.clone());
      if map.get(&key).is_some_and(|(current, _)| *current == id)
        && let Some((_, source)) = map.remove(&key)
      {
        if let Some(done) = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&id).cloned()) {
          done_li.push(done);
        }
        source.abort();
        let still_exist = entries.iter().any(|entry| entry.pg_oid == pg_oid);
        if !still_exist && !dropped_li.contains(&pg_oid) {
          dropped_li.push(pg_oid);
        }
      }
    }
    (dropped_li, done_li)
  }

  fn launch_enabled(&self, org_id: OrgId, db_id: DatabaseId, entries: &[SubscriptionEntry]) {
    let (engine_rc, auth): EngineLookup<B, P> = self.core.sub_registry().lookup(org_id, db_id);
    for entry in entries {
      if !entry.enabled || entry.conninfo.trim().is_empty() || self.is_running(org_id, db_id, entry)
      {
        continue;
      }
      self.launch(org_id, db_id, entry, engine_rc.clone(), auth.clone());
    }
  }

  fn reconcile_entries_sync(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
  ) {
    let _ = self.stop_stale_runs(org_id, db_id, entries);
    self.launch_enabled(org_id, db_id, entries);
  }

  async fn reconcile_entries_async(
    self: &Rc<Self>,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
    old_dir_li: &[SubscriptionEntry],
    generation: u64,
  ) {
    let (mut dropped_li, done_li) = self.stop_stale_runs(org_id, db_id, entries);
    for done in &done_li {
      let _ = wait_worker_done(done, TimeoutBudget::empty()).await;
    }
    if !self.is_reconcile_current(generation) {
      return;
    }
    for old in old_dir_li {
      if !entries.iter().any(|entry| entry.pg_oid == old.pg_oid)
        && !dropped_li.contains(&old.pg_oid)
      {
        dropped_li.push(old.pg_oid);
      }
    }
    self.launch_enabled(org_id, db_id, entries);
    if dropped_li.is_empty() {
      return;
    }
    yield_now().await;
    if !self.is_reconcile_current(generation) {
      return;
    }
    for pg_oid in dropped_li {
      if let Err(err) = cleanup_subscription_state_in_catalog(
        &self.catalog,
        org_id,
        db_id,
        pg_oid,
        TimeoutBudget::empty(),
      )
      .await
      {
        log::warn!(
          "subscription state cleanup failed for oid={pg_oid} org={} db={}: {err}",
          org_id.get(),
          db_id.get()
        );
      }
    }
  }

  async fn reconcile_db_from_storage(
    self: &Rc<Self>,
    org_id: OrgId,
    db_id: DatabaseId,
    generation: u64,
  ) -> Result<()> {
    let old_dir_li: Vec<SubscriptionEntry> = self
      .dir
      .borrow()
      .subscription_li(org_id, db_id)
      .cloned()
      .collect();
    let entry_li = load_subscription_point_li(
      &self.catalog,
      org_id,
      db_id,
      DEFAULT_SCHEMA_ID,
      TimeoutBudget::empty(),
    )
    .await?;
    if !self.is_reconcile_current(generation) {
      return Ok(());
    }
    if !self
      .dir
      .borrow_mut()
      .replace_subscriptions(org_id, db_id, &entry_li)
    {
      return Ok(());
    }
    self
      .reconcile_entries_async(org_id, db_id, &entry_li, &old_dir_li, generation)
      .await;
    Ok(())
  }
}

async fn cleanup_subscription_state_in_catalog<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  let sync_key = subscription_state_key(org_id, db_id, pg_oid);
  let mut key_li = Vec::new();
  let range = KeyRange::prefix_range(&sync_key);
  let (begin, end) = range.to_kv_bounds();
  let mut cursor = begin;
  let deadline = budget.effective_deadline_checked()?;
  let txn = catalog
    .backend()
    .begin(deadline)
    .await
    .map_err(CatalogError::Kv)?;
  let ts = hlc_to_tso_u64(txn.start_ts())?;
  let _ = txn.rollback().await;
  loop {
    let (pair_li, next) = catalog
      .scan_page_at(cursor, end.clone(), ts, CLEANUP_SCAN_LIMIT, budget)
      .await?;
    if pair_li.is_empty() {
      break;
    }
    key_li.extend(pair_li.into_iter().map(|(key, _)| key));
    let Some(next) = next else {
      break;
    };
    if next >= end {
      break;
    }
    cursor = next;
  }
  if !key_li.is_empty() {
    catalog.delete_raw_li(&key_li, budget).await?;
  }
  Ok(())
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Aborts every local subscription worker of this core matching `matches`.
  fn stop_registered_workers<F>(&self, mut matches: F) -> Vec<DoneFlag>
  where
    F: FnMut(OrgId, DatabaseId, &str, u32) -> bool,
  {
    let removed: Vec<(u64, AbortSource)> = {
      let mut map = self.cluster.sub_abort.borrow_mut();
      let keys: Vec<_> = map
        .iter()
        .filter(|(key, (run_id, _))| {
          matches(key.0, key.1, key.2.as_str(), subscription_run_oid(*run_id))
        })
        .map(|(key, _)| key.clone())
        .collect();
      keys
        .into_iter()
        .filter_map(|key| map.remove(&key))
        .collect()
    };
    let mut done_li = Vec::new();
    for (run_id, source) in removed {
      source.abort();
      if let Some(done) = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&run_id).cloned()) {
        done_li.push(done);
      }
    }
    done_li
  }

  /// Stops and removes any active inbound subscription task matching `name`.
  pub(crate) fn stop_subscription(&self, org_id: OrgId, db_id: DatabaseId, name: &str) {
    self.bump_sub_reconcile_gen();
    if let Some((_, source)) =
      self
        .cluster
        .sub_abort
        .borrow_mut()
        .remove(&(org_id, db_id, LocalHipStr::from(name)))
    {
      source.abort();
    }
  }

  /// Stops every active inbound subscription task of one database.
  pub(crate) fn stop_db_subscriptions(&self, org_id: OrgId, db_id: DatabaseId) {
    self.bump_sub_reconcile_gen();
    let removed_li: Vec<_> = {
      let mut map = self.cluster.sub_abort.borrow_mut();
      let key_li: Vec<_> = map
        .keys()
        .filter(|(org, db, _)| *org == org_id && *db == db_id)
        .cloned()
        .collect();
      key_li
        .into_iter()
        .filter_map(|key| map.remove(&key).map(|(_, source)| source))
        .collect()
    };
    for source in removed_li {
      source.abort();
    }
  }

  /// Registers a fresh abort handle for a subscription, aborting any previous run.
  pub(crate) fn register_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
    name: &str,
  ) -> (u64, AbortToken, DoneFlag) {
    register_in_map(&self.cluster.sub_abort, org_id, db_id, pg_oid, name)
  }

  /// Aborts one local subscription worker and waits for it to leave its apply
  /// paths before DROP removes durable state.
  pub(crate) async fn stop_subscription_and_wait(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.bump_sub_reconcile_gen();
    let mut done_li = Vec::new();
    let target = {
      let mut map = self.cluster.sub_abort.borrow_mut();
      map
        .remove(&(org_id, db_id, LocalHipStr::from(name)))
        .map(|(run_id, source)| {
          let done = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&run_id).cloned());
          source.abort();
          done
        })
    };
    let had_target = target.is_some();
    if let Some(done) = target.flatten() {
      done_li.push(done);
    }
    done_li.extend(self.stop_registered_workers(|org, db, worker_name, _| {
      org == org_id && db == db_id && worker_name == name
    }));
    if done_li.is_empty() && had_target {
      yield_now().await;
    }
    for done in &done_li {
      wait_worker_done(done, budget).await?;
    }
    Ok(())
  }

  /// Moves the abort registration when a subscription is renamed.
  pub(crate) fn rename_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.cluster.sub_abort.borrow_mut();
    if let Some(entry) = map.remove(&(org_id, db_id, LocalHipStr::from(old_name))) {
      map.insert((org_id, db_id, LocalHipStr::from(new_name)), entry);
    }
  }

  /// Starts one subscription worker with an authenticated session context.
  pub(crate) fn launch_subscription(
    &self,
    engine_rc: Option<Rc<EngineCtx<B, P>>>,
    auth: &SessionIdentity,
    entry: &SubscriptionEntry,
  ) {
    self.bump_sub_reconcile_gen();
    if let Some(rc) = engine_rc.as_ref() {
      self.core.sub_registry().register(rc, auth);
    }
    if !entry.enabled || entry.conninfo.trim().is_empty() {
      return;
    }
    let org_id = OrgId::new(auth.tenant_id.get());
    let handles = SubscriptionHandles::from_engine(self);
    let (run_id, abort, done) = self.register_subscription_abort(
      org_id,
      DatabaseId::new(auth.db_id.get()),
      entry.pg_oid,
      &entry.name,
    );
    handles.launch_registered(
      (org_id, DatabaseId::new(auth.db_id.get()), entry),
      (run_id, abort, done),
      engine_rc,
      Some(auth.clone()),
    );
  }

  /// Reconciles workers against freshly loaded directory subscription rows.
  pub(crate) fn reconcile_loaded_subscriptions(&self, org_id: OrgId, db_id: DatabaseId) {
    let entries: Vec<SubscriptionEntry> = self
      .catalog
      .dir
      .borrow()
      .subscription_li(org_id, db_id)
      .cloned()
      .collect();
    let handles = SubscriptionHandles::from_engine(self);
    let _ = handles.next_reconcile_gen();
    handles.reconcile_entries_sync(org_id, db_id, &entries);
  }

  /// Schedules one asynchronous storage-backed subscription reconciliation.
  pub(crate) fn schedule_subscription_reconcile(&self, org_id: OrgId, db_id: DatabaseId) {
    let handles = Rc::new(SubscriptionHandles::from_engine(self));
    let generation = handles.next_reconcile_gen();
    if let Err(err) = try_spawn_local(pinned(|| async move {
      if let Err(err) = handles
        .reconcile_db_from_storage(org_id, db_id, generation)
        .await
      {
        log::warn!(
          "subscription reconciliation failed for org={} db={}: {err}",
          org_id.get(),
          db_id.get()
        );
      }
    })) {
      log::warn!(
        "subscription reconciliation spawn failed for org={} db={}: {err}",
        org_id.get(),
        db_id.get()
      );
    }
  }

  /// Deletes durable sync, pending-commit and initial-copy keys of one sub.
  pub(crate) async fn cleanup_subscription_state(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.bump_sub_reconcile_gen();
    // Notify sibling workers of the node before deleting their durable state;
    // workers on other threads are additionally fenced by the lease assertion.
    self.forward_invalidation(CatalogInvalidation::database(org_id.get(), db_id.get()));
    let done_li =
      self.stop_registered_workers(|org, db, _, oid| org == org_id && db == db_id && oid == pg_oid);
    for done in &done_li {
      wait_worker_done(done, budget).await?;
    }
    yield_now().await;
    self.bump_sub_reconcile_gen();
    // Clear durable state before releasing the lease so a successor cannot
    // acquire and write between key deletion and lease release.
    cleanup_subscription_state_in_catalog(&self.catalog.kv, org_id, db_id, pg_oid, budget).await?;
    self.bump_sub_reconcile_gen();
    let slot_id = u64::from(pg_oid);
    for _ in 0..3 {
      match self
        .catalog
        .kv
        .get_sub_lease(org_id.get(), db_id.get(), slot_id, budget)
        .await
      {
        Ok(Some(lease)) => {
          match self
            .catalog
            .kv
            .release_sub_lease(org_id.get(), db_id.get(), slot_id, lease.owner_id, budget)
            .await
          {
            Ok(true) => break,
            Ok(false) => continue,
            Err(err) => {
              log::debug!("subscription lease release failed during drop: {err}");
              break;
            }
          }
        }
        Ok(None) => break,
        Err(err) => {
          log::debug!("subscription lease read failed during drop: {err}");
          break;
        }
      }
    }
    self.bump_sub_reconcile_gen();
    Ok(())
  }

  /// Aborts every running background inbound subscription of one org.
  pub(crate) fn stop_org_subscription(&self, org_id: OrgId) {
    self.bump_sub_reconcile_gen();
    let mut map = self.cluster.sub_abort.borrow_mut();
    let key_li: Vec<_> = map
      .keys()
      .filter(|(org, ..)| *org == org_id)
      .cloned()
      .collect();
    for key in key_li {
      if let Some((_, source)) = map.remove(&key) {
        source.abort();
      }
    }
  }
}

impl<B: KvStore, P: TenantPlaneSpi> EngineCtx<B, P> {
  /// Advances the subscription reconciliation generation so stale in-flight
  /// storage snapshots cannot overwrite local subscription transitions.
  pub(crate) fn bump_sub_reconcile_gen(&self) -> u64 {
    let next = self.sub_reconcile_gen.get().saturating_add(1);
    self.sub_reconcile_gen.set(next);
    next
  }

  /// Aborts every running background inbound subscription on this engine.
  pub fn stop_all_subscription(&self) {
    self.bump_sub_reconcile_gen();
    for (_, (_, source)) in self.cluster.sub_abort.borrow_mut().drain() {
      source.abort();
    }
  }
}

impl<B: KvStore, P: TenantPlaneSpi> Drop for EngineCtx<B, P> {
  fn drop(&mut self) {
    self.stop_all_subscription();
    // The watermark board and the volatile core state are engine-owned, so a
    // dropped engine releases every entry instead of leaving it in a global
    // table that the next engine at this address would inherit.
    self.lease.watermark.drop_client();
    self.core.clear();
  }
}
