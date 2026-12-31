//! Per-core worker secret keyring, snapshot/CDC refresh, and zeroize-safe injection (`SO1_05`).

use core::{
  cell::{Cell, RefCell},
  mem,
};
use std::rc::Rc;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::{Epoch, TenantId};
use anydb_spi_worker::{WorkerBundle, WorkerResult};
use anydb_worker_host::{
  WorkerSecretCache, WorkerSecretKeyring, fetch_secret_cdc_batch, fetch_worker_secrets,
};

pub(super) struct WorkerSecretHolder {
  keyring: RefCell<Rc<WorkerSecretKeyring>>,
  cache: RefCell<WorkerSecretCache>,
  epoch: Cell<Epoch>,
  pending_evict: RefCell<Vec<(TenantId, Box<str>)>>,
}

impl WorkerSecretHolder {
  pub(super) fn new(epoch: Epoch) -> Self {
    Self {
      keyring: RefCell::new(Rc::new(WorkerSecretKeyring::new())),
      cache: RefCell::new(WorkerSecretCache::new()),
      epoch: Cell::new(epoch),
      pending_evict: RefCell::new(Vec::new()),
    }
  }

  pub(super) fn set_keyring(&self, keyring: WorkerSecretKeyring) {
    *self.keyring.borrow_mut() = Rc::new(keyring);
    let loaded = self.cache.borrow().loaded_workers();
    self.cache.borrow_mut().clear();
    self.queue_evict(&loaded);
  }

  fn queue_evict(&self, workers: &[(TenantId, Box<str>)]) {
    if workers.is_empty() {
      return;
    }
    let mut pending = self.pending_evict.borrow_mut();
    for (tid, name) in workers {
      if !pending
        .iter()
        .any(|(existing_tid, existing_name)| existing_tid == tid && existing_name == name)
      {
        pending.push((*tid, name.clone()));
      }
    }
  }

  pub(super) fn take_evict(&self, tenant_id: TenantId, module: &str) -> bool {
    let mut pending = self.pending_evict.borrow_mut();
    let before = pending.len();
    pending.retain(|(tid, name)| !(*tid == tenant_id && name.as_ref() == module));
    pending.len() != before
  }

  pub(super) fn drain_evict(&self) -> Vec<(TenantId, Box<str>)> {
    mem::take(&mut *self.pending_evict.borrow_mut())
  }

  pub(super) fn mark_epoch(&self, cur_epoch: Epoch) -> bool {
    if cur_epoch == self.epoch.get() {
      return false;
    }
    self.epoch.set(cur_epoch);
    self.cache.borrow_mut().mark_all_stale();
    true
  }

  /// Loads or validates `(tenant_id, worker_name)` secrets without holding `RefCell` across `.await`,
  /// injects `env.<SECRET>` into `bundle`, and returns `true` when cached isolates must be evicted.
  pub(super) async fn prepare_bundle_secrets<B: KvStore>(
    &self,
    backend: &B,
    bundle: &mut WorkerBundle,
  ) -> WorkerResult<bool> {
    let cur_epoch = backend.epoch();
    let _ = self.mark_epoch(cur_epoch);
    let tid = bundle.path.tenant_id;
    let module = bundle.path.module.clone();
    let mut evict_needed = false;

    if !self.cache.borrow().is_loaded(tid, &module) {
      let ring = Rc::clone(&*self.keyring.borrow());
      let snap = fetch_worker_secrets(backend, tid, &module, &ring).await?;
      if self.cache.borrow_mut().apply_snapshot(tid, &module, snap) {
        evict_needed = true;
      }
    }
    if self.take_evict(tid, &module) {
      evict_needed = true;
    }
    self.cache.borrow().inject_into_bundle(bundle)?;
    Ok(evict_needed)
  }

  /// Refreshes all currently cached workers from KV after an epoch change or periodic tick.
  pub(super) async fn sync_loaded_on_epoch<B: KvStore>(&self, backend: &B) -> WorkerResult<usize> {
    let loaded = self.cache.borrow().loaded_workers();
    if loaded.is_empty() {
      return Ok(0);
    }
    let ring = Rc::clone(&*self.keyring.borrow());
    let mut changed = Vec::new();
    for (tid, name) in loaded {
      let snap = fetch_worker_secrets(backend, tid, &name, &ring).await?;
      if self.cache.borrow_mut().apply_snapshot(tid, &name, snap) {
        changed.push((tid, name));
      }
    }
    let cnt = changed.len();
    self.queue_evict(&changed);
    Ok(cnt)
  }

  /// Polls `worker_secret` CDC updates in bounded pages and queues affected workers for eviction.
  pub(super) async fn poll_cdc<C: CdcSource>(&self, cdc: &C) -> WorkerResult<usize> {
    let ring = Rc::clone(&*self.keyring.borrow());
    let mut changed = Vec::new();
    for _ in 0..64 {
      let cursor = self.cache.borrow().cdc_cursor();
      let batch = fetch_secret_cdc_batch(cdc, cursor, &ring).await?;
      let (page_changed, has_more) = self.cache.borrow_mut().apply_cdc_batch(batch)?;
      for (tid, name) in page_changed {
        if !changed
          .iter()
          .any(|(existing_tid, existing_name)| *existing_tid == tid && *existing_name == name)
        {
          changed.push((tid, name));
        }
      }
      if !has_more {
        break;
      }
    }
    let cnt = changed.len();
    self.queue_evict(&changed);
    Ok(cnt)
  }
}
