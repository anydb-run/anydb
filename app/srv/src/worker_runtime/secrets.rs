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
  synced_epoch: Cell<Option<Epoch>>,
  pending_evict: RefCell<Vec<(TenantId, Box<str>)>>,
}

impl WorkerSecretHolder {
  pub(super) fn new(epoch: Epoch) -> Self {
    Self {
      keyring: RefCell::new(Rc::new(WorkerSecretKeyring::new())),
      cache: RefCell::new(WorkerSecretCache::new()),
      epoch: Cell::new(epoch),
      synced_epoch: Cell::new(None),
      pending_evict: RefCell::new(Vec::new()),
    }
  }

  pub(super) fn set_keyring(&self, keyring: WorkerSecretKeyring) {
    *self.keyring.borrow_mut() = Rc::new(keyring);
    let loaded = self.cache.borrow().loaded_workers();
    self.cache.borrow_mut().clear();
    self.synced_epoch.set(None);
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
    if cur_epoch != self.epoch.get() {
      self.epoch.set(cur_epoch);
      self.cache.borrow_mut().mark_all_stale();
      self.synced_epoch.set(None);
    }
    self.synced_epoch.get() != Some(cur_epoch)
  }

  pub(super) fn mark_epoch_synced(&self, cur_epoch: Epoch) {
    if self.epoch.get() == cur_epoch {
      self.synced_epoch.set(Some(cur_epoch));
    }
  }

  /// Loads or validates `(tenant_id, worker_name)` secrets without holding `RefCell` across `.await`,
  /// queues eviction immediately on change, and injects `env.<SECRET>` into `bundle`.
  pub(super) async fn prepare_bundle_secrets<B: KvStore>(
    &self,
    backend: &B,
    bundle: &mut WorkerBundle,
  ) -> WorkerResult<()> {
    let cur_epoch = backend.epoch();
    let _ = self.mark_epoch(cur_epoch);
    let tid = bundle.path.tenant_id;
    let module = bundle.path.module.clone();

    if !self.cache.borrow().is_loaded(tid, &module) {
      let ring = Rc::clone(&*self.keyring.borrow());
      let snap = fetch_worker_secrets(backend, tid, &module, &ring).await?;
      if self.cache.borrow_mut().apply_snapshot(tid, &module, snap) {
        self.queue_evict(&[(tid, module)]);
      }
    }
    self.cache.borrow().inject_into_bundle(bundle)
  }

  /// Refreshes all currently cached workers from KV after an epoch change or periodic tick,
  /// queueing each changed worker for eviction before the next `.await`.
  pub(super) async fn sync_loaded_on_epoch<B: KvStore>(&self, backend: &B) -> WorkerResult<usize> {
    let loaded = self.cache.borrow().loaded_workers();
    if loaded.is_empty() {
      return Ok(0);
    }
    let ring = Rc::clone(&*self.keyring.borrow());
    let mut changed_cnt = 0_usize;
    for (tid, name) in loaded {
      let snap = fetch_worker_secrets(backend, tid, &name, &ring).await?;
      if self.cache.borrow_mut().apply_snapshot(tid, &name, snap) {
        self.queue_evict(&[(tid, name)]);
        changed_cnt = changed_cnt.saturating_add(1);
      }
    }
    Ok(changed_cnt)
  }

  /// Polls `worker_secret` CDC updates in bounded pages and queues affected workers after each page.
  pub(super) async fn poll_cdc<C: CdcSource>(&self, cdc: &C) -> WorkerResult<usize> {
    let ring = Rc::clone(&*self.keyring.borrow());
    let mut changed_cnt = 0_usize;
    for _ in 0..64 {
      let cursor = self.cache.borrow().cdc_cursor();
      let batch = fetch_secret_cdc_batch(cdc, cursor, &ring).await?;
      let (page_changed, has_more) = self.cache.borrow_mut().apply_cdc_batch(batch)?;
      if !page_changed.is_empty() {
        changed_cnt = changed_cnt.saturating_add(page_changed.len());
        self.queue_evict(&page_changed);
      }
      if !has_more {
        break;
      }
    }
    Ok(changed_cnt)
  }
}
