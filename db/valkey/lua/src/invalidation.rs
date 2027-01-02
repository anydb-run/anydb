//! Cross-core script and function cache invalidation.
//!
//! Every core keeps a directory of the resources whose caches it holds.
//! Publishers route a notice carrying the full resource key and category to
//! each registered holder through bounded channels, and confirmed changes wait
//! for every holder to apply the notice before reporting success.

use core::{
  cell::{Cell, RefCell},
  mem,
};
use std::{rc::Rc, sync::OnceLock};

use hio_chan::{AsyncRx, MRx, MTx, TrySendErr, mpmc, mpsc};
use ihash::{HashMap, HashMapExt};

use crate::registry::{CORE_CACHE, FunctionRegistry, InvalidateKind, ResourceKey};

/// Notices buffered per core while the owning tasks drain them.
const CORE_QUEUE_CAP: usize = 256;

type NoticeSender = MTx<mpsc::Ring<Notice>>;
type NoticeReceiver = AsyncRx<mpsc::Ring<Notice>>;
type AckSender = MTx<mpsc::Ring<()>>;
type LockSender = MTx<mpmc::Ring<Registry>>;
type LockReceiver = MRx<mpmc::Ring<Registry>>;

/// Outcome of applying one invalidation on the current core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ApplyOutcome {
  /// The cached entry existed and was cleared.
  Applied,
  /// No cache entry for the resource exists on this core.
  Absent,
  /// A core cache borrow is in progress; the notice must be retried later.
  Busy,
}

enum NoticeKind {
  Apply(ResourceKey, InvalidateKind),
  FlushDirty,
}

/// One invalidation carrying either a direct notice or a dirty-queue wake signal.
struct Notice {
  payload: NoticeKind,
  ack: Option<AckSender>,
}

#[derive(Clone, Copy, Default)]
struct DirtyFlags {
  scripts: bool,
  function_reload: bool,
  function_version: Option<u64>,
}

impl DirtyFlags {
  fn record(&mut self, kind: InvalidateKind) {
    match kind {
      InvalidateKind::Scripts => self.scripts = true,
      InvalidateKind::FunctionReload => self.function_reload = true,
      InvalidateKind::Functions(version) => {
        self.function_version = Some(
          self
            .function_version
            .map_or(version, |current| current.max(version)),
        );
      }
    }
  }

  fn push_into(&self, resource: ResourceKey, out: &mut Vec<(ResourceKey, InvalidateKind)>) {
    if self.scripts {
      out.push((resource, InvalidateKind::Scripts));
    }
    if self.function_reload {
      out.push((resource, InvalidateKind::FunctionReload));
    }
    if let Some(version) = self.function_version {
      out.push((resource, InvalidateKind::Functions(version)));
    }
  }
}

struct CoreEntry {
  tx: NoticeSender,
  dirty: HashMap<ResourceKey, DirtyFlags>,
}

struct Registry {
  next_id: u64,
  cores: HashMap<u64, CoreEntry>,
  holders: HashMap<ResourceKey, Vec<u64>>,
}

impl Registry {
  fn new() -> Self {
    Self {
      next_id: 0,
      cores: HashMap::new(),
      holders: HashMap::new(),
    }
  }

  fn remove_core(&mut self, id: u64) {
    self.cores.remove(&id);
    self.holders.retain(|_, ids| {
      ids.retain(|core| *core != id);
      !ids.is_empty()
    });
  }
}

/// Exclusive access to the process-wide directory through a one-token channel.
///
/// The token channel keeps the directory shareable without locks: a caller
/// blocks until the single [`Registry`] value arrives and returns it when the
/// operation finishes.
struct RegistrySlot {
  tx: LockSender,
  rx: LockReceiver,
}

impl RegistrySlot {
  fn new() -> Self {
    let (tx, rx) = mpmc::bounded_block::<Registry>(1);
    let _ = tx.send(Registry::new());
    Self { tx, rx }
  }

  fn lock(&self) -> RegistryGuard<'_> {
    let registry = self.rx.recv().unwrap_or_else(|_| Registry::new());
    RegistryGuard {
      slot: self,
      registry,
    }
  }
}

struct RegistryGuard<'a> {
  slot: &'a RegistrySlot,
  registry: Registry,
}

impl Drop for RegistryGuard<'_> {
  fn drop(&mut self) {
    let registry = mem::replace(&mut self.registry, Registry::new());
    let _ = self.slot.tx.send(registry);
  }
}

static REGISTRY: OnceLock<RegistrySlot> = OnceLock::new();

struct CoreMeta {
  id: u64,
  active: bool,
  alive: Rc<Cell<bool>>,
  receiver: Rc<RefCell<Option<NoticeReceiver>>>,
  _guard: CoreGuard,
}

struct CoreGuard(u64);

impl Drop for CoreGuard {
  fn drop(&mut self) {
    unregister_core(self.0);
  }
}

struct AliveGuard(Rc<Cell<bool>>);

impl Drop for AliveGuard {
  fn drop(&mut self) {
    self.0.set(false);
  }
}

thread_local! {
  static CORE: RefCell<Option<CoreMeta>> = const { RefCell::new(None) };
  /// Notices deferred because a core cache borrow prevented an immediate apply.
  static DEFERRED: RefCell<Vec<Notice>> = const { RefCell::new(Vec::new()) };
  /// Resource entries that failed an immediate reset after an executor rebuild.
  static PENDING_RESET: RefCell<Vec<ResourceKey>> = const { RefCell::new(Vec::new()) };
  /// Set when the cache directory borrow failed during a full reset.
  static PENDING_FULL_RESET: Cell<bool> = const { Cell::new(false) };
}

impl FunctionRegistry {
  /// Whether the mirror must be reconciled from the persistent directory.
  #[must_use]
  pub(crate) fn needs_sync(&self) -> bool {
    self.reload_seq > self.synced_reload_seq
      || match (self.version, self.required_version) {
        (None, _) => true,
        (Some(current), Some(required)) => current < required,
        (Some(_), None) => false,
      }
  }

  /// Marks the mirror stale when a peer published a newer directory version.
  pub(crate) fn mark_stale(&mut self, version: u64) {
    if self.version.is_some_and(|current| current >= version) {
      return;
    }
    self.required_version = Some(
      self
        .required_version
        .map_or(version, |current| current.max(version)),
    );
  }

  /// Marks an unknown commit outcome that requires one fresh directory read.
  pub(crate) fn mark_dirty(&mut self) {
    self.reload_seq = self.reload_seq.saturating_add(1);
  }

  /// Forgets the committed version so the next sync reloads from storage,
  /// while preserving pending version requirements and unsynced reload
  /// requests.
  pub(crate) fn reset_mirror_for_rebuild(&mut self) {
    self.version = None;
    self.reload_seq = self.reload_seq.saturating_add(1);
  }

  /// Current reload sequence observed on this core.
  #[must_use]
  pub(crate) fn reload_seq(&self) -> u64 {
    self.reload_seq
  }

  /// Records that a local reload reached `seq`.
  pub(crate) fn mark_reload_synced(&mut self, seq: u64) {
    self.synced_reload_seq = self.synced_reload_seq.max(seq);
  }

  /// Records that the mirror now matches one committed directory version.
  pub(crate) fn set_synced(&mut self, version: u64) {
    self.version = Some(version);
    if self
      .required_version
      .is_some_and(|required| required <= version)
    {
      self.required_version = None;
    }
  }

  /// Highest directory version that still must be applied to this mirror.
  #[must_use]
  pub(crate) fn required_version(&self) -> Option<u64> {
    self.required_version
  }

  /// Keeps invalidations observed while a replacement mirror was loading.
  pub(crate) fn merge_state(
    &mut self,
    reload_seq: u64,
    required: Option<u64>,
    synced_reload_seq: u64,
  ) {
    self.reload_seq = self.reload_seq.max(reload_seq);
    self.synced_reload_seq = self.synced_reload_seq.max(synced_reload_seq);
    if let Some(required) = required {
      self.required_version = Some(
        self
          .required_version
          .map_or(required, |current| current.max(required)),
      );
    }
  }
}

fn with_registry<T>(f: impl FnOnce(&mut Registry) -> T) -> T {
  let slot = REGISTRY.get_or_init(RegistrySlot::new);
  let mut guard = slot.lock();
  f(&mut guard.registry)
}

fn allocate_core(tx: NoticeSender) -> u64 {
  with_registry(|registry| {
    let id = registry.next_id;
    registry.next_id += 1;
    registry.cores.insert(
      id,
      CoreEntry {
        tx,
        dirty: HashMap::new(),
      },
    );
    id
  })
}

fn unregister_core(id: u64) {
  with_registry(|registry| {
    registry.remove_core(id);
  });
}

fn mark_dirty_target(core_id: u64, resource: ResourceKey, kind: InvalidateKind) {
  with_registry(|registry| {
    let Some(entry) = registry.cores.get_mut(&core_id) else {
      return;
    };
    if entry.tx.is_closed() {
      registry.remove_core(core_id);
      return;
    }
    entry.dirty.entry(resource).or_default().record(kind);
    let ping = Notice {
      payload: NoticeKind::FlushDirty,
      ack: None,
    };
    if matches!(entry.tx.try_send(ping), Err(TrySendErr::Closed(_))) {
      registry.remove_core(core_id);
    }
  });
}

fn take_dirty(core_id: u64) -> Vec<(ResourceKey, InvalidateKind)> {
  with_registry(|registry| {
    let Some(entry) = registry.cores.get_mut(&core_id) else {
      return Vec::new();
    };
    if entry.dirty.is_empty() {
      return Vec::new();
    }
    let mut out = Vec::with_capacity(entry.dirty.len());
    for (resource, flags) in entry.dirty.drain() {
      flags.push_into(resource, &mut out);
    }
    out
  })
}

fn live_core_id() -> Option<u64> {
  CORE
    .try_with(|cell| {
      let slot = cell.try_borrow().ok()?;
      let meta = slot.as_ref()?;
      meta.alive.get().then_some(meta.id)
    })
    .ok()
    .flatten()
}

fn current_core_id() -> Option<u64> {
  CORE
    .try_with(|cell| {
      let slot = cell.try_borrow().ok()?;
      slot.as_ref().map(|meta| meta.id)
    })
    .ok()
    .flatten()
}

fn has_stale_meta() -> bool {
  CORE
    .try_with(|cell| {
      cell
        .try_borrow()
        .ok()
        .is_some_and(|slot| slot.as_ref().is_some_and(|meta| !meta.alive.get()))
    })
    .unwrap_or(false)
}

fn take_stale_meta() -> Option<CoreMeta> {
  CORE
    .try_with(|cell| {
      let mut slot = cell.try_borrow_mut().ok()?;
      if slot.as_ref().is_some_and(|meta| !meta.alive.get()) {
        slot.take()
      } else {
        None
      }
    })
    .ok()
    .flatten()
}

fn add_holders(id: u64, keys: impl IntoIterator<Item = ResourceKey>) {
  with_registry(|registry| {
    for resource in keys {
      let ids = registry.holders.entry(resource).or_default();
      if !ids.contains(&id) {
        ids.push(id);
      }
    }
  });
}

fn apply_invalidation(resource: ResourceKey, kind: InvalidateKind) -> ApplyOutcome {
  CORE_CACHE
    .try_with(|registry| {
      let Ok(registry) = registry.try_borrow() else {
        return ApplyOutcome::Busy;
      };
      let Some(entry) = registry.get(&resource).and_then(|entry| entry.upgrade()) else {
        return ApplyOutcome::Absent;
      };
      match entry.try_borrow_mut() {
        Ok(mut entry) => {
          entry.invalidate(kind);
          ApplyOutcome::Applied
        }
        Err(_) => ApplyOutcome::Busy,
      }
    })
    .unwrap_or(ApplyOutcome::Absent)
}

fn reset_entry(resource: ResourceKey) -> ApplyOutcome {
  CORE_CACHE
    .try_with(|registry| {
      let Ok(registry) = registry.try_borrow() else {
        return ApplyOutcome::Busy;
      };
      let Some(entry) = registry.get(&resource).and_then(|entry| entry.upgrade()) else {
        return ApplyOutcome::Absent;
      };
      drop(registry);
      match entry.try_borrow_mut() {
        Ok(mut entry) => {
          entry.invalidate(InvalidateKind::Scripts);
          entry.functions.reset_mirror_for_rebuild();
          ApplyOutcome::Applied
        }
        Err(_) => ApplyOutcome::Busy,
      }
    })
    .unwrap_or(ApplyOutcome::Absent)
}

fn clear_entries(keys: Vec<ResourceKey>) -> Vec<ResourceKey> {
  let mut cleared = Vec::new();
  let mut pending = Vec::new();
  for key in keys {
    match reset_entry(key) {
      ApplyOutcome::Applied => cleared.push(key),
      ApplyOutcome::Absent => {}
      ApplyOutcome::Busy => pending.push(key),
    }
  }
  if !pending.is_empty() {
    PENDING_RESET.with(|slot| slot.borrow_mut().extend(pending));
  }
  cleared
}

fn reset_core_entries() -> Vec<ResourceKey> {
  let keys = CORE_CACHE
    .try_with(|registry| {
      let Ok(mut registry) = registry.try_borrow_mut() else {
        PENDING_FULL_RESET.with(|slot| slot.set(true));
        return Vec::new();
      };
      registry.retain(|_, entry| entry.strong_count() > 0);
      registry.keys().copied().collect::<Vec<_>>()
    })
    .unwrap_or_default();
  clear_entries(keys)
}

fn retry_pending_resets() {
  if PENDING_FULL_RESET.with(|slot| slot.replace(false)) {
    let cleared = reset_core_entries();
    if let Some(id) = live_core_id() {
      add_holders(id, cleared);
    }
  }
  let pending = PENDING_RESET.with(|slot| mem::take(&mut *slot.borrow_mut()));
  if pending.is_empty() {
    return;
  }
  let Some(id) = live_core_id() else {
    PENDING_RESET.with(|slot| slot.borrow_mut().extend(pending));
    return;
  };
  let cleared = clear_entries(pending);
  if !cleared.is_empty() {
    add_holders(id, cleared);
  }
}

async fn apply_until_settled(resource: ResourceKey, kind: InvalidateKind) {
  loop {
    match apply_invalidation(resource, kind) {
      ApplyOutcome::Applied | ApplyOutcome::Absent => break,
      ApplyOutcome::Busy => hio_exec::yield_now().await,
    }
  }
}

async fn flush_dirty_async(core_id: u64) {
  loop {
    let dirty = take_dirty(core_id);
    if dirty.is_empty() {
      return;
    }
    for (resource, kind) in dirty {
      apply_until_settled(resource, kind).await;
    }
  }
}

async fn settle_async(core_id: u64, notice: Notice) {
  match notice.payload {
    NoticeKind::Apply(resource, kind) => apply_until_settled(resource, kind).await,
    NoticeKind::FlushDirty => flush_dirty_async(core_id).await,
  }
  if let Some(ack) = notice.ack {
    flush_dirty_async(core_id).await;
    let _ = ack.try_send(());
  }
}

fn settle_now(
  resource: ResourceKey,
  kind: InvalidateKind,
  ack: Option<AckSender>,
  deferred: &mut Vec<Notice>,
  pending_acks: &mut Vec<AckSender>,
) {
  match apply_invalidation(resource, kind) {
    ApplyOutcome::Applied | ApplyOutcome::Absent => {
      if let Some(ack) = ack {
        pending_acks.push(ack);
      }
    }
    ApplyOutcome::Busy => deferred.push(Notice {
      payload: NoticeKind::Apply(resource, kind),
      ack,
    }),
  }
}

fn spawn_receiver(id: u64, receiver: Rc<RefCell<Option<NoticeReceiver>>>, alive: Rc<Cell<bool>>) {
  let guard = AliveGuard(Rc::clone(&alive));
  let active = hio_exec::try_spawn_local(async move {
    let _guard = guard;
    let taken = receiver.borrow_mut().take();
    if let Some(mut rx) = taken {
      while let Ok(notice) = rx.recv().await {
        settle_async(id, notice).await;
        while let Ok(extra) = rx.try_recv() {
          settle_async(id, extra).await;
        }
        flush_dirty_async(id).await;
      }
    }
  })
  .is_ok();
  // A spawned receiver keeps the core alive until its task drops; a missing
  // executor leaves the core registered for passive draining on access.
  alive.set(true);
  CORE.with(|cell| {
    if let Some(meta) = cell.borrow_mut().as_mut() {
      meta.active = active;
    }
  });
}

/// Ensures this thread has a live core receiver and returns its id.
pub(crate) fn ensure_core() -> Option<u64> {
  if let Some(id) = live_core_id() {
    return Some(id);
  }
  let stale = take_stale_meta();
  let rebuilt = stale.is_some();
  drop(stale);
  let (tx, rx) = mpsc::bounded_block_async::<Notice>(CORE_QUEUE_CAP);
  let id = allocate_core(tx);
  let receiver = Rc::new(RefCell::new(Some(rx)));
  let alive = Rc::new(Cell::new(true));
  let installed = CORE
    .try_with(|cell| {
      let Ok(mut slot) = cell.try_borrow_mut() else {
        return false;
      };
      *slot = Some(CoreMeta {
        id,
        active: false,
        alive: Rc::clone(&alive),
        receiver: Rc::clone(&receiver),
        _guard: CoreGuard(id),
      });
      true
    })
    .unwrap_or(false);
  if !installed {
    unregister_core(id);
    return None;
  }
  spawn_receiver(id, receiver, alive);
  if rebuilt {
    // The previous executor died with live entries still in its directory;
    // clear possibly missed invalidations and re-register those entries.
    let keys = reset_core_entries();
    add_holders(id, keys);
  }
  Some(id)
}

/// Registers the current core as a holder of one newly created resource entry.
pub(crate) fn register_holder(resource: ResourceKey) {
  let Some(id) = ensure_core() else {
    return;
  };
  add_holders(id, [resource]);
}

/// Removes the current core from the holder list of one resource.
pub(crate) fn unregister_holder(resource: ResourceKey) {
  let Some(id) = current_core_id() else {
    return;
  };
  with_registry(|registry| {
    let empty = if let Some(ids) = registry.holders.get_mut(&resource) {
      ids.retain(|core| *core != id);
      ids.is_empty()
    } else {
      false
    };
    if empty {
      registry.holders.remove(&resource);
    }
    if let Some(entry) = registry.cores.get_mut(&id) {
      entry.dirty.remove(&resource);
    }
  });
}

/// Drains invalidations queued for a core without a receiver task.
pub(crate) fn drain_pending() {
  if has_stale_meta() {
    let _ = ensure_core();
  }
  retry_pending_resets();
  let mut notices = DEFERRED.with(|slot| mem::take(&mut *slot.borrow_mut()));
  let mut received = Vec::new();
  let mut passive_core = None;
  let _ = CORE.try_with(|cell| {
    let Ok(slot) = cell.try_borrow() else {
      return;
    };
    let Some(meta) = slot.as_ref() else {
      return;
    };
    if meta.active && meta.alive.get() {
      return;
    }
    passive_core = Some(meta.id);
    let Ok(mut receiver) = meta.receiver.try_borrow_mut() else {
      return;
    };
    let Some(rx) = receiver.as_mut() else {
      return;
    };
    while let Ok(notice) = rx.try_recv() {
      received.push(notice);
    }
  });
  notices.extend(received);
  let mut deferred = Vec::new();
  let mut pending_acks = Vec::new();
  for notice in notices {
    match notice.payload {
      NoticeKind::Apply(resource, kind) => {
        settle_now(resource, kind, notice.ack, &mut deferred, &mut pending_acks);
      }
      NoticeKind::FlushDirty => {}
    }
  }
  if let Some(id) = passive_core {
    for (resource, kind) in take_dirty(id) {
      settle_now(resource, kind, None, &mut deferred, &mut pending_acks);
    }
  }
  for ack in pending_acks {
    let _ = ack.try_send(());
  }
  if !deferred.is_empty() {
    DEFERRED.with(|slot| slot.borrow_mut().extend(deferred));
  }
}

fn collect_targets(resource: ResourceKey, self_id: u64) -> Vec<(u64, NoticeSender)> {
  with_registry(|registry| {
    let Some(ids) = registry.holders.get(&resource) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for id in ids {
      if *id == self_id {
        continue;
      }
      if let Some(entry) = registry.cores.get(id)
        && !entry.tx.is_closed()
      {
        out.push((*id, entry.tx.clone()));
      }
    }
    out
  })
}

/// Publishes one invalidation without waiting for remote cores.
pub(crate) fn publish_now(resource: ResourceKey, kind: InvalidateKind) {
  let Some(self_id) = ensure_core() else {
    return;
  };
  for (core_id, tx) in collect_targets(resource, self_id) {
    let notice = Notice {
      payload: NoticeKind::Apply(resource, kind),
      ack: None,
    };
    match tx.try_send(notice) {
      Ok(()) => {}
      Err(TrySendErr::Full(_)) => mark_dirty_target(core_id, resource, kind),
      Err(TrySendErr::Closed(_)) => unregister_core(core_id),
    }
  }
}

/// Publishes one invalidation and waits until every owning core applied it.
pub(crate) async fn publish_confirmed(resource: ResourceKey, kind: InvalidateKind) {
  let Some(self_id) = ensure_core() else {
    return;
  };
  let targets = collect_targets(resource, self_id);
  if targets.is_empty() {
    return;
  }
  let (ack_tx, mut ack_rx) = mpsc::bounded_block_async::<()>(targets.len());
  let mut expected = 0usize;
  for (core_id, tx) in targets {
    let notice = Notice {
      payload: NoticeKind::Apply(resource, kind),
      ack: Some(ack_tx.clone()),
    };
    match tx.try_send(notice) {
      Ok(()) => expected += 1,
      Err(TrySendErr::Full(notice)) => {
        let async_tx = tx.into_async();
        if async_tx.send(notice).await.is_ok() {
          expected += 1;
        } else {
          unregister_core(core_id);
        }
      }
      Err(TrySendErr::Closed(_)) => unregister_core(core_id),
    }
  }
  drop(ack_tx);
  for _ in 0..expected {
    if ack_rx.recv().await.is_err() {
      break;
    }
  }
}
