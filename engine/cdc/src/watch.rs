//! Key and prefix change hooks for metadata invalidation and blocked consumers.
//!
//! The watcher reuses `hio::mesh` primitives instead of a second channel layer:
//! [`MpscInbox`] carries submits from external producers, [`MeshSpscMatrix`]
//! routes one [`WatchEvent`] to each subscribed worker core, and
//! [`CoreWakeGate`] wakes exactly the cores that received an event.
//!
//! Two consumers drive this module today:
//! - `<prefix>_sys` metadata invalidation subscribes a broad prefix and refreshes
//!   its tenant cache when any control-plane key changes;
//! - Valkey blocking lists and streams subscribe one exact key, so `BLPOP` and
//!   `XREAD BLOCK` consumers park without polling and resume when a writer
//!   publishes the key.

use std::collections::VecDeque;

use anydb_base::Tso;
use hio::RemoteWake;
use hio_mesh::{MeshSpscMatrix, MpscInbox, MpscPush, WakeMatrix};
use ihash::{HashSet, HashSetExt};

use crate::Result;

/// Consumer class a watch was registered for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WatchKind {
  /// `<prefix>_sys` control-plane metadata invalidation.
  SysMeta,
  /// Valkey `BLPOP`/`BRPOP`/`BLMOVE` waiter.
  BlockingList,
  /// Valkey `XREAD BLOCK` consumer.
  StreamRead,
  /// Any other key or prefix observer.
  Generic,
}

/// Exact key or prefix watched by one subscriber.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WatchScope {
  /// One exact logical key.
  Key(Vec<u8>),
  /// Every logical key starting with the prefix.
  Prefix(Vec<u8>),
}

impl WatchScope {
  /// Watches one exact key.
  #[must_use]
  pub fn key(key: impl Into<Vec<u8>>) -> Self {
    Self::Key(key.into())
  }

  /// Watches every key under one prefix.
  #[must_use]
  pub fn prefix(prefix: impl Into<Vec<u8>>) -> Self {
    Self::Prefix(prefix.into())
  }

  /// Whether `key` falls inside this scope.
  #[must_use]
  pub fn matches(&self, key: &[u8]) -> bool {
    match self {
      Self::Key(exact) => exact.as_slice() == key,
      Self::Prefix(prefix) => key.starts_with(prefix),
    }
  }
}

/// One delivered change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchEvent {
  /// Logical key that changed.
  pub key: Vec<u8>,
  /// Safe watermark when the change was published.
  pub resolved_ts: Tso,
  /// Consumer class of the matched subscription.
  pub kind: WatchKind,
}

/// Change submitted by an external producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchSourceEvent {
  /// Logical key that changed.
  pub key: Vec<u8>,
  /// Safe watermark of the publishing batch.
  pub resolved_ts: Tso,
}

/// One registration handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WatchId(u64);

impl WatchId {
  /// Raw identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }
}

/// Outcome of publishing or pumping one change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WatchReport {
  /// Subscriptions whose scope matched the key.
  pub matched_sub_cnt: usize,
  /// Worker cores that received one event.
  pub queued_core_cnt: usize,
  /// Worker cores whose wake gate accepted the notification.
  pub woken_core_cnt: usize,
}

impl WatchReport {
  /// Folds another report into this one.
  fn merge(&mut self, other: Self) {
    self.matched_sub_cnt += other.matched_sub_cnt;
    self.queued_core_cnt += other.queued_core_cnt;
    self.woken_core_cnt += other.woken_core_cnt;
  }
}

/// One registered subscription.
#[derive(Debug)]
struct WatchSub {
  id: WatchId,
  core: usize,
  scope: WatchScope,
  kind: WatchKind,
}

/// Cross-core key and prefix change router.
pub struct ChangeWatcher<W: RemoteWake> {
  mesh: MeshSpscMatrix<WatchEvent>,
  wake: WakeMatrix<W>,
  intake: MpscInbox<WatchSourceEvent>,
  /// Events whose publication failed, retried before the intake queue.
  pending_li: VecDeque<WatchSourceEvent>,
  sub_li: Vec<WatchSub>,
  next_id: u64,
  origin_core: usize,
}

impl<W: RemoteWake> ChangeWatcher<W> {
  /// Builds a watcher with one wake handle per worker core.
  ///
  /// # Errors
  ///
  /// Rejects an empty core set, a zero ring capacity, an out-of-range
  /// `origin_core` or a wake matrix construction failure.
  pub fn new(origin_core: usize, wake_li: Vec<W>, ring_cap: usize) -> Result<Self> {
    let core_cnt = wake_li.len();
    let mesh = MeshSpscMatrix::new(core_cnt, ring_cap)?;
    let wake = WakeMatrix::new(wake_li)?;
    if origin_core >= core_cnt {
      return Err(
        hio_mesh::MeshError::InvalidCore {
          core: origin_core,
          core_cnt,
        }
        .into(),
      );
    }
    Ok(Self {
      mesh,
      wake,
      intake: MpscInbox::new(),
      pending_li: VecDeque::new(),
      sub_li: Vec::new(),
      next_id: 1,
      origin_core,
    })
  }

  /// Number of worker cores addressed by this watcher.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.mesh.core_cnt()
  }

  /// Registers one scope on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn subscribe(&mut self, core: usize, scope: WatchScope, kind: WatchKind) -> Result<WatchId> {
    self.wake.gate(core)?;
    let id = WatchId(self.next_id);
    self.next_id = self.next_id.saturating_add(1);
    self.sub_li.push(WatchSub {
      id,
      core,
      scope,
      kind,
    });
    Ok(id)
  }

  /// Registers `<prefix>_sys` metadata invalidation on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_sys_meta(
    &mut self,
    core: usize,
    meta_prefix: impl Into<Vec<u8>>,
  ) -> Result<WatchId> {
    self.subscribe(
      core,
      WatchScope::prefix(meta_prefix.into()),
      WatchKind::SysMeta,
    )
  }

  /// Registers a Valkey blocking-list wakeup on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_blocking_list(&mut self, core: usize, key: impl Into<Vec<u8>>) -> Result<WatchId> {
    self.subscribe(core, WatchScope::key(key.into()), WatchKind::BlockingList)
  }

  /// Registers a Valkey stream blocking read on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_stream(&mut self, core: usize, key: impl Into<Vec<u8>>) -> Result<WatchId> {
    self.subscribe(core, WatchScope::key(key.into()), WatchKind::StreamRead)
  }

  /// Removes one registration.
  pub fn unsubscribe(&mut self, id: WatchId) -> bool {
    let before = self.sub_li.len();
    self.sub_li.retain(|sub| sub.id != id);
    self.sub_li.len() != before
  }

  /// Pushes one change into the external-producer inbox.
  pub fn submit(&self, key: impl Into<Vec<u8>>, resolved_ts: Tso) {
    self.intake.push(WatchSourceEvent {
      key: key.into(),
      resolved_ts,
    });
  }

  /// Creates a producer handle for another core or thread.
  #[inline]
  pub fn producer(&self) -> MpscPush<'_, WatchSourceEvent> {
    self.intake.producer()
  }

  /// Publishes up to `max` submitted changes.
  ///
  /// An event whose publication fails is kept at the front of the pending queue
  /// and retried by the next call; a partially published event may duplicate one
  /// wake for an already queued core, which consumers treat as idempotent.
  ///
  /// # Errors
  ///
  /// Forwards a full mesh ring or a failed core wake.
  pub fn pump(&mut self, max: usize) -> Result<WatchReport> {
    let mut report = WatchReport::default();
    let mut published = 0;
    while published < max {
      let event = match self.pending_li.pop_front() {
        Some(event) => event,
        None => match self.intake.try_pop() {
          Some(event) => event,
          None => break,
        },
      };
      match self.publish(&event.key, event.resolved_ts) {
        Ok(one) => {
          report.merge(one);
          published += 1;
        }
        Err(error) => {
          self.pending_li.push_front(event);
          return Err(error);
        }
      }
    }
    Ok(report)
  }

  /// Publishes one key change to every matching subscription.
  ///
  /// A core with several matching subscriptions receives at most one event per
  /// [`WatchKind`], and is woken at most once.
  ///
  /// # Errors
  ///
  /// Returns the mesh failure when a destination ring is full or a wake cannot
  /// be delivered. Changes already queued stay queued.
  pub fn publish(&self, key: &[u8], resolved_ts: Tso) -> Result<WatchReport> {
    let mut queued: HashSet<(usize, WatchKind)> = HashSet::new();
    let mut matched = 0;
    for sub in &self.sub_li {
      if !sub.scope.matches(key) {
        continue;
      }
      matched += 1;
      if !queued.insert((sub.core, sub.kind)) {
        continue;
      }
      let event = WatchEvent {
        key: key.to_vec(),
        resolved_ts,
        kind: sub.kind,
      };
      if let Err((_, error)) = self.mesh.try_push(self.origin_core, sub.core, event) {
        return Err(error.into());
      }
    }
    let mut woken_core: HashSet<usize> = HashSet::new();
    let mut woken = 0;
    for (core, _) in &queued {
      if !woken_core.insert(*core) {
        continue;
      }
      self
        .wake
        .gate(*core)?
        .notify()
        .map_err(hio_mesh::MeshError::WakeFailed)?;
      woken += 1;
    }
    Ok(WatchReport {
      matched_sub_cnt: matched,
      queued_core_cnt: queued.len(),
      woken_core_cnt: woken,
    })
  }

  /// Drains up to `max` events delivered to `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn drain(&self, core: usize, out_li: &mut Vec<WatchEvent>, max: usize) -> Result<usize> {
    Ok(self.mesh.drain_to(core, out_li, max)?)
  }

  /// Whether `core` has a queued event.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn has_pending(&self, core: usize) -> Result<bool> {
    Ok(self.mesh.has_pending(core)?)
  }

  /// Raw wake state of `core`, used when deciding whether to park.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn wake_state(&self, core: usize) -> Result<u8> {
    Ok(self.wake.state(core)?)
  }

  /// Arms `core` for sleep and rechecks its queue under the wake barrier.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn prepare_sleep(&self, core: usize, has_pending: impl FnOnce() -> bool) -> Result<bool> {
    Ok(self.wake.prepare_sleep(core, has_pending)?)
  }

  /// Restores the running state after a parked core wakes.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn finish_sleep(&self, core: usize) -> Result<()> {
    Ok(self.wake.finish_sleep(core)?)
  }
}
