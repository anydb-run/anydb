//! Linearizable quorum replication, tombstones, version-bound payloads, and read-repair.

mod discover;
mod extra;

use std::{cell::RefCell, ops::ControlFlow, rc::Rc, time::Duration};

use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio_ctrl::KeyedCooldown;
use hio_exec::{timeout, try_now_ns};
use ihash::{HashSet, HashSetExt};

use crate::{
  gc::WalGcState,
  quorum::{KeyGate, race_slice},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key, meta_key},
  slot::repair_slot_on,
};

const DEFAULT_RESOLVE_BUDGET: Duration = Duration::from_millis(100);
const DEFAULT_REPLICA_COOLDOWN: Duration = Duration::from_millis(2_500);
const COOLDOWN_FAILURE_THRESHOLD: u32 = 2;

pub(crate) type OnlineList<B> = Vec<(usize, B)>;

pub(crate) struct OnlineSnapshot<B> {
  pub(crate) quorum: usize,
  pub(crate) online: OnlineList<B>,
  pub(crate) skipped_cooled: bool,
}

/// Single storage replica participating in a WAL/Manifest quorum group.
#[derive(Debug, Clone)]
pub struct ReplicaNode<B> {
  /// Stable identifier unique within this quorum group.
  pub id: Box<str>,
  /// Whether this replica is currently reachable.
  pub online: bool,
  /// Backing per-core object store handle.
  pub store: B,
}

impl<B> ReplicaNode<B> {
  /// Creates an online replica node.
  pub fn new(id: impl Into<Box<str>>, store: B) -> Self {
    Self {
      id: id.into(),
      online: true,
      store,
    }
  }
}

pub(crate) struct WalRepState<B> {
  pub(crate) replica_li: Vec<ReplicaNode<B>>,
  pub(crate) cooldowns: KeyedCooldown<usize, ()>,
  pub(crate) quorum: usize,
  pub(crate) writer_id: u64,
  pub(crate) attempt_seq: u64,
  pub(crate) checksum_alg: ChecksumAlg,
  pub(crate) resolve_budget: Duration,
  pub(crate) cooldown_dur: Duration,
  pub(crate) gate: KeyGate,
}

/// Quorum-replicated [`ObjStore`] with version-bound payloads, tombstones, and read-repair.
#[derive(Clone)]
pub struct WalRepStore<B> {
  pub(crate) state: Rc<RefCell<WalRepState<B>>>,
  pub(crate) gc_state: Rc<RefCell<WalGcState>>,
}

pub(crate) struct DiscoverRes {
  pub(crate) max_seq: u64,
  pub(crate) max_epoch: Epoch,
  pub(crate) best_committed: Option<StateEntry>,
  pub(crate) committed_holders: Vec<usize>,
  pub(crate) lagging: Vec<usize>,
}

pub(crate) struct SlotSnapshot {
  pub(crate) state: SlotState,
  pub(crate) slot_ver: u64,
}

impl<B> WalRepStore<B> {
  /// Validates an odd replica group of size `>= 3` with unique node IDs and non-zero `writer_id`.
  pub fn with_writer_id(replica_li: Vec<ReplicaNode<B>>, writer_id: u64) -> ObjResult<Self> {
    if writer_id == 0 {
      return Err(ObjErr::InvalidArg(
        "wal replica writer_id must be non-zero".into(),
      ));
    }
    let cnt = replica_li.len();
    if cnt < 3 || cnt % 2 == 0 {
      return Err(ObjErr::Backend(
        "wal replica count must be odd and >= 3".into(),
      ));
    }
    let mut seen = HashSet::with_capacity(cnt);
    for node in &replica_li {
      if node.id.is_empty() || !seen.insert(node.id.clone()) {
        return Err(ObjErr::Backend("duplicate or empty replica id".into()));
      }
    }
    Ok(Self {
      state: Rc::new(RefCell::new(WalRepState {
        replica_li,
        cooldowns: KeyedCooldown::with_max_keys(cnt),
        quorum: cnt / 2 + 1,
        writer_id,
        attempt_seq: 0,
        checksum_alg: ChecksumAlg::default(),
        resolve_budget: DEFAULT_RESOLVE_BUDGET,
        cooldown_dur: DEFAULT_REPLICA_COOLDOWN,
        gate: KeyGate::default(),
      })),
      gc_state: Rc::new(RefCell::new(WalGcState::new(cnt))),
    })
  }

  /// Overrides the checksum algorithm used for newly written payloads.
  pub fn with_checksum_alg(self, alg: ChecksumAlg) -> Self {
    self.state.borrow_mut().checksum_alg = alg;
    self
  }

  /// Overrides the bounded time budget for probing unresolved prepared entries on slow peers.
  pub fn with_resolve_budget(self, budget: Duration) -> Self {
    self.state.borrow_mut().resolve_budget = budget;
    self
  }

  /// Overrides the temporary cooldown duration applied after consecutive replica failures.
  pub fn with_cooldown(self, cooldown: Duration) -> Self {
    self.state.borrow_mut().cooldown_dur = cooldown;
    self
  }

  /// Quorum size required to acknowledge writes, reads, deletes, and fencing transitions.
  pub fn quorum(&self) -> usize {
    self.state.borrow().quorum
  }

  pub(crate) fn replica_cnt(&self) -> usize {
    self.state.borrow().replica_li.len()
  }

  pub(crate) fn resolve_budget(&self) -> Duration {
    self.state.borrow().resolve_budget
  }

  /// Marks a replica node online or offline by ID.
  pub fn set_online(&self, id: &str, online: bool) -> bool {
    let mut state = self.state.borrow_mut();
    for idx in 0..state.replica_li.len() {
      if state.replica_li[idx].id.as_ref() == id {
        state.replica_li[idx].online = online;
        state.cooldowns.remove(&idx);
        return true;
      }
    }
    false
  }

  pub(crate) fn record_replica_success(&self, rep_idx: usize) {
    self.state.borrow_mut().cooldowns.remove(&rep_idx);
  }

  pub(crate) fn record_replica_timeout(&self, rep_idx: usize) {
    let mut state = self.state.borrow_mut();
    let cooldown = state.cooldown_dur;
    if rep_idx < state.replica_li.len()
      && let Ok(now_ns) = try_now_ns()
    {
      state
        .cooldowns
        .record_failure(rep_idx, COOLDOWN_FAILURE_THRESHOLD, cooldown, (), now_ns);
    }
  }

  pub(crate) fn record_replica_outcome<T>(&self, rep_idx: usize, res: &ObjResult<T>) {
    match res {
      Ok(_) => self.record_replica_success(rep_idx),
      Err(err) if is_unhealthy_replica_err(err) => self.record_replica_timeout(rep_idx),
      Err(_) => self.record_replica_success(rep_idx),
    }
  }

  pub(crate) fn snapshot_online_meta(&self) -> OnlineSnapshot<B>
  where
    B: Clone,
  {
    let state = self.state.borrow();
    let now_ns = try_now_ns().ok();
    let quorum = state.quorum;
    let mut active = Vec::with_capacity(state.replica_li.len());
    let mut cooled: Vec<(usize, B, u64)> = Vec::new();
    for (idx, node) in state.replica_li.iter().enumerate() {
      if !node.online {
        continue;
      }
      if let Some(now) = now_ns
        && let Some(until) = state.cooldowns.active(&idx, now).and_then(|e| e.until_ns())
      {
        cooled.push((idx, node.store.clone(), until));
        continue;
      }
      active.push((idx, node.store.clone()));
    }
    if active.len() >= quorum {
      return OnlineSnapshot {
        quorum,
        online: active,
        skipped_cooled: !cooled.is_empty(),
      };
    }
    cooled.sort_unstable_by_key(|(_, _, until)| *until);
    for (idx, store, _) in cooled {
      active.push((idx, store));
    }
    OnlineSnapshot {
      quorum,
      online: active,
      skipped_cooled: false,
    }
  }

  pub(crate) fn snapshot_online(&self) -> (usize, OnlineList<B>)
  where
    B: Clone,
  {
    let snap = self.snapshot_online_meta();
    (snap.quorum, snap.online)
  }

  pub(crate) fn cooled_online_fallback(&self, queried: &OnlineList<B>) -> OnlineList<B>
  where
    B: Clone,
  {
    let state = self.state.borrow();
    state
      .replica_li
      .iter()
      .enumerate()
      .filter(|(idx, node)| node.online && !queried.iter().any(|(q, _)| q == idx))
      .map(|(idx, node)| (idx, node.store.clone()))
      .collect()
  }

  pub(crate) fn snapshot_cfg(&self) -> ((u64, u64), ChecksumAlg, KeyGate) {
    let mut state = self.state.borrow_mut();
    let attempt = state.attempt_seq;
    state.attempt_seq = attempt.saturating_add(1);
    (
      (state.writer_id, attempt),
      state.checksum_alg,
      state.gate.clone(),
    )
  }

  /// Returns `(tracked_key_cnt, queued_waiter_cnt)` for the per-key write gate.
  pub fn key_gate_stats(&self) -> (usize, usize) {
    self.state.borrow().gate.stats()
  }
}

pub(crate) const fn is_unhealthy_replica_err(err: &ObjErr) -> bool {
  matches!(
    err,
    ObjErr::RpcTransient(_)
      | ObjErr::RpcTransport(_)
      | ObjErr::PeerDraining
      | ObjErr::Backend(_)
      | ObjErr::Io(_)
  )
}

pub(crate) fn next_write_ver(cond: &PutCond, disc: &DiscoverRes, writer: (u64, u64)) -> WriteVer {
  WriteVer {
    epoch: cond.fence.as_ref().map_or(disc.max_epoch, |f| f.epoch),
    seq: disc.max_seq.saturating_add(1),
    writer_id: writer.0,
    attempt_seq: writer.1,
  }
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn fetch_verified_blob(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    preferred: &[usize],
  ) -> ObjResult<Vec<u8>> {
    let (_, online) = self.snapshot_online();
    let bkey = blob_key(key, entry.ver)?;
    self
      .race_preferred_batches(
        online,
        preferred,
        |store| {
          let bkey = bkey.clone();
          async move {
            let obj = store.get(&bkey).await?;
            entry.checksum.verify(&obj.data)?;
            Ok(obj.data)
          }
        },
        |_| ControlFlow::Continue(()),
        "wal committed blob unavailable",
      )
      .await
  }

  /// Best-effort bounded fan-out of the latest committed state for `key` to all
  /// online replicas that do not yet hold it.
  pub async fn sync_committed_all(&self, key: &ObjKey) -> ObjResult<()> {
    let disc = self.discover_quorum(key).await?;
    if let Some(entry) = disc.best_committed {
      let budget = self.resolve_budget().max(Duration::from_millis(250));
      let _ = timeout(
        budget,
        self.repair_committed(key, entry, &disc.committed_holders, None),
      )
      .await;
    }
    Ok(())
  }

  pub(crate) async fn repair_committed(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    holders: &[usize],
    payload: Option<&[u8]>,
  ) -> ObjResult<()> {
    let (quorum, online) = self.snapshot_online();
    let holder_set: HashSet<usize> = holders.iter().copied().collect();
    let mut confirmed = holders
      .iter()
      .filter(|i| online.iter().any(|(idx, _)| idx == *i))
      .count();
    let targets: Vec<(usize, B)> = online
      .into_iter()
      .filter(|(i, _)| !holder_set.contains(i))
      .collect();
    if targets.is_empty() {
      return if confirmed >= quorum {
        Ok(())
      } else {
        Err(ObjErr::QuorumUnavailable(
          "wal quorum unreachable for repair",
        ))
      };
    }
    if confirmed + targets.len() < quorum {
      return Err(ObjErr::QuorumUnavailable(
        "wal quorum unreachable for repair",
      ));
    }
    let need_quorum = confirmed < quorum;
    let owned_payload = if entry.kind == RecordKind::Live {
      match payload {
        Some(bytes) => Some(bytes.to_vec()),
        None => Some(self.fetch_verified_blob(key, entry, holders).await?),
      }
    } else {
      None
    };

    let mkey = meta_key(key)?;
    let bkey = blob_key(key, entry.ver)?;
    let total = targets.len();
    let mut done = 0_usize;

    let res = race_slice(
      &targets,
      |_, (_, store)| {
        let mkey = &mkey;
        let bkey = &bkey;
        let data = owned_payload.as_deref();
        async move {
          if let Some(bytes) = data {
            match store
              .put(bkey, bytes, PutCond::if_absent().with_codec(CodecKind::Raw))
              .await
            {
              Ok(_) => {}
              Err(ObjErr::AlreadyExists) => {
                let existing = store.get(bkey).await?;
                entry.checksum.verify(&existing.data)?;
              }
              Err(err) => return Err(err),
            }
          }
          repair_slot_on(store, mkey, entry).await
        }
      },
      |idx, r| {
        done += 1;
        self.record_replica_outcome(targets[idx].0, &r);
        if matches!(r, Ok(true)) {
          confirmed += 1;
          if need_quorum && confirmed >= quorum {
            return ControlFlow::Break(true);
          }
        }
        if need_quorum && confirmed + (total - done) < quorum {
          return ControlFlow::Break(false);
        }
        ControlFlow::Continue(())
      },
    )
    .await;

    if !need_quorum || res == Some(true) {
      Ok(())
    } else {
      Err(ObjErr::QuorumUnavailable("wal quorum repair failed"))
    }
  }
}
