//! Linearizable quorum replication, tombstones, version-bound payloads, and read-repair.

use std::{cell::RefCell, future::Future, ops::ControlFlow, rc::Rc, time::Duration};

use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
};
use anydb_spi_type::Epoch;
use ihash::{HashSet, HashSetExt};

use crate::{
  quorum::{KeyGate, RaceBudgetOutcome, pick_higher_stale, race_slice, race_slice_budget},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key, meta_key},
  slot::{SlotTarget, clear_prepared_on, commit_slot_on, read_slot_on, repair_slot_on},
};

const DEFAULT_RESOLVE_BUDGET: Duration = Duration::from_millis(100);

pub(crate) type OnlineList<B> = Vec<(usize, B)>;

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
  pub(crate) quorum: usize,
  pub(crate) writer_id: u64,
  pub(crate) attempt_seq: u64,
  pub(crate) checksum_alg: ChecksumAlg,
  pub(crate) resolve_budget: Duration,
  pub(crate) gate: KeyGate,
}

/// Quorum-replicated [`ObjStore`] with version-bound payloads, tombstones, and read-repair.
#[derive(Clone)]
pub struct WalRepStore<B> {
  pub(crate) state: Rc<RefCell<WalRepState<B>>>,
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
        quorum: cnt / 2 + 1,
        writer_id,
        attempt_seq: 0,
        checksum_alg: ChecksumAlg::default(),
        resolve_budget: DEFAULT_RESOLVE_BUDGET,
        gate: KeyGate::default(),
      })),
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
    for node in &mut state.replica_li {
      if node.id.as_ref() == id {
        node.online = online;
        return true;
      }
    }
    false
  }

  pub(crate) fn snapshot_online(&self) -> (usize, OnlineList<B>)
  where
    B: Clone,
  {
    let state = self.state.borrow();
    let active = state
      .replica_li
      .iter()
      .enumerate()
      .filter(|(_, n)| n.online)
      .map(|(i, n)| (i, n.store.clone()))
      .collect();
    (state.quorum, active)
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

pub(crate) fn next_write_ver(cond: &PutCond, disc: &DiscoverRes, writer: (u64, u64)) -> WriteVer {
  WriteVer {
    epoch: cond.fence.as_ref().map_or(disc.max_epoch, |f| f.epoch),
    seq: disc.max_seq.saturating_add(1),
    writer_id: writer.0,
    attempt_seq: writer.1,
  }
}

pub(crate) async fn race_preferred_batches<B, T, Fut>(
  online: OnlineList<B>,
  preferred: &[usize],
  mut make_fut: impl FnMut(B) -> Fut,
  mut on_err: impl FnMut(&ObjErr) -> ControlFlow<ObjErr>,
  fallback_err: &'static str,
) -> ObjResult<T>
where
  B: Clone,
  Fut: Future<Output = ObjResult<T>>,
{
  let pref_set: HashSet<usize> = preferred.iter().copied().collect();
  let mut first = Vec::with_capacity(preferred.len().min(online.len()));
  let mut fallback = Vec::with_capacity(online.len().saturating_sub(first.capacity()));
  for item in online {
    if pref_set.contains(&item.0) {
      first.push(item);
    } else {
      fallback.push(item);
    }
  }

  for batch in [first, fallback] {
    if batch.is_empty() {
      continue;
    }
    let mut abort_err: Option<ObjErr> = None;
    let res = race_slice(
      &batch,
      |_, (_, store)| make_fut(store.clone()),
      |_, r| match r {
        Ok(val) => ControlFlow::Break(val),
        Err(err) => {
          if let ControlFlow::Break(fatal) = on_err(&err) {
            abort_err = Some(fatal);
          }
          ControlFlow::Continue(())
        }
      },
    )
    .await;
    if let Some(val) = res {
      return Ok(val);
    }
    if let Some(err) = abort_err {
      return Err(err);
    }
  }
  Err(ObjErr::QuorumUnavailable(fallback_err))
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn discover_quorum(&self, key: &ObjKey) -> ObjResult<DiscoverRes> {
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let mkey = meta_key(key)?;
    let total = online.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut responses: Vec<(usize, Option<SlotState>)> = Vec::with_capacity(quorum);

    let outcome = race_slice(
      &online,
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        let mkey = &mkey;
        async move { (rep_idx, read_slot_on(store, mkey).await) }
      },
      |_, (rep_idx, res)| {
        done_cnt += 1;
        if let Ok(snap) = res {
          ok_cnt += 1;
          responses.push((rep_idx, snap.map(|s| s.state)));
          if ok_cnt >= quorum {
            return ControlFlow::Break(true);
          }
        }
        let remaining = total - done_cnt;
        if ok_cnt + remaining < quorum {
          return ControlFlow::Break(false);
        }
        ControlFlow::Continue(())
      },
    )
    .await;

    if outcome != Some(true) {
      return Err(ObjErr::QuorumUnavailable("wal quorum read failed"));
    }

    let initial_best = responses
      .iter()
      .filter_map(|(_, s)| s.as_ref().and_then(|st| st.committed))
      .max_by_key(|c| c.ver);
    let unresolved_li: Vec<StateEntry> = responses
      .iter()
      .filter_map(|(_, s)| {
        s.as_ref().and_then(|st| {
          st.prepared.filter(|p| {
            st.committed.is_none_or(|c| p.ver > c.ver)
              && initial_best.is_none_or(|bc| p.ver > bc.ver)
          })
        })
      })
      .collect();
    if let Some(target_prep) = unresolved_li.iter().max_by_key(|p| p.ver).copied()
      && responses.len() < online.len()
    {
      let total_replicas = self.replica_cnt();
      let mut without_prep = responses
        .iter()
        .filter(|(_, s)| match s {
          None => true,
          Some(st) => {
            st.committed.is_none_or(|c| c.ver < target_prep.ver)
              && st.prepared.is_none_or(|p| p.ver != target_prep.ver)
          }
        })
        .count();

      if total_replicas.saturating_sub(without_prep) >= quorum {
        let seen: HashSet<usize> = responses.iter().map(|(i, _)| *i).collect();
        let extra: OnlineList<B> = online
          .iter()
          .filter(|(i, _)| !seen.contains(i))
          .cloned()
          .collect();
        let min_unresolved_ver = unresolved_li
          .iter()
          .map(|p| p.ver)
          .min()
          .unwrap_or(target_prep.ver);
        let mut saw_commit = false;
        let mut err_cnt = 0_usize;
        let outcome = Box::pin(race_slice_budget(
          &extra,
          self.resolve_budget(),
          |_, (rep_idx, store)| {
            let rep_idx = *rep_idx;
            let mkey = &mkey;
            async move { (rep_idx, read_slot_on(store, mkey).await) }
          },
          |_, (rep_idx, res)| {
            match res {
              Ok(snap) => {
                let slot_opt = snap.map(|s| s.state);
                let committed_resolved = slot_opt
                  .as_ref()
                  .and_then(|st| st.committed)
                  .is_some_and(|c| c.ver >= min_unresolved_ver);
                let lacks_target = slot_opt.as_ref().is_none_or(|st| {
                  st.committed.is_none_or(|c| c.ver < target_prep.ver)
                    && st.prepared.is_none_or(|p| p.ver != target_prep.ver)
                });
                responses.push((rep_idx, slot_opt));
                if committed_resolved {
                  saw_commit = true;
                  return ControlFlow::Break(true);
                }
                if lacks_target {
                  without_prep += 1;
                  if total_replicas.saturating_sub(without_prep) < quorum {
                    return ControlFlow::Break(false);
                  }
                }
              }
              Err(_) => {
                err_cnt += 1;
              }
            }
            ControlFlow::Continue(())
          },
        ))
        .await;

        if !saw_commit && total_replicas.saturating_sub(without_prep) >= quorum {
          match outcome {
            RaceBudgetOutcome::TimedOut => {
              return Err(ObjErr::UnresolvedPrepare(
                "wal unresolved prepare pending timeout",
              ));
            }
            RaceBudgetOutcome::Exhausted if err_cnt > 0 => {
              return Err(ObjErr::UnresolvedPrepare(
                "wal unresolved prepare pending error",
              ));
            }
            _ => {}
          }
        }
      }
    }

    let mut max_seq = 0_u64;
    let mut max_epoch = Epoch(0);
    let mut best_committed: Option<StateEntry> = None;
    for (_, slot_opt) in &responses {
      if let Some(slot) = slot_opt {
        max_seq = max_seq.max(slot.max_seq());
        max_epoch = max_epoch.max(slot.max_epoch());
        if let Some(c) = slot.committed
          && best_committed.is_none_or(|cur| c.ver > cur.ver)
        {
          best_committed = Some(c);
        }
      }
    }

    let mut committed_holders = Vec::new();
    let mut lagging = Vec::new();
    if let Some(best) = best_committed {
      for (rep_idx, slot_opt) in &responses {
        let matches = slot_opt
          .as_ref()
          .and_then(|s| s.committed)
          .is_some_and(|c| c.ver == best.ver);
        if matches {
          committed_holders.push(*rep_idx);
        } else {
          lagging.push(*rep_idx);
        }
      }
    }

    Ok(DiscoverRes {
      max_seq,
      max_epoch,
      best_committed,
      committed_holders,
      lagging,
    })
  }

  pub(crate) async fn fetch_verified_blob(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    preferred: &[usize],
  ) -> ObjResult<Vec<u8>> {
    let (_, online) = self.snapshot_online();
    let bkey = blob_key(key, entry.ver)?;
    race_preferred_batches(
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
    if confirmed >= quorum {
      return Ok(());
    }
    let targets: Vec<(usize, B)> = online
      .into_iter()
      .filter(|(i, _)| !holder_set.contains(i))
      .collect();
    if confirmed + targets.len() < quorum {
      return Err(ObjErr::QuorumUnavailable(
        "wal quorum unreachable for repair",
      ));
    }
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
      |_, r| {
        done += 1;
        if matches!(r, Ok(true)) {
          confirmed += 1;
          if confirmed >= quorum {
            return ControlFlow::Break(true);
          }
        }
        if confirmed + (total - done) < quorum {
          return ControlFlow::Break(false);
        }
        ControlFlow::Continue(())
      },
    )
    .await;

    if res == Some(true) {
      Ok(())
    } else {
      Err(ObjErr::QuorumUnavailable("wal quorum repair failed"))
    }
  }

  pub(crate) async fn commit_prepared_quorum(
    &self,
    mkey: &ObjKey,
    cond: &PutCond,
    entry: StateEntry,
    prepared: &[(usize, B)],
    quorum: usize,
  ) -> ObjResult<()> {
    let total = prepared.len();
    if total < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum commit failed"));
    }
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut exists_cnt = 0_usize;
    let mut ver_conflict: Option<ObjErr> = None;
    let mut stale_err: Option<ObjErr> = None;
    let mut unresolved_err: Option<ObjErr> = None;
    let mut backend_err: Option<ObjErr> = None;
    let mut backend_err_cnt = 0_usize;

    let res = race_slice(
      prepared,
      |_, (_, store)| async move { commit_slot_on(store, mkey, cond, entry).await },
      |_, r| {
        done_cnt += 1;
        match r {
          Ok(_) => {
            ok_cnt += 1;
            if ok_cnt >= quorum {
              return ControlFlow::Break(true);
            }
          }
          Err(ObjErr::AlreadyExists) => exists_cnt += 1,
          Err(err @ ObjErr::VersionConflict { .. }) => {
            if ver_conflict.is_none() {
              ver_conflict = Some(err);
            }
          }
          Err(err @ ObjErr::StaleEpoch { .. }) => {
            stale_err = pick_higher_stale(stale_err.take(), err);
          }
          Err(err @ ObjErr::UnresolvedPrepare(_)) => {
            if unresolved_err.is_none() {
              unresolved_err = Some(err);
            }
          }
          Err(err @ ObjErr::Backend(_)) => {
            backend_err_cnt += 1;
            if backend_err.is_none() {
              backend_err = Some(err);
            }
          }
          Err(_) => {}
        }
        if ok_cnt + (total - done_cnt) < quorum {
          return ControlFlow::Break(false);
        }
        ControlFlow::Continue(())
      },
    )
    .await;

    if res == Some(true) {
      return Ok(());
    }
    if let Some(err) = stale_err {
      return Err(err);
    }
    if let Some(err) = ver_conflict {
      return Err(err);
    }
    if exists_cnt > 0 {
      return Err(ObjErr::AlreadyExists);
    }
    Err(ObjErr::QuorumUnavailable("wal quorum commit failed"))
  }

  pub(crate) async fn prepare_and_commit_meta(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    entry: StateEntry,
    data: Option<&[u8]>,
    targets: Option<Vec<(usize, B)>>,
  ) -> ObjResult<()> {
    let (quorum, online) = match targets {
      Some(t) => (self.quorum(), t),
      None => self.snapshot_online(),
    };
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let mkey = meta_key(key)?;
    let bkey = blob_key(key, entry.ver)?;
    let total = online.len();
    let mut done_cnt = 0_usize;
    let mut prepared: Vec<(usize, B)> = Vec::with_capacity(quorum);
    let mut exists_cnt = 0_usize;
    let mut ver_conflict: Option<ObjErr> = None;
    let mut stale_err: Option<ObjErr> = None;
    let mut unresolved_err: Option<ObjErr> = None;
    let mut backend_err: Option<ObjErr> = None;
    let mut backend_err_cnt = 0_usize;

    let prep_ok = race_slice(
      &online,
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        let mkey = &mkey;
        let bkey = &bkey;
        async move {
          if let Some(payload) = data {
            match store
              .put(
                bkey,
                payload,
                PutCond::if_absent().with_codec(CodecKind::Raw),
              )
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
          self
            .prepare_slot_on(
              SlotTarget {
                key,
                mkey,
                rep_idx,
                store,
              },
              cond,
              entry,
            )
            .await
        }
      },
      |idx, res| {
        done_cnt += 1;
        match res {
          Ok(_) => {
            prepared.push((online[idx].0, online[idx].1.clone()));
            if prepared.len() >= quorum {
              return ControlFlow::Break(true);
            }
          }
          Err(ObjErr::AlreadyExists) => exists_cnt += 1,
          Err(err @ ObjErr::VersionConflict { .. }) => {
            if ver_conflict.is_none() {
              ver_conflict = Some(err);
            }
          }
          Err(err @ ObjErr::StaleEpoch { .. }) => {
            stale_err = pick_higher_stale(stale_err.take(), err);
          }
          Err(err @ ObjErr::UnresolvedPrepare(_)) => {
            if unresolved_err.is_none() {
              unresolved_err = Some(err);
            }
          }
          Err(err @ ObjErr::Backend(_)) => {
            backend_err_cnt += 1;
            if backend_err.is_none() {
              backend_err = Some(err);
            }
          }
          Err(_) => {}
        }
        if prepared.len() + (total - done_cnt) < quorum {
          return ControlFlow::Break(false);
        }
        ControlFlow::Continue(())
      },
    )
    .await;

    if prep_ok != Some(true) {
      for (_, store) in &prepared {
        clear_prepared_on(store, &mkey, entry.ver).await;
      }
      if let Some(err) = stale_err {
        return Err(err);
      }
      if let Some(err) = ver_conflict {
        return Err(err);
      }
      if exists_cnt > 0 {
        return Err(ObjErr::AlreadyExists);
      }
      if let Some(err) = unresolved_err {
        return Err(err);
      }
      if backend_err_cnt >= quorum
        && let Some(err) = backend_err
      {
        return Err(err);
      }
      return Err(ObjErr::QuorumUnavailable("wal quorum prepare failed"));
    }

    self
      .commit_prepared_quorum(&mkey, cond, entry, &prepared, quorum)
      .await
  }

  pub(crate) async fn resolve_live_meta(&self, key: &ObjKey) -> ObjResult<Option<ObjMeta>> {
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Ok(None);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await?;
      }
      return Ok(None);
    }
    if disc.committed_holders.len() < self.quorum() {
      self
        .repair_committed(key, best, &disc.committed_holders, None)
        .await?;
    }
    Ok(Some(best.into_meta(key.clone())))
  }
}
