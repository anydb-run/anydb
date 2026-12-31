//! Linearizable quorum replication, tombstones, version-bound payloads, and read-repair.

mod extra;

use std::{cell::RefCell, ops::ControlFlow, rc::Rc, time::Duration};

use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio_ctrl::KeyedCooldown;
use hio_exec::try_now_ns;
use ihash::{HashSet, HashSetExt};

use crate::{
  quorum::{KeyGate, RaceBudgetOutcome, race_slice, race_slice_budget},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key, meta_key},
  slot::{clear_prepared_on, read_slot_on, repair_slot_on},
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

/// True when a committed version is at or beyond a prepared version.
fn committed_covers(committed: WriteVer, prepared: WriteVer) -> bool {
  committed >= prepared
}

/// True when a committed version strictly supersedes a prepared version.
/// `WriteVer` orders epoch first, so an older prepared epoch is always superseded.
fn committed_supersedes(committed: WriteVer, prepared: WriteVer) -> bool {
  committed > prepared
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  async fn clear_stale_prepared(
    &self,
    responses: &mut Vec<(usize, Option<SlotState>)>,
    mkey: &ObjKey,
  ) {
    let quorum = self.quorum();
    let has_candidate = responses.iter().any(|(_, slot_opt)| {
      slot_opt.as_ref().is_some_and(|slot| {
        slot.prepared.is_some_and(|prepared| {
          slot
            .committed
            .is_some_and(|c| committed_covers(c.ver, prepared.ver))
            || responses.iter().any(|(_, other)| {
              other
                .as_ref()
                .and_then(|st| st.committed)
                .is_some_and(|c| committed_covers(c.ver, prepared.ver))
            })
        })
      })
    });
    if !has_candidate {
      return;
    }
    let seen: HashSet<usize> = responses.iter().map(|(idx, _)| *idx).collect();
    let (_, online) = self.snapshot_online();
    let extra: OnlineList<B> = online
      .into_iter()
      .filter(|(idx, _)| !seen.contains(idx))
      .collect();
    if !extra.is_empty() {
      let mut completed = vec![false; extra.len()];
      let outcome: RaceBudgetOutcome<()> = race_slice_budget(
        &extra,
        self.resolve_budget(),
        |_, (rep_idx, store)| {
          let rep_idx = *rep_idx;
          async move { (rep_idx, read_slot_on(store, mkey).await) }
        },
        |idx, (rep_idx, res)| {
          completed[idx] = true;
          self.record_replica_outcome(rep_idx, &res);
          if let Ok(snap) = res {
            responses.push((rep_idx, snap.map(|s| s.state)));
          }
          ControlFlow::Continue(())
        },
      )
      .await;
      if matches!(outcome, RaceBudgetOutcome::TimedOut) {
        for (i, &(rep_idx, _)) in extra.iter().enumerate() {
          if !completed[i] {
            self.record_replica_timeout(rep_idx);
          }
        }
      }
    }
    let mut stale_li: Vec<(usize, WriteVer)> = Vec::new();
    for (rep_idx, slot_opt) in responses.iter() {
      let Some(slot) = slot_opt else { continue };
      let Some(prepared) = slot.prepared else {
        continue;
      };
      // A local committed version at or beyond the prepared one is safe to drop.
      let local_stale = slot
        .committed
        .is_some_and(|c| committed_covers(c.ver, prepared.ver));
      // A remote equal committed version must be repaired atomically instead:
      // clearing the prepared slot would regress a lagging replica and break an
      // in-flight writer's commit_slot_on with a false VersionConflict.
      let global_stale = !local_stale
        && responses
          .iter()
          .filter(|(_, s)| {
            s.as_ref()
              .and_then(|st| st.committed)
              .is_some_and(|c| committed_supersedes(c.ver, prepared.ver))
          })
          .count()
          >= quorum;
      if local_stale || global_stale {
        stale_li.push((*rep_idx, prepared.ver));
      }
    }
    if stale_li.is_empty() {
      return;
    }
    let target_li: Vec<(B, WriteVer)> = {
      let state = self.state.borrow();
      stale_li
        .iter()
        .filter_map(|(idx, ver)| {
          state
            .replica_li
            .get(*idx)
            .map(|node| (node.store.clone(), *ver))
        })
        .collect()
    };
    for (store, ver) in target_li {
      clear_prepared_on(&store, mkey, ver).await;
    }
  }

  pub(crate) async fn discover_quorum(&self, key: &ObjKey) -> ObjResult<DiscoverRes> {
    let snap = self.snapshot_online_meta();
    let (quorum, online, mut skipped_cooled) = (snap.quorum, snap.online, snap.skipped_cooled);
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let mkey = meta_key(key)?;
    let total = online.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut responses: Vec<(usize, Option<SlotState>)> = Vec::with_capacity(quorum);

    let mut outcome = race_slice(
      &online,
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        let mkey = &mkey;
        async move { (rep_idx, read_slot_on(store, mkey).await) }
      },
      |_, (rep_idx, res)| {
        done_cnt += 1;
        self.record_replica_outcome(rep_idx, &res);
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

    if outcome != Some(true) && skipped_cooled {
      let cooled_extra = self.cooled_online_fallback(&online);
      if ok_cnt + cooled_extra.len() >= quorum {
        let mut completed = vec![false; cooled_extra.len()];
        let mut extra_done = 0_usize;
        let extra_total = cooled_extra.len();
        let fb = Box::pin(race_slice_budget(
          &cooled_extra,
          self.resolve_budget(),
          |_, (rep_idx, store)| {
            let rep_idx = *rep_idx;
            let mkey = &mkey;
            async move { (rep_idx, read_slot_on(store, mkey).await) }
          },
          |idx, (rep_idx, res)| {
            completed[idx] = true;
            extra_done += 1;
            self.record_replica_outcome(rep_idx, &res);
            if let Ok(snap) = res {
              ok_cnt += 1;
              responses.push((rep_idx, snap.map(|s| s.state)));
              if ok_cnt >= quorum {
                return ControlFlow::Break(true);
              }
            }
            if ok_cnt + (extra_total - extra_done) < quorum {
              return ControlFlow::Break(false);
            }
            ControlFlow::Continue(())
          },
        ))
        .await;
        if matches!(fb, RaceBudgetOutcome::TimedOut) {
          for (i, &(rep_idx, _)) in cooled_extra.iter().enumerate() {
            if !completed[i] {
              self.record_replica_timeout(rep_idx);
            }
          }
        }
        if ok_cnt >= quorum {
          outcome = Some(true);
          skipped_cooled = cooled_extra
            .iter()
            .any(|(idx, _)| !responses.iter().any(|(r, _)| r == idx));
        }
      }
    }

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
    // Check membership rather than length: cooled fallback can fill `responses` to `online.len()`
    // even when an active `online` replica failed and is absent from `responses`.
    if let Some(target_prep) = unresolved_li.iter().max_by_key(|p| p.ver).copied()
      && (online
        .iter()
        .any(|(idx, _)| !responses.iter().any(|(resp_idx, _)| resp_idx == idx))
        || skipped_cooled)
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
        let mut extra: OnlineList<B> = online
          .iter()
          .filter(|(i, _)| !seen.contains(i))
          .cloned()
          .collect();
        if extra.is_empty() && skipped_cooled {
          // Probe cooled replicas within the same resolve budget instead of
          // giving up while a skipped replica may still resolve the prepare.
          extra = self
            .cooled_online_fallback(&online)
            .into_iter()
            .filter(|(i, _)| !seen.contains(i))
            .collect();
        }
        let min_unresolved_ver = unresolved_li
          .iter()
          .map(|p| p.ver)
          .min()
          .unwrap_or(target_prep.ver);
        let mut saw_commit = false;
        let mut err_cnt = 0_usize;
        let mut completed = vec![false; extra.len()];
        let outcome = Box::pin(race_slice_budget(
          &extra,
          self.resolve_budget(),
          |_, (rep_idx, store)| {
            let rep_idx = *rep_idx;
            let mkey = &mkey;
            async move { (rep_idx, read_slot_on(store, mkey).await) }
          },
          |idx, (rep_idx, res)| {
            completed[idx] = true;
            self.record_replica_outcome(rep_idx, &res);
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

        if matches!(outcome, RaceBudgetOutcome::TimedOut) {
          for (i, &(rep_idx, _)) in extra.iter().enumerate() {
            if !completed[i] {
              self.record_replica_timeout(rep_idx);
            }
          }
        }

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
            RaceBudgetOutcome::Exhausted if skipped_cooled => {
              return Err(ObjErr::UnresolvedPrepare(
                "wal unresolved prepare pending replica cooldown",
              ));
            }
            _ => {}
          }
        }
      }
    }

    self.clear_stale_prepared(&mut responses, &mkey).await;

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
