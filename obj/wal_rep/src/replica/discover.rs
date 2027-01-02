//! Quorum slot discovery, unresolved-prepare probing, and stale-prepare cleanup.

use std::ops::ControlFlow;

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, ObjStore};
use anydb_spi_type::Epoch;
use ihash::HashSet;

use super::{DiscoverRes, OnlineList, WalRepStore};
use crate::{
  quorum::{RaceBudgetOutcome, race_slice, race_slice_budget},
  record::{SlotState, StateEntry, WriteVer, merge_committed_vote, meta_key},
  slot::{clear_prepared_on, read_slot_on},
};

struct ProbeBatchRes {
  timed_out: bool,
  err_cnt: usize,
}

/// True when a committed version is at or beyond a prepared version.
/// Monotonic `seq` guarantees at most one committed version per sequence number.
fn committed_covers(committed: WriteVer, prepared: WriteVer) -> bool {
  committed >= prepared || committed.seq >= prepared.seq
}

/// True when a committed version strictly supersedes a prepared version.
/// `WriteVer` orders epoch first, and monotonic `seq` rules out a sibling commit at the same `seq`.
fn committed_supersedes(committed: WriteVer, prepared: WriteVer) -> bool {
  committed > prepared || (committed != prepared && committed.seq >= prepared.seq)
}

/// True when any unresolved prepared version can still reach quorum commit.
fn has_pending_unresolved(
  responses: &[(usize, Option<SlotState>)],
  unresolved_vers: &[WriteVer],
  total_replicas: usize,
  quorum: usize,
) -> bool {
  unresolved_vers.iter().any(|&ver| {
    let already_committed = responses.iter().any(|(_, s)| {
      s.as_ref()
        .and_then(|st| st.committed)
        .is_some_and(|c| committed_covers(c.ver, ver))
    });
    if already_committed {
      return false;
    }
    let without_ver = responses
      .iter()
      .filter(|(_, s)| match s {
        None => true,
        Some(st) => {
          st.committed.is_none_or(|c| !committed_covers(c.ver, ver))
            && st.prepared.is_none_or(|p| p.ver != ver)
        }
      })
      .count();
    total_replicas.saturating_sub(without_ver) >= quorum
  })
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
      let _ = clear_prepared_on(&store, mkey, ver).await;
    }
  }

  async fn probe_unresolved_batch(
    &self,
    extra: &OnlineList<B>,
    mkey: &ObjKey,
    responses: &mut Vec<(usize, Option<SlotState>)>,
    unresolved_vers: &[WriteVer],
  ) -> ProbeBatchRes {
    let total_replicas = self.replica_cnt();
    let quorum = self.quorum();
    let mut err_cnt = 0_usize;
    let mut completed = vec![false; extra.len()];
    let outcome = Box::pin(race_slice_budget(
      extra,
      self.resolve_budget(),
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        async move { (rep_idx, read_slot_on(store, mkey).await) }
      },
      |idx, (rep_idx, res)| {
        completed[idx] = true;
        self.record_replica_outcome(rep_idx, &res);
        match res {
          Ok(snap) => {
            responses.push((rep_idx, snap.map(|s| s.state)));
            if !has_pending_unresolved(responses, unresolved_vers, total_replicas, quorum) {
              return ControlFlow::Break(());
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

    let timed_out = matches!(outcome, RaceBudgetOutcome::TimedOut);
    if timed_out {
      for (i, &(rep_idx, _)) in extra.iter().enumerate() {
        if !completed[i] {
          self.record_replica_timeout(rep_idx);
        }
      }
    }
    ProbeBatchRes { timed_out, err_cnt }
  }

  async fn resolve_unresolved_prepares(
    &self,
    responses: &mut Vec<(usize, Option<SlotState>)>,
    mkey: &ObjKey,
    online: &OnlineList<B>,
    skipped_cooled: bool,
    unresolved_vers: &[WriteVer],
  ) -> ObjResult<()> {
    let total_replicas = self.replica_cnt();
    let quorum = self.quorum();
    if unresolved_vers.is_empty()
      || !has_pending_unresolved(responses, unresolved_vers, total_replicas, quorum)
    {
      return Ok(());
    }

    let mut timed_out = false;
    let mut err_cnt = 0_usize;

    // Batch 1: probe remaining active online replicas not yet in `responses`.
    let seen: HashSet<usize> = responses.iter().map(|(i, _)| *i).collect();
    let online_extra: OnlineList<B> = online
      .iter()
      .filter(|(i, _)| !seen.contains(i))
      .cloned()
      .collect();
    if !online_extra.is_empty() {
      let batch = self
        .probe_unresolved_batch(&online_extra, mkey, responses, unresolved_vers)
        .await;
      timed_out |= batch.timed_out;
      err_cnt += batch.err_cnt;
    }

    // Batch 2: probe cooled online replicas if any unresolved version remains possible.
    if skipped_cooled && has_pending_unresolved(responses, unresolved_vers, total_replicas, quorum)
    {
      let seen: HashSet<usize> = responses.iter().map(|(i, _)| *i).collect();
      let cooled_extra: OnlineList<B> = self
        .cooled_online_fallback(online)
        .into_iter()
        .filter(|(i, _)| !seen.contains(i))
        .collect();
      if !cooled_extra.is_empty() {
        let batch = self
          .probe_unresolved_batch(&cooled_extra, mkey, responses, unresolved_vers)
          .await;
        timed_out |= batch.timed_out;
        err_cnt += batch.err_cnt;
      }
    }

    if has_pending_unresolved(responses, unresolved_vers, total_replicas, quorum) {
      if timed_out {
        return Err(ObjErr::UnresolvedPrepare(
          "wal unresolved prepare pending timeout",
        ));
      }
      if err_cnt > 0 {
        return Err(ObjErr::UnresolvedPrepare(
          "wal unresolved prepare pending error",
        ));
      }
      if skipped_cooled {
        return Err(ObjErr::UnresolvedPrepare(
          "wal unresolved prepare pending replica cooldown",
        ));
      }
      if responses.len() < total_replicas {
        return Err(ObjErr::UnresolvedPrepare(
          "wal unresolved prepare pending offline replica",
        ));
      }
    }
    Ok(())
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
    let mut committed_digests: Vec<(usize, WriteVer, [u8; 16])> = Vec::new();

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
          let state = snap.map(|s| {
            if let (Some(c), Some(d)) = (s.state.committed, s.committed_digest) {
              committed_digests.push((rep_idx, c.ver, d));
            }
            s.state
          });
          responses.push((rep_idx, state));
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
              let state = snap.map(|s| {
                if let (Some(c), Some(d)) = (s.state.committed, s.committed_digest) {
                  committed_digests.push((rep_idx, c.ver, d));
                }
                s.state
              });
              responses.push((rep_idx, state));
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
    let mut unresolved_vers: Vec<WriteVer> = responses
      .iter()
      .filter_map(|(_, s)| {
        s.as_ref().and_then(|st| {
          st.prepared
            .filter(|p| {
              st.committed.is_none_or(|c| !committed_covers(c.ver, p.ver))
                && initial_best.is_none_or(|bc| !committed_covers(bc.ver, p.ver))
            })
            .map(|p| p.ver)
        })
      })
      .collect();
    unresolved_vers.sort_unstable();
    unresolved_vers.dedup();

    self
      .resolve_unresolved_prepares(
        &mut responses,
        &mkey,
        &online,
        skipped_cooled,
        &unresolved_vers,
      )
      .await?;

    self.clear_stale_prepared(&mut responses, &mkey).await;

    let mut max_seq = 0_u64;
    let mut max_epoch = Epoch(0);
    let mut best_committed: Option<StateEntry> = None;
    let mut best_committed_data: Option<Vec<u8>> = None;
    let mut committed_holders = Vec::new();
    for (rep_idx, slot_opt) in &mut responses {
      if let Some(slot) = slot_opt {
        max_seq = max_seq.max(slot.max_seq());
        max_epoch = max_epoch.max(slot.max_epoch());
        if let Some(c) = slot.committed {
          merge_committed_vote(
            &mut best_committed,
            &mut best_committed_data,
            &mut committed_holders,
            *rep_idx,
            c,
            slot.committed_data.take(),
          )?;
        }
      }
    }

    let mut lagging = Vec::new();
    if let Some(best) = best_committed {
      for (rep_idx, slot_opt) in &responses {
        let matches = slot_opt
          .as_ref()
          .and_then(|s| s.committed)
          .is_some_and(|c| c.ver == best.ver);
        if !matches {
          lagging.push(*rep_idx);
        }
      }
    } else {
      committed_holders.clear();
    }

    let best_committed_digest = best_committed.and_then(|best| {
      committed_digests
        .iter()
        .find(|(_, ver, _)| *ver == best.ver)
        .map(|(_, _, d)| *d)
    });

    Ok(DiscoverRes {
      max_seq,
      max_epoch,
      best_committed,
      best_committed_digest,
      best_committed_data,
      committed_holders,
      lagging,
    })
  }
}
