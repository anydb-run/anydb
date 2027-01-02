//! Per-replica slot CAS primitives and unresolved-prepare recovery probing.

use std::ops::ControlFlow;

use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjResult, ObjStore, PutCond, PutMatch};
use hio_ctrl::cas_backoff_wait;

use crate::{
  quorum::{RaceBudgetOutcome, race_slice_budget},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key},
  replica::{CommittedRepair, RepairOutcome, SlotSnapshot, WalRepStore},
};

pub(crate) const MAX_SLOT_CAS_RETRY: u32 = 8;

/// Outcome of attempting to repair one replica's metadata slot to a committed entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotRepair {
  Confirmed,
  Superseded(StateEntry),
  Unconfirmed,
}

async fn cas_retry_pause(attempt: u32) -> ObjResult<()> {
  cas_backoff_wait(attempt, None)
    .await
    .map_err(|_| ObjErr::Backend("cas backoff interrupted".into()))
}

pub(crate) struct SlotTarget<'a, B> {
  pub(crate) key: &'a ObjKey,
  pub(crate) mkey: &'a ObjKey,
  pub(crate) rep_idx: usize,
  pub(crate) store: &'a B,
}

struct ProbeSnap<B> {
  rep_idx: usize,
  store: B,
  snap: Option<SlotSnapshot>,
}

pub(crate) enum ProbeOutcome {
  Committed,
  Cleared,
}

pub(crate) async fn read_slot_on<B: ObjStore>(
  store: &B,
  mkey: &ObjKey,
) -> ObjResult<Option<SlotSnapshot>> {
  match store.get(mkey).await {
    Ok(obj) => {
      let decoded = SlotState::decode_with_digests(&obj.data)?;
      Ok(Some(SlotSnapshot {
        state: decoded.state,
        committed_digest: decoded.committed_digest,
        prepared_digest: decoded.prepared_digest,
        slot_ver: obj.meta.version,
      }))
    }
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(err),
  }
}

pub(crate) fn slot_put_cond(cond: &PutCond, expected_slot_ver: Option<u64>) -> PutCond {
  PutCond {
    fence: cond.fence.clone(),
    match_cond: match expected_slot_ver {
      Some(ver) => PutMatch::IfVersion(ver),
      None => PutMatch::IfAbsent,
    },
    codec: CodecKind::Raw,
    high_entropy_hint: cond.high_entropy_hint,
    stream_class: cond.stream_class,
  }
}

fn live_committed_seq(cur: &SlotState) -> u64 {
  cur
    .committed
    .filter(|c| c.kind == RecordKind::Live)
    .map_or(0, |c| c.ver.seq)
}

fn check_prepare_precond(cur: &SlotState, cond: &PutCond) -> ObjResult<()> {
  match cond.match_cond {
    PutMatch::Overwrite => Ok(()),
    PutMatch::IfAbsent => {
      if cur.committed.is_some_and(|c| c.kind == RecordKind::Live) {
        Err(ObjErr::AlreadyExists)
      } else {
        Ok(())
      }
    }
    PutMatch::IfVersion(want) => {
      let actual = live_committed_seq(cur);
      if actual != want {
        Err(ObjErr::VersionConflict {
          expected: want,
          actual,
        })
      } else {
        Ok(())
      }
    }
  }
}

fn prepare_conflict_err(cond: &PutCond, cur: &SlotState, blocking: StateEntry) -> ObjErr {
  match cond.match_cond {
    PutMatch::IfAbsent => {
      if blocking.kind == RecordKind::Live {
        ObjErr::AlreadyExists
      } else {
        ObjErr::VersionConflict {
          expected: 0,
          actual: blocking.ver.seq,
        }
      }
    }
    PutMatch::IfVersion(want) => {
      let actual = live_committed_seq(cur);
      ObjErr::VersionConflict {
        expected: want,
        actual: if actual != want {
          actual
        } else {
          blocking.ver.seq
        },
      }
    }
    PutMatch::Overwrite => ObjErr::VersionConflict {
      expected: live_committed_seq(cur),
      actual: blocking.ver.seq,
    },
  }
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  async fn finish_commit_on_replica(
    &self,
    target: &SlotTarget<'_, B>,
    entry: StateEntry,
    committed_digest: Option<[u8; 16]>,
    holder_li: &[usize],
    inline_data: Option<&[u8]>,
  ) -> ObjResult<()> {
    let is_inline = inline_data.is_some();
    let outcome = self
      .repair_committed(
        target.key,
        CommittedRepair {
          entry,
          committed_digest,
          holders: holder_li,
          payload: inline_data,
          is_inline,
        },
      )
      .await?;
    if !holder_li.contains(&target.rep_idx) {
      if matches!(outcome, RepairOutcome::Superseded(_))
        && read_slot_on(target.store, target.mkey)
          .await?
          .is_some_and(|s| s.state.committed.is_some_and(|c| c.ver >= entry.ver))
      {
        return Ok(());
      }
      if entry.kind == RecordKind::Live && !is_inline {
        let bkey = blob_key(target.key, entry.ver)?;
        if matches!(target.store.head(&bkey).await, Err(ObjErr::NotFound)) {
          let payload = self
            .fetch_verified_blob(target.key, entry, holder_li)
            .await?;
          match target
            .store
            .put(
              &bkey,
              &payload,
              PutCond::if_absent().with_codec(CodecKind::Raw),
            )
            .await
          {
            Ok(_) => {}
            Err(ObjErr::AlreadyExists) => {
              let existing = target.store.get(&bkey).await?;
              entry.checksum.verify(&existing.data)?;
            }
            Err(err) => return Err(err),
          }
        }
      }
      match repair_slot_on(
        target.store,
        target.mkey,
        entry,
        committed_digest,
        inline_data,
      )
      .await?
      {
        SlotRepair::Confirmed | SlotRepair::Superseded(_) => {}
        SlotRepair::Unconfirmed => {
          return Err(ObjErr::UnresolvedPrepare(
            "wal committed slot repair retry exhausted",
          ));
        }
      }
    }
    Ok(())
  }

  async fn clear_peer_prepared(
    &self,
    target: &SlotTarget<'_, B>,
    cond: &PutCond,
    peer: ProbeSnap<B>,
    p_ver: WriteVer,
  ) -> ObjResult<ProbeOutcome> {
    let Some(mut snap) = peer.snap else {
      return Ok(ProbeOutcome::Cleared);
    };
    for attempt in 0..MAX_SLOT_CAS_RETRY {
      if let Some(c) = snap.state.committed
        && c.ver >= p_ver
      {
        let c_data = snap.state.committed_data.clone();
        Box::pin(self.finish_commit_on_replica(
          target,
          c,
          snap.committed_digest,
          &[peer.rep_idx],
          c_data.as_deref(),
        ))
        .await?;
        return Ok(ProbeOutcome::Committed);
      }
      if snap.state.prepared.is_none_or(|rp| rp.ver != p_ver) {
        return Ok(ProbeOutcome::Cleared);
      }
      let cleared = snap.state.clear_prepared_if(p_ver);
      let buf = cleared.encode_with_digests(snap.committed_digest, None);
      match peer
        .store
        .put(target.mkey, &buf, slot_put_cond(cond, Some(snap.slot_ver)))
        .await
      {
        Ok(_) => return Ok(ProbeOutcome::Cleared),
        Err(err @ ObjErr::StaleEpoch { .. }) => return Err(err),
        Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists) => {
          cas_retry_pause(attempt).await?;
          let Some(latest) = read_slot_on(&peer.store, target.mkey).await? else {
            return Ok(ProbeOutcome::Cleared);
          };
          snap = latest;
        }
        Err(err) => return Err(err),
      }
    }
    Err(ObjErr::UnresolvedPrepare(
      "wal prepared slot clear retry exhausted",
    ))
  }

  async fn probe_and_resolve_prepared(
    &self,
    target: &SlotTarget<'_, B>,
    cond: &PutCond,
    p_ver: WriteVer,
  ) -> ObjResult<ProbeOutcome> {
    let snap = self.snapshot_online_meta();
    let (quorum, online, skipped_cooled) = (snap.quorum, snap.online, snap.skipped_cooled);
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let total_replicas = self.replica_cnt();
    let mut ok_cnt = 0_usize;
    let mut err_cnt = 0_usize;
    let mut without_prep = 0_usize;
    let mut saw_commit = false;
    let mut snap_li: Vec<ProbeSnap<B>> = Vec::with_capacity(online.len());
    let mut completed = vec![false; online.len()];
    let outcome = race_slice_budget(
      &online,
      self.resolve_budget(),
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        let store = store.clone();
        async move {
          let res = read_slot_on(&store, target.mkey).await;
          (rep_idx, store, res)
        }
      },
      |idx, (rep_idx, store, res)| {
        completed[idx] = true;
        self.record_replica_outcome(rep_idx, &res);
        match res {
          Ok(snap) => {
            ok_cnt += 1;
            let committed_hit = snap
              .as_ref()
              .and_then(|sn| sn.state.committed)
              .is_some_and(|c| c.ver >= p_ver);
            let lacks_target = snap.as_ref().is_none_or(|sn| {
              sn.state.committed.is_none_or(|c| c.ver < p_ver)
                && sn.state.prepared.is_none_or(|rp| rp.ver != p_ver)
            });
            snap_li.push(ProbeSnap {
              rep_idx,
              store,
              snap,
            });
            if committed_hit {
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
    )
    .await;

    let mut timed_out = matches!(outcome, RaceBudgetOutcome::TimedOut);
    if timed_out {
      for (i, &(rep_idx, _)) in online.iter().enumerate() {
        if !completed[i] {
          self.record_replica_timeout(rep_idx);
        }
      }
    }

    if skipped_cooled && !saw_commit && total_replicas.saturating_sub(without_prep) >= quorum {
      let mut cooled_li = self.cooled_online_fallback(&online);
      cooled_li.retain(|(idx, _)| !snap_li.iter().any(|ps| ps.rep_idx == *idx));
      if !cooled_li.is_empty() {
        let mut completed = vec![false; cooled_li.len()];
        let fb = race_slice_budget(
          &cooled_li,
          self.resolve_budget(),
          |_, (rep_idx, store)| {
            let rep_idx = *rep_idx;
            let store = store.clone();
            async move {
              let res = read_slot_on(&store, target.mkey).await;
              (rep_idx, store, res)
            }
          },
          |idx, (rep_idx, store, res)| {
            completed[idx] = true;
            self.record_replica_outcome(rep_idx, &res);
            match res {
              Ok(snap) => {
                ok_cnt += 1;
                let committed_hit = snap
                  .as_ref()
                  .and_then(|sn| sn.state.committed)
                  .is_some_and(|c| c.ver >= p_ver);
                let lacks_target = snap.as_ref().is_none_or(|sn| {
                  sn.state.committed.is_none_or(|c| c.ver < p_ver)
                    && sn.state.prepared.is_none_or(|rp| rp.ver != p_ver)
                });
                snap_li.push(ProbeSnap {
                  rep_idx,
                  store,
                  snap,
                });
                if committed_hit {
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
        )
        .await;
        if matches!(fb, RaceBudgetOutcome::TimedOut) {
          timed_out = true;
          for (i, &(rep_idx, _)) in cooled_li.iter().enumerate() {
            if !completed[i] {
              self.record_replica_timeout(rep_idx);
            }
          }
        }
      }
    }

    let mut best_c: Option<StateEntry> = None;
    let mut best_digest: Option<[u8; 16]> = None;
    let mut best_data: Option<Vec<u8>> = None;
    for ps in &snap_li {
      if let Some(snap) = &ps.snap
        && let Some(c) = snap.state.committed
        && c.ver >= p_ver
      {
        if best_c.is_none_or(|cur| c.ver > cur.ver) {
          best_c = Some(c);
          best_digest = snap.committed_digest;
          best_data = snap.state.committed_data.clone();
        } else if best_c == Some(c) {
          if best_digest.is_none() {
            best_digest = snap.committed_digest;
          }
          if best_data.is_none() {
            best_data = snap.state.committed_data.clone();
          }
        }
      }
    }

    if let Some(best) = best_c {
      let holder_li: Vec<usize> = snap_li
        .iter()
        .filter(|ps| {
          ps.snap
            .as_ref()
            .and_then(|sn| sn.state.committed)
            .is_some_and(|c| c.ver == best.ver)
        })
        .map(|ps| ps.rep_idx)
        .collect();
      Box::pin(self.finish_commit_on_replica(
        target,
        best,
        best_digest,
        &holder_li,
        best_data.as_deref(),
      ))
      .await?;
      return Ok(ProbeOutcome::Committed);
    }

    if !saw_commit && total_replicas.saturating_sub(without_prep) >= quorum {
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
      if snap_li.len() < total_replicas {
        return Err(ObjErr::UnresolvedPrepare(
          "wal unresolved prepare pending offline replica",
        ));
      }
    }

    if ok_cnt < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum read failed"));
    }

    for peer in snap_li {
      if peer.rep_idx == target.rep_idx {
        continue;
      }
      let has_target = peer
        .snap
        .as_ref()
        .is_some_and(|sn| sn.state.prepared.is_some_and(|rp| rp.ver == p_ver));
      if has_target
        && matches!(
          self.clear_peer_prepared(target, cond, peer, p_ver).await?,
          ProbeOutcome::Committed
        )
      {
        return Ok(ProbeOutcome::Committed);
      }
    }
    Ok(ProbeOutcome::Cleared)
  }

  pub(crate) async fn prepare_slot_on(
    &self,
    target: SlotTarget<'_, B>,
    cond: &PutCond,
    entry: StateEntry,
    prepared_digest: Option<[u8; 16]>,
    inline_data: Option<&[u8]>,
  ) -> ObjResult<SlotState> {
    for attempt in 0..MAX_SLOT_CAS_RETRY {
      let snap = read_slot_on(target.store, target.mkey).await?;
      let (cur, cur_c_digest, slot_ver) = match snap {
        Some(s) => (s.state, s.committed_digest, Some(s.slot_ver)),
        None => (SlotState::default(), None, None),
      };
      if cond.fence.is_some()
        && let Some(c) = cur.committed
        && c.ver.epoch > entry.ver.epoch
      {
        return Err(ObjErr::StaleEpoch {
          expected: c.ver.epoch,
          actual: entry.ver.epoch,
        });
      }
      check_prepare_precond(&cur, cond)?;
      if cur.prepared == Some(entry) && cur.prepared_data.as_deref() == inline_data {
        return Ok(cur);
      }
      if let Some(c) = cur.committed
        && (entry.ver <= c.ver || entry.ver.seq <= c.ver.seq)
      {
        return Err(prepare_conflict_err(cond, &cur, c));
      }
      if let Some(p) = cur.prepared
        && cur.committed.is_none_or(|c| p.ver > c.ver)
        && p.ver != entry.ver
      {
        if p.ver.epoch > entry.ver.epoch {
          return Err(ObjErr::StaleEpoch {
            expected: p.ver.epoch,
            actual: entry.ver.epoch,
          });
        }
        if p.ver.epoch == entry.ver.epoch && entry.ver.seq <= p.ver.seq {
          return Err(prepare_conflict_err(cond, &cur, p));
        }
        if matches!(
          Box::pin(self.probe_and_resolve_prepared(&target, cond, p.ver)).await?,
          ProbeOutcome::Committed
        ) {
          continue;
        }
      }
      let next = cur.with_prepare_exact(entry, inline_data.map(<[u8]>::to_vec));
      let buf = next.encode_with_digests(cur_c_digest, prepared_digest);
      match target
        .store
        .put(target.mkey, &buf, slot_put_cond(cond, slot_ver))
        .await
      {
        Ok(_) => return Ok(next),
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(err) => return Err(err),
      }
    }
    let snap = read_slot_on(target.store, target.mkey).await?;
    let cur = snap.map_or_else(SlotState::default, |s| s.state);
    check_prepare_precond(&cur, cond)?;
    let blocker = cur.prepared.or(cur.committed).unwrap_or(entry);
    Err(prepare_conflict_err(cond, &cur, blocker))
  }
}

pub(crate) async fn commit_slot_on<B: ObjStore>(
  store: &B,
  mkey: &ObjKey,
  cond: &PutCond,
  entry: StateEntry,
) -> ObjResult<SlotState> {
  for attempt in 0..MAX_SLOT_CAS_RETRY {
    let Some(snap) = read_slot_on(store, mkey).await? else {
      return Err(ObjErr::VersionConflict {
        expected: entry.ver.seq,
        actual: 0,
      });
    };
    let cur = snap.state;
    // Idempotent replay of the exact same committed entry needs no second slot write.
    if cur.committed == Some(entry) && cur.prepared != Some(entry) {
      return Ok(cur);
    }
    if cur.prepared != Some(entry) {
      return Err(ObjErr::VersionConflict {
        expected: entry.ver.seq,
        actual: cur.committed.map_or(0, |c| c.ver.seq),
      });
    }
    if let Some(c) = cur.committed
      && (entry.ver <= c.ver || entry.ver.seq <= c.ver.seq)
    {
      return Err(ObjErr::VersionConflict {
        expected: entry.ver.seq,
        actual: c.ver.seq,
      });
    }
    let next = cur.with_commit(entry, None);
    let buf = next.encode_with_digests(snap.prepared_digest, None);
    match store
      .put(mkey, &buf, slot_put_cond(cond, Some(snap.slot_ver)))
      .await
    {
      Ok(_) => return Ok(next),
      Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists) => {
        cas_retry_pause(attempt).await?;
        continue;
      }
      Err(err) => return Err(err),
    }
  }
  let snap = read_slot_on(store, mkey).await?;
  match snap {
    Some(s) if s.state.committed == Some(entry) => Ok(s.state),
    Some(s) => Err(ObjErr::VersionConflict {
      expected: entry.ver.seq,
      actual: s.state.committed.map_or(0, |c| c.ver.seq),
    }),
    None => Err(ObjErr::VersionConflict {
      expected: entry.ver.seq,
      actual: 0,
    }),
  }
}

pub(crate) async fn repair_slot_on<B: ObjStore>(
  store: &B,
  mkey: &ObjKey,
  entry: StateEntry,
  committed_digest: Option<[u8; 16]>,
  inline_data: Option<&[u8]>,
) -> ObjResult<SlotRepair> {
  for attempt in 0..MAX_SLOT_CAS_RETRY {
    let snap = read_slot_on(store, mkey).await?;
    let (cur, cur_c_digest, cur_p_digest, slot_ver) = match snap {
      Some(s) => (
        s.state,
        s.committed_digest,
        s.prepared_digest,
        Some(s.slot_ver),
      ),
      None => (SlotState::default(), None, None, None),
    };
    if cur.committed == Some(entry)
      && (inline_data.is_none() || cur.committed_data.as_deref() == inline_data)
      && cur.prepared.is_none_or(|p| p.ver > entry.ver)
    {
      return Ok(SlotRepair::Confirmed);
    }
    if let Some(c) = cur.committed
      && c.ver > entry.ver
    {
      return Ok(SlotRepair::Superseded(c));
    }
    let next = cur.with_commit(entry, inline_data.map(<[u8]>::to_vec));
    let next_c_digest = if entry.kind == RecordKind::Tombstone {
      None
    } else {
      committed_digest.or(cur_c_digest)
    };
    let next_p_digest = next.prepared.and(cur_p_digest);
    let buf = next.encode_with_digests(next_c_digest, next_p_digest);
    match store
      .put(mkey, &buf, slot_put_cond(&PutCond::overwrite(), slot_ver))
      .await
    {
      Ok(_) => return Ok(SlotRepair::Confirmed),
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
        cas_retry_pause(attempt).await?;
        continue;
      }
      Err(err) => return Err(err),
    }
  }
  Ok(SlotRepair::Unconfirmed)
}

/// Clears a prepared entry matching `ver` and returns `true` only when the slot
/// is confirmed to hold no reference to `ver`.
pub(crate) async fn clear_prepared_on<B: ObjStore>(
  store: &B,
  mkey: &ObjKey,
  ver: WriteVer,
) -> bool {
  for attempt in 0..MAX_SLOT_CAS_RETRY {
    match read_slot_on(store, mkey).await {
      Ok(None) => return true,
      Ok(Some(snap)) => {
        let committed_matches = snap.state.committed.is_some_and(|c| c.ver == ver);
        let next = snap.state.clone().clear_prepared_if(ver);
        if next == snap.state {
          return !committed_matches;
        }
        let buf = next.encode_with_digests(snap.committed_digest, None);
        match store
          .put(
            mkey,
            &buf,
            PutCond::if_version(snap.slot_ver).with_codec(CodecKind::Raw),
          )
          .await
        {
          Ok(_) => return !committed_matches,
          Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)
            if attempt + 1 < MAX_SLOT_CAS_RETRY =>
          {
            if cas_retry_pause(attempt).await.is_err() {
              return false;
            }
          }
          Err(_) => return false,
        }
      }
      Err(_) => return false,
    }
  }
  false
}
