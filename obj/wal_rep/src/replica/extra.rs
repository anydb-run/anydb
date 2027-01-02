//! Quorum prepare/commit and metadata resolution split from replica core.

use std::{future::Future, ops::ControlFlow, time::Duration};

use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond};
use hio_exec::sleep;
use ihash::HashSet;

use super::{OnlineList, WalRepStore};
use crate::{
  ops::MAX_SUPERSEDED_BLOB_RETRY,
  quorum::{pick_higher_stale, race_slice, race_slice_budget},
  record::{RecordKind, StateEntry, blob_key, meta_key},
  replica::{CommittedRepair, DiscoverRes},
  slot::{SlotTarget, clear_prepared_on, commit_slot_on},
};

#[derive(Clone, Copy)]
pub(crate) enum PayloadWrite<'a> {
  None,
  Inline(&'a [u8]),
  External(&'a [u8]),
}

#[derive(Clone, Copy)]
pub(crate) struct MetaWrite<'a> {
  pub(crate) entry: StateEntry,
  pub(crate) content_digest: Option<[u8; 16]>,
  pub(crate) payload: PayloadWrite<'a>,
}

impl<B: Clone> WalRepStore<B> {
  pub(crate) async fn race_preferred_batches<T, Fut>(
    &self,
    online: OnlineList<B>,
    preferred: &[usize],
    mut make_fut: impl FnMut(B) -> Fut,
    mut on_err: impl FnMut(&ObjErr) -> ControlFlow<ObjErr>,
    fallback_err: &'static str,
  ) -> ObjResult<T>
  where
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
        |idx, r| {
          self.record_replica_outcome(batch[idx].0, &r);
          match r {
            Ok(val) => ControlFlow::Break(val),
            Err(err) => {
              if let ControlFlow::Break(fatal) = on_err(&err) {
                abort_err = Some(fatal);
              }
              ControlFlow::Continue(())
            }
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
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn prepare_and_commit_meta(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    write: MetaWrite<'_>,
    targets: Option<Vec<(usize, B)>>,
  ) -> ObjResult<()> {
    let MetaWrite {
      entry,
      content_digest,
      payload,
    } = write;
    let (quorum, online) = match targets {
      Some(t) => (self.quorum(), t),
      None => self.snapshot_online(),
    };
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let mkey = meta_key(key)?;
    let external_bkey = match payload {
      PayloadWrite::External(_) => Some(blob_key(key, entry.ver)?),
      PayloadWrite::None | PayloadWrite::Inline(_) => None,
    };
    let inline_data = match payload {
      PayloadWrite::Inline(bytes) => Some(bytes),
      PayloadWrite::None | PayloadWrite::External(_) => None,
    };
    let total = online.len();
    let mut done_cnt = 0_usize;
    let mut prepared: Vec<(usize, B)> = Vec::with_capacity(quorum);
    let mut exists_cnt = 0_usize;
    let mut ver_conflict: Option<ObjErr> = None;
    let mut stale_err: Option<ObjErr> = None;
    let mut unresolved_err: Option<ObjErr> = None;
    let mut backend_err: Option<ObjErr> = None;
    let mut backend_err_cnt = 0_usize;
    let mut done_flags = vec![false; total];

    let prep_ok = race_slice(
      &online,
      |_, (rep_idx, store)| {
        let rep_idx = *rep_idx;
        let mkey = &mkey;
        let bkey = external_bkey.as_ref();
        async move {
          if let (PayloadWrite::External(bytes), Some(bkey)) = (payload, bkey) {
            let mut blob_cond = PutCond::if_absent().with_codec(CodecKind::Raw);
            blob_cond.fence = cond.fence.clone();
            match store.put(bkey, bytes, blob_cond).await {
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
              content_digest,
              inline_data,
            )
            .await
        }
      },
      |idx, res| {
        done_cnt += 1;
        done_flags[idx] = true;
        self.record_replica_outcome(online[idx].0, &res);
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
        if clear_prepared_on(store, &mkey, entry.ver).await
          && let Some(bkey) = external_bkey.as_ref()
          && entry.kind == RecordKind::Live
        {
          let _ = store.delete(bkey, DeleteCond::any()).await;
        }
      }
      // Best-effort bounded cleanup for replicas whose in-flight prepare RPCs were dropped
      // on early quorum failure so they do not strand orphan prepared slots.
      let cancelled: Vec<(usize, B)> = online
        .iter()
        .enumerate()
        .filter(|(idx, _)| !done_flags[*idx])
        .map(|(_, (rep_idx, store))| (*rep_idx, store.clone()))
        .collect();
      if !cancelled.is_empty() {
        let cleanup_budget = self
          .resolve_budget()
          .clamp(Duration::from_millis(20), Duration::from_millis(250));
        let _ = race_slice_budget(
          &cancelled,
          cleanup_budget,
          |_, (_, store)| {
            let mkey = &mkey;
            let bkey = external_bkey.as_ref();
            async move {
              // `prep_ok != Some(true)` guarantees `entry.ver` cannot commit, and
              // `bkey` embeds `(epoch, seq, writer_id, attempt_seq)` so deleting it
              // cannot affect any committed or sibling write.
              let _ = clear_prepared_on(store, mkey, entry.ver).await;
              sleep(Duration::from_millis(5)).await;
              if clear_prepared_on(store, mkey, entry.ver).await
                && let Some(bkey) = bkey
                && entry.kind == RecordKind::Live
              {
                let _ = store.delete(bkey, DeleteCond::any()).await;
              }
            }
          },
          |_, _| ControlFlow::<()>::Continue(()),
        )
        .await;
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
      |idx, r| {
        done_cnt += 1;
        self.record_replica_outcome(prepared[idx].0, &r);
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
        let remaining = total - done_cnt;
        if ok_cnt + remaining < quorum
          && (backend_err_cnt >= quorum || backend_err_cnt + remaining < quorum)
        {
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
    if let Some(err) = unresolved_err {
      return Err(err);
    }
    if backend_err_cnt >= quorum
      && let Some(err) = backend_err
    {
      return Err(err);
    }
    Err(ObjErr::QuorumUnavailable("wal quorum commit failed"))
  }

  pub(crate) async fn resolve_live_meta(&self, key: &ObjKey) -> ObjResult<Option<ObjMeta>> {
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Ok(None);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        self
          .repair_committed(
            key,
            CommittedRepair {
              entry: best,
              committed_digest: None,
              holders: &disc.committed_holders,
              payload: None,
              is_inline: false,
            },
          )
          .await?;
      }
      return Ok(None);
    }
    if disc.committed_holders.len() < self.quorum() {
      let is_inline = disc.best_committed_data.is_some();
      self
        .repair_committed(
          key,
          CommittedRepair {
            entry: best,
            committed_digest: disc.best_committed_digest,
            holders: &disc.committed_holders,
            payload: disc.best_committed_data.as_deref(),
            is_inline,
          },
        )
        .await?;
    }
    Ok(Some(best.into_meta(key.clone())))
  }

  pub(crate) async fn advance_superseded_discover(
    &self,
    key: &ObjKey,
    best: StateEntry,
    err: ObjErr,
    retries: &mut usize,
    disc: &mut DiscoverRes,
  ) -> ObjResult<()> {
    if !matches!(err, ObjErr::QuorumUnavailable(_) | ObjErr::NotFound)
      || *retries >= MAX_SUPERSEDED_BLOB_RETRY
    {
      return Err(err);
    }
    let next_disc = self.discover_quorum(key).await?;
    if !next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver) {
      return Err(err);
    }
    *retries += 1;
    *disc = next_disc;
    Ok(())
  }
}
