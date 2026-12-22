//! [`ObjStore`] implementation over [`WalRepStore`].

use std::{collections::BTreeSet, ops::ControlFlow};

use anydb_spi_obj::{
  Checksum, Epoch, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode,
  RangeSpec,
};
use ihash::{HashSet, hash64};

use crate::{
  quorum::{FutList, LocalFut, pick_higher_stale, race_until},
  record::{RecordKind, StateEntry, WriteVer, blob_key, meta_prefix, strip_meta_key},
  replica::WalRepStore,
};

impl<B: ObjStore + Clone> ObjStore for WalRepStore<B> {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let (writer_id, alg, gate) = self.snapshot_cfg();
    let _guard = gate.lock(key.as_str()).await;
    let disc = self.discover_quorum(key).await?;
    if matches!(mode, PutMode::IfAbsent)
      && let Some(best) = disc.best_committed
      && best.kind == RecordKind::Live
    {
      if disc.committed_holders.len() < self.quorum() {
        let _ = self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await;
      }
      return Err(ObjErr::AlreadyExists);
    }

    let epoch = match &mode {
      PutMode::Fence { epoch, .. } => *epoch,
      PutMode::Overwrite | PutMode::IfAbsent => disc.max_epoch,
    };
    let seq = disc.max_seq.saturating_add(1);
    let ver = WriteVer {
      epoch,
      seq,
      writer_id,
    };
    let entry = StateEntry {
      ver,
      kind: RecordKind::Live,
      size_byte: data.len() as u64,
      etag: hash64(data) ^ seq,
      checksum: Checksum::compute(alg, data),
    };
    self
      .prepare_and_commit_meta(key, &mode, entry, Some(data), None)
      .await?;
    Ok(entry.into_meta(key.clone()))
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Err(ObjErr::NotFound);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        let _ = self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await;
      }
      return Err(ObjErr::NotFound);
    }
    let data = self
      .fetch_verified_blob(key, best, &disc.committed_holders)
      .await?;
    if disc.committed_holders.len() < self.quorum() || !disc.lagging.is_empty() {
      self
        .repair_committed(key, best, &disc.committed_holders, Some(&data))
        .await?;
    }
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Err(ObjErr::NotFound);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        let _ = self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await;
      }
      return Err(ObjErr::NotFound);
    }
    let _ = range.resolve(best.size_byte)?;
    if disc.committed_holders.len() < self.quorum() {
      self
        .repair_committed(key, best, &disc.committed_holders, None)
        .await?;
    }
    let (_, online) = self.snapshot_online();
    let holder_set: HashSet<usize> = disc.committed_holders.iter().copied().collect();
    let bkey = blob_key(key, best.ver)?;
    let preferred: Vec<(usize, B)> = online
      .iter()
      .filter(|(i, _)| holder_set.contains(i))
      .cloned()
      .collect();
    let fallback: Vec<(usize, B)> = online
      .into_iter()
      .filter(|(i, _)| !holder_set.contains(i))
      .collect();

    for batch in [preferred, fallback] {
      if batch.is_empty() {
        continue;
      }
      let futs: FutList<'_, ObjResult<Vec<u8>>> = batch
        .into_iter()
        .map(|(_, store)| {
          let bkey = bkey.clone();
          Some(Box::pin(async move { store.range_read(&bkey, range).await })
            as LocalFut<'_, ObjResult<Vec<u8>>>)
        })
        .collect();
      let mut bad_range = false;
      let res = race_until(futs, |_, r| match r {
        Ok(chunk) => ControlFlow::Break(chunk),
        Err(ObjErr::InvalidRange) => {
          bad_range = true;
          ControlFlow::Continue(())
        }
        Err(_) => ControlFlow::Continue(()),
      })
      .await;
      if let Some(chunk) = res {
        return Ok(chunk);
      }
      if bad_range {
        return Err(ObjErr::InvalidRange);
      }
    }
    Err(ObjErr::Backend("wal quorum range read failed".into()))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.resolve_live_meta(key).await?.ok_or(ObjErr::NotFound)
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let (writer_id, alg, gate) = self.snapshot_cfg();
    let _guard = gate.lock(key.as_str()).await;
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Ok(false);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        let _ = self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await;
      }
      return Ok(false);
    }
    let tomb = StateEntry {
      ver: WriteVer {
        epoch: disc.max_epoch,
        seq: disc.max_seq.saturating_add(1),
        writer_id,
      },
      kind: RecordKind::Tombstone,
      size_byte: 0,
      etag: 0,
      checksum: Checksum::new(alg, 0),
    };
    self
      .prepare_and_commit_meta(key, &PutMode::Overwrite, tomb, None, None)
      .await?;
    Ok(true)
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
    }
    let pfx = meta_prefix(prefix);
    let futs: FutList<'_, ObjResult<Vec<ObjMeta>>> = online
      .into_iter()
      .map(|(_, store)| {
        let pfx = pfx.clone();
        Some(Box::pin(async move { store.list_prefix(&pfx, usize::MAX).await })
          as LocalFut<'_, ObjResult<Vec<ObjMeta>>>)
      })
      .collect();

    let total = futs.len();
    let mut done = 0_usize;
    let mut ok_lists = Vec::with_capacity(quorum);
    let got_quorum = race_until(futs, |_, r| {
      done += 1;
      if let Ok(li) = r {
        ok_lists.push(li);
        if ok_lists.len() >= quorum {
          return ControlFlow::Break(true);
        }
      }
      if ok_lists.len() + (total - done) < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if got_quorum != Some(true) {
      return Err(ObjErr::Backend("wal quorum list failed".into()));
    }
    if limit == 0 {
      return Ok(Vec::new());
    }

    let mut candidate_keys = BTreeSet::new();
    for li in ok_lists {
      for m in li {
        if let Some(logical) = strip_meta_key(m.key.as_str()) {
          candidate_keys.insert(logical.to_owned());
        }
      }
    }

    let mut out = Vec::with_capacity(limit.min(candidate_keys.len()));
    for raw in candidate_keys {
      if out.len() >= limit {
        break;
      }
      let key = ObjKey::parse(&raw)?;
      if let Some(meta) = self.resolve_live_meta(&key).await? {
        out.push(meta);
      }
    }
    Ok(out)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
    }
    let futs: Vec<Option<LocalFut<'_, ObjResult<Epoch>>>> = online
      .into_iter()
      .map(|(_, store)| {
        let scope = scope.to_owned();
        Some(Box::pin(async move { store.fence_epoch(&scope, epoch).await })
          as LocalFut<'_, ObjResult<Epoch>>)
      })
      .collect();

    let total = futs.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut stale_err: Option<ObjErr> = None;

    let res = race_until(futs, |_, r| {
      done_cnt += 1;
      match r {
        Ok(_) => {
          ok_cnt += 1;
          if ok_cnt >= quorum {
            return ControlFlow::Break(true);
          }
        }
        Err(err @ ObjErr::StaleEpoch { .. }) => {
          stale_err = pick_higher_stale(stale_err.take(), err);
        }
        Err(_) => {}
      }
      if ok_cnt + (total - done_cnt) < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if res == Some(true) {
      return Ok(epoch);
    }
    if let Some(err) = stale_err {
      return Err(err);
    }
    Err(ObjErr::Backend("wal quorum fence failed".into()))
  }
}
