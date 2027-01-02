//! [`ObjStore`] implementation over [`WalRepStore`].

use std::{ops::ControlFlow, rc::Rc};

use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, DeleteMatch, FenceReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr,
  ObjKey, ObjMeta, ObjResult, ObjStorageStats, ObjStore, PutCond, PutMatch, RangeSpec, ReadPage,
  ReadPageReq,
};
use anydb_spi_type::Epoch;
use ihash::hash128;

use crate::{
  quorum::{pick_higher_stale, race_slice},
  record::{INLINE_META_MAX, RecordKind, StateEntry, blob_key, digest_etag, meta_key},
  replica::{CommittedRepair, DiscoverRes, MetaWrite, PayloadWrite, WalRepStore, next_write_ver},
};

/// Bounded convergence attempts for unconditional deletes racing with concurrent writers.
const UNCONDITIONAL_DELETE_CONFLICT_RETRY: u32 = 8;
/// Bounded retries when a superseded blob is GC'd between quorum discovery and fetch.
pub(crate) const MAX_SUPERSEDED_BLOB_RETRY: usize = 2;

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn verify_fence_quorum(
    &self,
    key: &ObjKey,
    fence: Option<&FenceReq>,
  ) -> ObjResult<()> {
    let Some(fence) = fence else {
      return Ok(());
    };
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let mkey = meta_key(key)?;
    let probe_cond = DeleteCond {
      fence: Some(fence.clone()),
      match_cond: DeleteMatch::IfVersion(0),
    };
    let total = online.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut stale_err: Option<ObjErr> = None;
    let mut backend_err: Option<ObjErr> = None;
    let mut backend_err_cnt = 0_usize;

    let res = race_slice(
      &online,
      |_, (_, store)| {
        let mkey = &mkey;
        let probe_cond = &probe_cond;
        async move { store.delete(mkey, probe_cond.clone()).await }
      },
      |idx, r| {
        done_cnt += 1;
        self.record_replica_outcome(online[idx].0, &r);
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
    if backend_err_cnt >= quorum
      && let Some(err) = backend_err
    {
      return Err(err);
    }
    Err(ObjErr::QuorumUnavailable("wal quorum fence check failed"))
  }

  pub(crate) async fn check_put_precond(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    disc: &DiscoverRes,
  ) -> ObjResult<()> {
    if let Some(best) = disc.best_committed
      && disc.committed_holders.len() < self.quorum()
    {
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
    match cond.match_cond {
      PutMatch::Overwrite => Ok(()),
      PutMatch::IfAbsent => {
        if let Some(best) = disc.best_committed
          && best.kind == RecordKind::Live
        {
          self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
          return Err(ObjErr::AlreadyExists);
        }
        Ok(())
      }
      PutMatch::IfVersion(want) => {
        let actual = disc
          .best_committed
          .filter(|b| b.kind == RecordKind::Live)
          .map_or(0, |b| b.ver.seq);
        if actual != want {
          self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
          return Err(ObjErr::VersionConflict {
            expected: want,
            actual,
          });
        }
        Ok(())
      }
    }
  }

  async fn delete_inner(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let expected_version = match cond.match_cond {
      DeleteMatch::Any => None,
      DeleteMatch::IfVersion(ver) => {
        if ver == 0 {
          self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
          return Ok(false);
        }
        Some(ver)
      }
    };
    let (writer_id, alg, gate) = self.snapshot_cfg();
    gate
      .with_lock(Rc::<str>::from(key.as_str()), async {
        let mut disc = self.discover_quorum(key).await?;
        let mut conflict_cnt = 0_u32;
        loop {
          let Some(best) = disc.best_committed else {
            self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
            return Ok(false);
          };
          if best.kind == RecordKind::Tombstone {
            self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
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
            return Ok(false);
          }
          if expected_version.is_some_and(|want| best.ver.seq != want) {
            self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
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
            return Ok(false);
          }
          let mut tomb_cond = match expected_version {
            Some(want) => PutCond::if_version(want).with_codec(CodecKind::Raw),
            None => PutCond::overwrite().with_codec(CodecKind::Raw),
          };
          tomb_cond.fence = cond.fence.clone();
          let tomb = StateEntry {
            ver: next_write_ver(&tomb_cond, &disc, writer_id),
            kind: RecordKind::Tombstone,
            size_byte: 0,
            etag: 0,
            checksum: Checksum::new(alg, 0),
            codec: best.codec,
            high_entropy_hint: best.high_entropy_hint,
            stream_class: best.stream_class,
          };
          match self
            .prepare_and_commit_meta(
              key,
              &tomb_cond,
              MetaWrite {
                entry: tomb,
                content_digest: None,
                payload: PayloadWrite::None,
              },
              None,
            )
            .await
          {
            Ok(()) => return Ok(true),
            Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)
              if expected_version.is_some() =>
            {
              self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
              return Ok(false);
            }
            Err(err @ (ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)) => {
              // An unconditional delete raced with a concurrent writer. Re-discover and
              // converge: a tombstone or absent record means the delete is already done,
              // otherwise advance with a bounded number of fresh version attempts.
              conflict_cnt = conflict_cnt.saturating_add(1);
              disc = self.discover_quorum(key).await?;
              let still_live = disc
                .best_committed
                .is_some_and(|b| b.kind == RecordKind::Live);
              if still_live && conflict_cnt >= UNCONDITIONAL_DELETE_CONFLICT_RETRY {
                self.verify_fence_quorum(key, cond.fence.as_ref()).await?;
                return Err(err);
              }
            }
            Err(err) => return Err(err),
          }
        }
      })
      .await
  }
}

impl<B: ObjStore + Clone> ObjStore for WalRepStore<B> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    Box::pin(async {
      if data.len() > MAX_SMALL_OBJ_BYTE {
        return Err(ObjErr::PayloadTooLarge {
          limit: MAX_SMALL_OBJ_BYTE,
          actual: data.len(),
        });
      }
      let (writer_id, alg, gate) = self.snapshot_cfg();
      gate
        .with_lock(Rc::<str>::from(key.as_str()), async {
          let disc = self.discover_quorum(key).await?;
          self.check_put_precond(key, &cond, &disc).await?;

          let ver = next_write_ver(&cond, &disc, writer_id);
          let content_digest = hash128(data).to_le_bytes();
          let entry = StateEntry {
            ver,
            kind: RecordKind::Live,
            size_byte: data.len() as u64,
            etag: digest_etag(content_digest, ver.seq),
            checksum: Checksum::compute(alg, data),
            codec: cond.codec,
            high_entropy_hint: cond.high_entropy_hint,
            stream_class: cond.stream_class,
          };
          let payload = if data.len() <= INLINE_META_MAX {
            PayloadWrite::Inline(data)
          } else {
            PayloadWrite::External(data)
          };
          self
            .prepare_and_commit_meta(
              key,
              &cond,
              MetaWrite {
                entry,
                content_digest: Some(content_digest),
                payload,
              },
              None,
            )
            .await?;
          Ok(entry.into_meta(key.clone()))
        })
        .await
    })
    .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(async {
      let mut disc = self.discover_quorum(key).await?;
      let mut retries = 0_usize;
      loop {
        let Some(best) = disc.best_committed else {
          return Err(ObjErr::NotFound);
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
          return Err(ObjErr::NotFound);
        }
        if let Some(inline) = disc.best_committed_data {
          if disc.committed_holders.len() < self.quorum() || !disc.lagging.is_empty() {
            self
              .repair_committed(
                key,
                CommittedRepair {
                  entry: best,
                  committed_digest: disc.best_committed_digest,
                  holders: &disc.committed_holders,
                  payload: Some(&inline),
                  is_inline: true,
                },
              )
              .await?;
          }
          return Ok(ObjData {
            meta: best.into_meta(key.clone()),
            data: inline,
          });
        }
        let data = match self
          .fetch_verified_blob(key, best, &disc.committed_holders)
          .await
        {
          Ok(data) => data,
          Err(err @ ObjErr::QuorumUnavailable(_)) if retries < MAX_SUPERSEDED_BLOB_RETRY => {
            let next_disc = self.discover_quorum(key).await?;
            let advanced = next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver);
            if !advanced {
              return Err(err);
            }
            retries += 1;
            disc = next_disc;
            continue;
          }
          Err(err) => return Err(err),
        };
        if disc.committed_holders.len() < self.quorum() || !disc.lagging.is_empty() {
          self
            .repair_committed(
              key,
              CommittedRepair {
                entry: best,
                committed_digest: disc.best_committed_digest,
                holders: &disc.committed_holders,
                payload: Some(&data),
                is_inline: false,
              },
            )
            .await?;
        }
        return Ok(ObjData {
          meta: best.into_meta(key.clone()),
          data,
        });
      }
    })
    .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(async {
      let mut disc = self.discover_quorum(key).await?;
      let mut retries = 0_usize;
      loop {
        let Some(best) = disc.best_committed else {
          return Err(ObjErr::NotFound);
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
          return Err(ObjErr::NotFound);
        }
        let (start, end) = range.resolve(best.size_byte)?;
        if let Some(inline) = disc.best_committed_data {
          if disc.committed_holders.len() < self.quorum() {
            self
              .repair_committed(
                key,
                CommittedRepair {
                  entry: best,
                  committed_digest: disc.best_committed_digest,
                  holders: &disc.committed_holders,
                  payload: Some(&inline),
                  is_inline: true,
                },
              )
              .await?;
          }
          return Ok(inline[start as usize..end as usize].to_vec());
        }
        if disc.committed_holders.len() < self.quorum()
          && let Err(err) = self
            .repair_committed(
              key,
              CommittedRepair {
                entry: best,
                committed_digest: disc.best_committed_digest,
                holders: &disc.committed_holders,
                payload: None,
                is_inline: false,
              },
            )
            .await
        {
          if let ObjErr::QuorumUnavailable(_) = err
            && retries < MAX_SUPERSEDED_BLOB_RETRY
          {
            let next_disc = self.discover_quorum(key).await?;
            let advanced = next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver);
            if !advanced {
              return Err(err);
            }
            retries += 1;
            disc = next_disc;
            continue;
          }
          return Err(err);
        }
        let (_, online) = self.snapshot_online();
        let bkey = blob_key(key, best.ver)?;
        match self
          .race_preferred_batches(
            online,
            &disc.committed_holders,
            |store| {
              let bkey = bkey.clone();
              async move { store.range_read(&bkey, range).await }
            },
            |err| match err {
              ObjErr::InvalidRange => ControlFlow::Break(ObjErr::InvalidRange),
              _ => ControlFlow::Continue(()),
            },
            "wal quorum range read failed",
          )
          .await
        {
          Ok(data) => return Ok(data),
          Err(err @ ObjErr::QuorumUnavailable(_)) if retries < MAX_SUPERSEDED_BLOB_RETRY => {
            let next_disc = self.discover_quorum(key).await?;
            let advanced = next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver);
            if !advanced {
              return Err(err);
            }
            retries += 1;
            disc = next_disc;
          }
          Err(err) => return Err(err),
        }
      }
    })
    .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    Box::pin(self.resolve_live_meta(key))
      .await?
      .ok_or(ObjErr::NotFound)
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    Box::pin(self.delete_inner(key, cond)).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    Box::pin(self.read_catalog_page(req)).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    Box::pin(self.list_page_impl(req)).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Box::pin(async {
      let (quorum, online) = self.snapshot_online();
      if online.len() < quorum {
        return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
      }
      let total = online.len();
      let mut ok_cnt = 0_usize;
      let mut done_cnt = 0_usize;
      let mut stale_err: Option<ObjErr> = None;

      let res = race_slice(
        &online,
        |_, (_, store)| async move { store.fence_epoch(scope, epoch).await },
        |idx, r| {
          done_cnt += 1;
          self.record_replica_outcome(online[idx].0, &r);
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
        },
      )
      .await;

      if res == Some(true) {
        return Ok(epoch);
      }
      if let Some(err) = stale_err {
        return Err(err);
      }
      Err(ObjErr::QuorumUnavailable("wal quorum fence failed"))
    })
    .await
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    let st = self.state.borrow();
    for node in &st.replica_li {
      if node.online {
        node.store.record_pack_stat_delta(total_delta, live_delta);
      }
    }
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    let st = self.state.borrow();
    for node in &st.replica_li {
      if node.online {
        node
          .store
          .record_blob_ref_delta(logical_delta, unique_delta);
      }
    }
  }

  async fn flush_stat_deltas(&self) {
    let (_, online) = self.snapshot_online();
    for (_, store) in online {
      store.flush_stat_deltas().await;
    }
  }

  fn storage_stats(&self) -> ObjStorageStats {
    let st = self.state.borrow();
    st.replica_li
      .iter()
      .find(|node| node.online)
      .map_or_else(ObjStorageStats::default, |node| node.store.storage_stats())
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    let st = self.state.borrow();
    st.replica_li
      .iter()
      .filter_map(|node| node.store.max_stream_obj_bytes())
      .min()
  }
}
