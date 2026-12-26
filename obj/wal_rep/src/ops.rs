//! [`ObjStore`] implementation over [`WalRepStore`].

use std::ops::ControlFlow;

use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, DeleteMatch, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, PutCond, PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;
use ihash::hash64;

use crate::{
  quorum::{pick_higher_stale, race_slice},
  record::{RecordKind, StateEntry, blob_key},
  replica::{DiscoverRes, WalRepStore, next_write_ver, race_preferred_batches},
};

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn check_put_precond(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    disc: &DiscoverRes,
  ) -> ObjResult<()> {
    if let Some(best) = disc.best_committed
      && disc.committed_holders.len() < self.quorum()
    {
      self
        .repair_committed(key, best, &disc.committed_holders, None)
        .await?;
    }
    match cond.match_cond {
      PutMatch::Overwrite => Ok(()),
      PutMatch::IfAbsent => {
        if let Some(best) = disc.best_committed
          && best.kind == RecordKind::Live
        {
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
          return Ok(false);
        }
        Some(ver)
      }
    };
    let (writer_id, alg, gate) = self.snapshot_cfg();
    gate
      .with_lock(key.as_str(), async {
        let disc = self.discover_quorum(key).await?;
        let Some(best) = disc.best_committed else {
          return Ok(false);
        };
        if best.kind == RecordKind::Tombstone {
          if disc.committed_holders.len() < self.quorum() {
            self
              .repair_committed(key, best, &disc.committed_holders, None)
              .await?;
          }
          return Ok(false);
        }
        if expected_version.is_some_and(|want| best.ver.seq != want) {
          if disc.committed_holders.len() < self.quorum() {
            self
              .repair_committed(key, best, &disc.committed_holders, None)
              .await?;
          }
          return Ok(false);
        }
        let mut tomb_cond = match expected_version {
          Some(want) => PutCond::if_version(want).with_codec(CodecKind::Raw),
          None => PutCond::overwrite().with_codec(CodecKind::Raw),
        };
        tomb_cond.fence = cond.fence;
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
          .prepare_and_commit_meta(key, &tomb_cond, tomb, None, None)
          .await
        {
          Ok(()) => Ok(true),
          Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)
            if expected_version.is_some() =>
          {
            Ok(false)
          }
          Err(err) => Err(err),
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
        .with_lock(key.as_str(), async {
          let disc = self.discover_quorum(key).await?;
          self.check_put_precond(key, &cond, &disc).await?;

          let ver = next_write_ver(&cond, &disc, writer_id);
          let entry = StateEntry {
            ver,
            kind: RecordKind::Live,
            size_byte: data.len() as u64,
            etag: hash64(data) ^ ver.seq,
            checksum: Checksum::compute(alg, data),
            codec: cond.codec,
            high_entropy_hint: cond.high_entropy_hint,
            stream_class: cond.stream_class,
          };
          self
            .prepare_and_commit_meta(key, &cond, entry, Some(data), None)
            .await?;
          Ok(entry.into_meta(key.clone()))
        })
        .await
    })
    .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(async {
      let disc = self.discover_quorum(key).await?;
      let Some(best) = disc.best_committed else {
        return Err(ObjErr::NotFound);
      };
      if best.kind == RecordKind::Tombstone {
        if disc.committed_holders.len() < self.quorum() {
          self
            .repair_committed(key, best, &disc.committed_holders, None)
            .await?;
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
      Ok(ObjData {
        meta: best.into_meta(key.clone()),
        data,
      })
    })
    .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(async {
      let disc = self.discover_quorum(key).await?;
      let Some(best) = disc.best_committed else {
        return Err(ObjErr::NotFound);
      };
      if best.kind == RecordKind::Tombstone {
        if disc.committed_holders.len() < self.quorum() {
          self
            .repair_committed(key, best, &disc.committed_holders, None)
            .await?;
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
      let bkey = blob_key(key, best.ver)?;
      race_preferred_batches(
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
        |_, r| {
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
}
