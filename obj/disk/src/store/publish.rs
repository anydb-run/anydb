//! WAL publish, delete, and fence commit paths for `DiskObjStore`.

use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, DeleteMatch, ObjErr, ObjKey, ObjMeta, ObjResult, StreamClass,
  VolErr, VolStore,
};
use anydb_spi_type::Epoch;

use super::{AUTO_CHECKPOINT_OVERLAY_ENTRIES, AUTO_CHECKPOINT_WAL_BYTES, DiskObjStore};
use crate::{
  catalog::{CommitOp, CommitRecord},
  catalog_sync::apply_wal_record_with_prev,
  cfg::SyncPolicy,
  format::pack_meta_flags,
  seg_io::map_vol_err,
  store::wal_acct::rec_acct_key,
};

pub(crate) struct PublishFrameReq<'a> {
  pub(crate) key: &'a ObjKey,
  pub(crate) seg_id: u64,
  pub(crate) frame_off: u64,
  pub(crate) new_end: u64,
  pub(crate) size_byte: u64,
  pub(crate) stored_len: u32,
  pub(crate) etag: u64,
  pub(crate) content_digest: [u8; 16],
  pub(crate) payload_checksum: Checksum,
  pub(crate) epoch: Epoch,
  pub(crate) stored_codec: CodecKind,
  pub(crate) stream_class: StreamClass,
  pub(crate) high_entropy: bool,
  pub(crate) next_lsn: u64,
  pub(crate) next_gen: u64,
  pub(crate) cur_wal_len: u64,
}

/// Returns `true` for fatal volume flush `EIO` errors that require fail-stop invalidation.
pub(crate) fn is_fatal_flush_io(err: &VolErr) -> bool {
  #[cfg(unix)]
  {
    matches!(err, VolErr::Io(io) if io.raw_os_error() == Some(5))
  }
  #[cfg(not(unix))]
  {
    let _ = err;
    false
  }
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) fn handle_vol_flush_err(&self, err: VolErr) -> ObjErr {
    if is_fatal_flush_io(&err) {
      self.sync_group.handle_invalid.set(true);
    }
    map_vol_err(err)
  }

  pub(crate) async fn publish_frame_locked(&self, req: PublishFrameReq<'_>) -> ObjResult<ObjMeta> {
    let staged_active = self.sync_group.staged.borrow().active;
    if staged_active {
      return self.stage_publish_frame_locked(&req);
    }
    if self.cfg.sync_policy != SyncPolicy::Buffered {
      self
        .vol
        .flush()
        .await
        .map_err(|err| self.handle_vol_flush_err(err))?;
    }
    let rec = CommitRecord {
      lsn: req.next_lsn,
      fence: None,
      op: CommitOp::Publish {
        key: req.key.as_str().to_owned(),
        vol_id: req.seg_id + 1,
        offset: req.frame_off,
        size_byte: req.size_byte,
        stored_len: req.stored_len,
        obj_gen: req.next_gen,
        etag: req.etag,
        content_digest: req.content_digest,
        checksum_val: req.payload_checksum.value,
        epoch: req.epoch.0,
        meta_flags: pack_meta_flags(
          req.payload_checksum.alg,
          req.stored_codec,
          req.stream_class,
          req.high_entropy,
        ),
      },
    };
    let new_wal_len = self.append_wal_record_locked(req.cur_wal_len, &rec).await?;
    let prev_lsm_entry = self.prev_lsm_entry_locked(req.key.as_str()).await?;
    let need_checkpoint = {
      self.vol_meta.borrow_mut().active_seg_off = req.new_end;
      let mut state = self.catalog.borrow_mut();
      apply_wal_record_with_prev(&mut state, rec, None, prev_lsm_entry)?;
      state.synced_wal_len = new_wal_len;
      state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
        || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES
    };
    self.invalidate_catalog_page_cache();
    self.maybe_checkpoint_locked(need_checkpoint).await?;

    Ok(ObjMeta {
      key: req.key.clone(),
      size_byte: req.size_byte,
      etag: req.etag,
      checksum: req.payload_checksum,
      epoch: req.epoch,
      version: req.next_gen,
      codec: req.stored_codec,
      high_entropy_hint: req.high_entropy,
      stream_class: req.stream_class,
    })
  }

  async fn maybe_checkpoint_locked(&self, need: bool) -> ObjResult<()> {
    if need {
      if self.sync_group.defer_wal_sync.get() {
        self.sync_group.need_checkpoint.set(true);
      } else {
        Box::pin(self.checkpoint_catalog_locked()).await?;
      }
    }
    Ok(())
  }

  async fn commit_wal_record_locked(
    &self,
    mut rec: CommitRecord,
    update_fence: bool,
  ) -> ObjResult<()> {
    let staged_active = self.sync_group.staged.borrow().active;
    if staged_active {
      rec.lsn = self.sync_group.staged.borrow().next_lsn.saturating_add(1);
      self.stage_record_locked(rec, update_fence)?;
      return Ok(());
    }
    let cur_wal_len = self.catalog.borrow().synced_wal_len;
    let new_wal_len = self.append_wal_record_locked(cur_wal_len, &rec).await?;
    let prev_lsm_entry = match rec_acct_key(&rec) {
      Some(key) => self.prev_lsm_entry_locked(key).await?,
      None => None,
    };
    let need_checkpoint = {
      let mut state = self.catalog.borrow_mut();
      let mut cache = update_fence.then(|| self.fence_cache.borrow_mut());
      apply_wal_record_with_prev(&mut state, rec, cache.as_deref_mut(), prev_lsm_entry)?;
      state.synced_wal_len = new_wal_len;
      state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
        || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES
    };
    self.invalidate_catalog_page_cache();
    self.maybe_checkpoint_locked(need_checkpoint).await
  }

  pub(crate) async fn delete_locked(&self, key: &ObjKey, cond: &DeleteCond) -> ObjResult<bool> {
    if let Some(f) = &cond.fence {
      let cur_fence = self.current_fence_locked(&f.scope);
      if f.epoch < cur_fence {
        return Err(ObjErr::StaleEpoch {
          expected: cur_fence,
          actual: f.epoch,
        });
      }
    }

    let Some(entry) = self.lookup_live_entry_locked(key).await? else {
      return Ok(false);
    };
    if let DeleteMatch::IfVersion(want) = cond.match_cond
      && entry.obj_gen != want
    {
      return Ok(false);
    }

    let rec = CommitRecord {
      lsn: self.catalog.borrow().next_lsn.saturating_add(1),
      fence: None,
      op: CommitOp::Tombstone {
        key: key.as_str().to_owned(),
        epoch: entry.epoch.0,
      },
    };
    self.commit_wal_record_locked(rec, false).await?;
    Ok(true)
  }

  pub(crate) async fn delete_inner(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    self.delete_locked(key, &cond).await
  }

  pub(crate) async fn fence_epoch_locked(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let current = self.current_fence_locked(scope);
    if epoch <= current {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(current.0.saturating_add(1)),
        actual: epoch,
      });
    }
    let rec = CommitRecord {
      lsn: self.catalog.borrow().next_lsn.saturating_add(1),
      fence: Some((scope.to_owned(), epoch.0)),
      op: CommitOp::EpochFence {
        scope: scope.to_owned(),
        epoch: epoch.0,
      },
    };
    self.commit_wal_record_locked(rec, true).await?;
    Ok(epoch)
  }
}
