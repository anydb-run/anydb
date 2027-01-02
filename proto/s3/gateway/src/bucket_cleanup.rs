//! Bounded, cooperatively cancellable post-commit cleanup and retired-bucket sweeping for `S3Store`.

mod helpers;

use core::{
  cell::{Cell, RefCell},
  fmt::Arguments,
  future::Future,
};

use anydb_obj_s3::key::{
  cleanup_bucket_all_range, cleanup_bucket_key, cleanup_upload_all_range,
  cleanup_upload_bucket_range, decode_cleanup_bucket_key, decode_cleanup_upload_key,
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvPair, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjStore, ObjStreamStore};

pub(crate) use crate::bucket_cleanup_obj::RetiredLockCheck;
use crate::{
  bucket_cfg::{CFG_CORS_ROUTE, CFG_NOTIFICATION},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    MultipartPartRecord, S3Store, blob_entry_key, bucket_cfg_key, bucket_cfg_range,
    bucket_lifecycle_lock_key, cors_route_key, decode_cfg_exact, mp_part_bucket_range,
    mp_part_range, mp_upload_bucket_range, mp_upload_index_bucket_range, push_unique_fence,
    quota_lease_bucket_range, version_list_bucket_range, version_meta_bucket_range,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

pub(crate) const DELETE_BATCH_LIMIT: usize = 256;
const SWEEP_MAX_PAGES_PER_ROUND: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetiredBucketSweep {
  Drained,
  Paused,
  SkippedLocked,
}

pub(crate) const fn has_page_budget(rem_pages: &Cell<Option<usize>>) -> bool {
  match rem_pages.get() {
    Some(lim) => lim > 0,
    None => true,
  }
}

pub(crate) fn consume_page_budget(rem_pages: &Cell<Option<usize>>) {
  if let Some(lim) = rem_pages.get() {
    rem_pages.set(Some(lim.saturating_sub(1)));
  }
}

pub(super) async fn commit_delete_keys<B: KvStore>(kv: &B, keys: Vec<Vec<u8>>) -> S3Result<()> {
  let mut txn = kv.begin(None).await?;
  let mut fence_li = Vec::new();
  for key in keys {
    push_unique_fence(kv, &mut fence_li, &key)?;
    txn.delete(key)?;
  }
  txn.commit(&fence_li, None).await?;
  Ok(())
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn delete_cleanup_marker(&self, key: &[u8]) -> S3Result<()> {
    commit_delete_keys(self.plane.store(), vec![key.to_vec()]).await
  }

  fn cursor_start(&self, idx: usize, base: Vec<u8>, end: &[u8]) -> Vec<u8> {
    match &self.sweep_cursors.borrow()[idx] {
      Some(saved) if saved > &base && saved.as_slice() < end => saved.clone(),
      _ => base,
    }
  }

  fn save_cursor(&self, idx: usize, next: Option<Vec<u8>>) {
    self.sweep_cursors.borrow_mut()[idx] = next;
  }

  async fn paginate_cleanup_pages<F, Fut, SFn>(
    &self,
    (mut start, end): (Vec<u8>, Vec<u8>),
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
    cursor_idx: Option<usize>,
    mut on_pair: F,
  ) -> S3Result<()>
  where
    F: FnMut(KvPair) -> Fut,
    Fut: Future<Output = S3Result<bool>>,
    SFn: Fn() -> bool,
  {
    let kv = self.plane.store();
    let set_cur = |next: Option<Vec<u8>>| {
      if let Some(idx) = cursor_idx {
        self.save_cursor(idx, next);
      }
    };
    while start < end {
      set_cur(Some(start.clone()));
      if should_stop() || !has_page_budget(rem_pages) {
        return Ok(());
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start, end.clone(), DELETE_BATCH_LIMIT),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if pairs.is_empty() {
        break;
      }
      let batch_len = pairs.len();
      let mut last_key = Vec::new();
      for pair in pairs {
        if should_stop() || !has_page_budget(rem_pages) {
          set_cur(Some(pair.key));
          return Ok(());
        }
        last_key = pair.key.clone();
        if !on_pair(pair).await? {
          set_cur(Some(last_key));
          return Ok(());
        }
      }
      if batch_len < DELETE_BATCH_LIMIT {
        break;
      }
      last_key.push(0);
      start = last_key;
    }
    set_cur(None);
    Ok(())
  }

  async fn finish_upload_cleanup<SFn: Fn() -> bool>(
    &self,
    key: &[u8],
    bid: u64,
    uid: u64,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    if !self
      .drain_parts(bid, Some(uid), should_stop, rem_pages)
      .await?
    {
      return Ok(false);
    }
    self.delete_cleanup_marker(key).await?;
    Ok(true)
  }

  pub(crate) async fn clean_bucket_cfg_pairs<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    cfg_pairs: Vec<KvPair>,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    if cfg_pairs.is_empty() {
      return Ok(true);
    }
    let full_page = cfg_pairs.len() >= DELETE_BATCH_LIMIT;
    let cors_key = bucket_cfg_key(bucket_id, CFG_CORS_ROUTE);
    let notify_key = bucket_cfg_key(bucket_id, CFG_NOTIFICATION);
    let (mut saw_cors, mut saw_notify) = (false, false);
    let mut del_keys = Vec::with_capacity(cfg_pairs.len());
    for pair in cfg_pairs {
      if pair.key == cors_key {
        saw_cors = true;
        self.cleanup_cors_route_raw(&pair.val, bucket_id).await?;
      }
      if pair.key == notify_key {
        saw_notify = true;
        self.cleanup_notifications_for_bucket(bucket_id).await?;
      } else {
        del_keys.push(pair.key);
      }
    }
    if full_page {
      if !saw_cors {
        self.cleanup_cors_route_for_bucket(bucket_id).await?;
      }
      if !saw_notify {
        self.cleanup_notifications_for_bucket(bucket_id).await?;
      }
      return self
        .delete_range_in_batches_with_stop(bucket_cfg_range(bucket_id), should_stop, rem_pages)
        .await;
    }
    if !del_keys.is_empty() {
      commit_delete_keys(self.plane.store(), del_keys).await?;
    }
    Ok(true)
  }

  async fn cleanup_retired_bucket_with_policy<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
    skip_locked: bool,
  ) -> S3Result<RetiredBucketSweep> {
    match self
      .cleanup_retired_bucket_inner(bucket_id, should_stop, rem_pages, skip_locked)
      .await
    {
      Ok(RetiredBucketSweep::Drained) => {
        *self.retired_lock_state.borrow_mut() = None;
        Ok(RetiredBucketSweep::Drained)
      }
      Ok(RetiredBucketSweep::Paused) => Ok(RetiredBucketSweep::Paused),
      Ok(RetiredBucketSweep::SkippedLocked) => {
        *self.retired_lock_state.borrow_mut() = None;
        Ok(RetiredBucketSweep::SkippedLocked)
      }
      Err(err) => {
        *self.retired_lock_state.borrow_mut() = None;
        Err(err)
      }
    }
  }

  async fn cleanup_retired_bucket_inner<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
    skip_locked: bool,
  ) -> S3Result<RetiredBucketSweep> {
    if should_stop() || !has_page_budget(rem_pages) {
      return Ok(RetiredBucketSweep::Paused);
    }
    // Fail closed on any active Legal Hold or unexpired Retention before
    // removing bucket configurations, live object rows, or ObjStore blobs.
    match self
      .verify_retired_bucket_unlocked(bucket_id, should_stop, rem_pages)
      .await
    {
      Ok(true) => {}
      Ok(false) => return Ok(RetiredBucketSweep::Paused),
      Err(err) if skip_locked && err.code() == S3ErrCode::AccessDenied => {
        return Ok(RetiredBucketSweep::SkippedLocked);
      }
      Err(err) => return Err(err),
    }
    if should_stop() || !has_page_budget(rem_pages) {
      return Ok(RetiredBucketSweep::Paused);
    }
    let (cfg_s, cfg_e) = bucket_cfg_range(bucket_id);
    let cfg_pairs = self
      .plane
      .store()
      .scan(
        &KeyRange::forward(cfg_s, cfg_e, DELETE_BATCH_LIMIT),
        None,
        None,
      )
      .await?;
    consume_page_budget(rem_pages);
    if !self
      .clean_bucket_cfg_pairs(bucket_id, cfg_pairs, should_stop, rem_pages)
      .await?
    {
      return Ok(RetiredBucketSweep::Paused);
    }
    // UploadPart and UploadPartCopy rewrite the header with IfPresent.
    // Close every upload before draining the bucket prefix. The bucket
    // marker remains sufficient to resume after any interrupted page.
    if !self
      .delete_range_in_batches_with_stop(mp_upload_bucket_range(bucket_id), should_stop, rem_pages)
      .await?
      || !self
        .drain_parts(bucket_id, None, should_stop, rem_pages)
        .await?
      || !self
        .drain_retired_bucket_objects(bucket_id, should_stop, rem_pages)
        .await?
    {
      return Ok(RetiredBucketSweep::Paused);
    }
    for range in [
      version_meta_bucket_range(bucket_id),
      version_list_bucket_range(bucket_id),
      mp_upload_index_bucket_range(bucket_id),
      quota_lease_bucket_range(bucket_id),
      cleanup_upload_bucket_range(bucket_id),
    ] {
      if !self
        .delete_range_in_batches_with_stop(range, should_stop, rem_pages)
        .await?
      {
        return Ok(RetiredBucketSweep::Paused);
      }
    }
    if should_stop() {
      return Ok(RetiredBucketSweep::Paused);
    }
    self
      .delete_cleanup_marker(&cleanup_bucket_key(bucket_id))
      .await?;
    Ok(RetiredBucketSweep::Drained)
  }

  async fn try_sweep_retired_bucket<SFn: Fn() -> bool>(
    &self,
    bid: u64,
    should_stop: &SFn,
    bkt_rem: &Cell<Option<usize>>,
  ) -> S3Result<RetiredBucketSweep> {
    let kv = self.plane.store();
    let lock_key = bucket_lifecycle_lock_key(bid);
    let mut lock_txn = kv.begin(None).await?;
    if let Err(err) = lock_txn
      .lock_keys(
        &[lock_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
    {
      if let Err(rb_err) = lock_txn.rollback().await {
        log::warn!("s3 retired bucket lock rollback failed: {rb_err}");
      }
      if err == KvErr::KeyLocked {
        return Ok(RetiredBucketSweep::SkippedLocked);
      }
      return Err(err.into());
    }
    let res = match kv.get(&cleanup_bucket_key(bid), None, None).await {
      Ok(Some(_)) => {
        self
          .cleanup_retired_bucket_with_policy(bid, should_stop, bkt_rem, true)
          .await
      }
      Ok(None) => Ok(RetiredBucketSweep::SkippedLocked),
      Err(err) => Err(err.into()),
    };
    if let Err(rb_err) = lock_txn.rollback().await {
      log::warn!("s3 retired bucket lock rollback failed: {rb_err}");
    }
    res
  }

  /// Re-runs idempotent post-commit part and retired-bucket cleanups recorded in KV markers.
  pub async fn sweep_pending_cleanups(&self, bucket_id: Option<u64>) -> S3Result<usize> {
    self
      .sweep_pending_cleanups_with_stop(bucket_id, &|| false)
      .await
  }

  /// Runs bounded, cooperatively cancellable post-commit part and retired-bucket cleanups.
  pub(crate) async fn sweep_pending_cleanups_with_stop<SFn: Fn() -> bool>(
    &self,
    bucket_id: Option<u64>,
    should_stop: &SFn,
  ) -> S3Result<usize> {
    let kv = self.plane.store();
    let swept = Cell::new(0usize);
    let first_err: RefCell<Option<S3Error>> = RefCell::new(None);
    let record_err = |ctx: Arguments<'_>, err: S3Error| {
      log::warn!("s3 {ctx}: {}", err.message());
      let mut slot = first_err.borrow_mut();
      if slot.is_none() {
        *slot = Some(err);
      }
    };
    let discard_corrupt = |kind: &'static str, key: Vec<u8>| {
      log::warn!(
        "s3 discarding corrupt {kind} cleanup marker: key_len={}",
        key.len()
      );
      let record_err = &record_err;
      async move {
        if let Err(err) = self.delete_cleanup_marker(&key).await {
          record_err(
            format_args!("failed to discard corrupt {kind} cleanup marker"),
            err,
          );
        }
      }
    };

    let up_rem = Cell::new(Some(SWEEP_MAX_PAGES_PER_ROUND));
    let (up_start, up_end) = match bucket_id {
      Some(bid) => cleanup_upload_bucket_range(bid),
      None => cleanup_upload_all_range(),
    };
    let eff_up_start = if bucket_id.is_none() {
      self.cursor_start(0, up_start, &up_end)
    } else {
      up_start
    };
    let up_cursor = bucket_id.is_none().then_some(0);
    self
      .paginate_cleanup_pages(
        (eff_up_start, up_end),
        should_stop,
        &up_rem,
        up_cursor,
        |pair| {
          let swept = &swept;
          let record_err = &record_err;
          let discard_corrupt = &discard_corrupt;
          let up_rem = &up_rem;
          async move {
            match decode_cleanup_upload_key(&pair.key) {
              Some((bid, uid)) => {
                match self
                  .finish_upload_cleanup(&pair.key, bid, uid, should_stop, up_rem)
                  .await
                {
                  Ok(false) => return Ok(false),
                  Ok(true) => swept.set(swept.get() + 1),
                  Err(err) => record_err(
                    format_args!("sweep upload cleanup failed for bucket={bid} upload={uid}"),
                    err,
                  ),
                }
              }
              None => discard_corrupt("upload", pair.key).await,
            }
            Ok(true)
          }
        },
      )
      .await?;

    if !should_stop() {
      let bkt_rem = Cell::new(Some(SWEEP_MAX_PAGES_PER_ROUND));
      match bucket_id {
        Some(bid) => {
          if kv
            .get(&cleanup_bucket_key(bid), None, None)
            .await?
            .is_some()
          {
            match self
              .cleanup_retired_bucket_with_policy(bid, should_stop, &bkt_rem, false)
              .await
            {
              Ok(RetiredBucketSweep::Drained) => swept.set(swept.get() + 1),
              Ok(RetiredBucketSweep::Paused | RetiredBucketSweep::SkippedLocked) => {}
              Err(err) => record_err(
                format_args!("sweep retired bucket cleanup failed for bucket={bid}"),
                err,
              ),
            }
          }
        }
        None => {
          let (bkt_start, bkt_end) = cleanup_bucket_all_range();
          let eff_bkt_start = self.cursor_start(1, bkt_start, &bkt_end);
          self
            .paginate_cleanup_pages(
              (eff_bkt_start, bkt_end),
              should_stop,
              &bkt_rem,
              Some(1),
              |pair| {
                let swept = &swept;
                let record_err = &record_err;
                let discard_corrupt = &discard_corrupt;
                let bkt_rem = &bkt_rem;
                async move {
                  match decode_cleanup_bucket_key(&pair.key) {
                    Some(bid) => match self
                      .try_sweep_retired_bucket(bid, should_stop, bkt_rem)
                      .await
                    {
                      Ok(RetiredBucketSweep::Drained) => swept.set(swept.get() + 1),
                      Ok(RetiredBucketSweep::Paused) => {
                        return Ok(!should_stop() && has_page_budget(bkt_rem));
                      }
                      Ok(RetiredBucketSweep::SkippedLocked) => {}
                      Err(err) => record_err(
                        format_args!("sweep retired bucket cleanup failed for bucket={bid}"),
                        err,
                      ),
                    },
                    None => discard_corrupt("bucket", pair.key).await,
                  }
                  Ok(true)
                }
              },
            )
            .await?;
        }
      }
    }

    if bucket_id.is_none() && !should_stop() {
      match self.sweep_write_intents_with_stop(should_stop).await {
        Ok(n) => swept.set(swept.get() + n),
        Err(err) => record_err(format_args!("sweep write intents failed"), err),
      }
    }

    let done = swept.get();
    if !should_stop()
      && let Some(err) = first_err.into_inner()
    {
      return Err(err);
    }
    Ok(done)
  }

  pub(crate) async fn drain_multipart_parts_in_batches(
    &self,
    bucket_id: u64,
    upload_id: u64,
  ) -> S3Result<()> {
    if !self
      .drain_parts(bucket_id, Some(upload_id), &|| false, &Cell::new(None))
      .await?
    {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "multipart part drain interrupted unexpectedly",
      ));
    }
    Ok(())
  }

  pub(crate) async fn drain_parts<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    upload_id: Option<u64>,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    let (ps, pe) = match upload_id {
      Some(uid) => mp_part_range(bucket_id, uid),
      None => mp_part_bucket_range(bucket_id),
    };
    let kv = self.plane.store();
    loop {
      if should_stop() || !has_page_budget(rem_pages) {
        return Ok(false);
      }
      let parts = kv
        .scan(
          &KeyRange::forward(ps.clone(), pe.clone(), DELETE_BATCH_LIMIT),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if parts.is_empty() {
        return Ok(true);
      }
      let batch_len = parts.len();
      // Collect part metadata first and preserve any part blobs already adopted by a PartManifest.
      let mut del_keys = Vec::with_capacity(batch_len);
      let mut delete_candidates = Vec::new();
      let mut bkeys = Vec::new();
      for p in parts {
        if should_stop() {
          return Ok(false);
        }
        let Ok(part) = decode_cfg_exact::<MultipartPartRecord>(&p.val) else {
          log::warn!(
            "s3 discarding corrupt multipart part record: key={:?}",
            p.key
          );
          del_keys.push(p.key);
          continue;
        };
        part.check_scope(bucket_id, upload_id.map(|uid| (uid, p.key.as_slice())))?;
        if let Some(coord) = part.blob_coord {
          bkeys.push(blob_entry_key(coord.ver));
          delete_candidates.push(coord);
        }
        del_keys.push(p.key);
      }
      if !delete_candidates.is_empty() {
        let key_refs: Vec<&[u8]> = bkeys.iter().map(Vec::as_slice).collect();
        let entries = kv.batch_get(&key_refs, None, None).await?;
        for (coord, entry_opt) in delete_candidates.into_iter().zip(entries) {
          if should_stop() {
            return Ok(false);
          }
          if entry_opt.is_none() {
            let key = coord.to_obj_key()?;
            if let Err(err) = self.obj.delete(&key, DeleteCond::any()).await
              && !matches!(err, ObjErr::NotFound)
            {
              return Err(err.into());
            }
          }
        }
      }
      if should_stop() {
        return Ok(false);
      }
      commit_delete_keys(kv, del_keys).await?;
      if batch_len < DELETE_BATCH_LIMIT {
        return Ok(true);
      }
    }
  }

  async fn cleanup_cors_route_raw(&self, raw: &[u8], bucket_id: u64) -> S3Result<()> {
    let kv = self.plane.store();
    let (tid, bucket_name) = decode_cfg_exact::<(u64, String)>(raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt CORS reverse route"))?;
    // The route is keyed by name, which a replacement may already own.
    let key = cors_route_key(&bucket_name, tid);
    if let Some(current) = kv.get_versioned(&key, None, None).await?
      && current.val == bucket_id.to_be_bytes()
    {
      let fence = kv.shard_fence(&key)?;
      let delete = WriteItem {
        key,
        op: WriteOp::Delete,
        cond: WriteCond::IfVersion(current.version),
      };
      kv.write_batch(&[fence], &[delete], None).await?;
    }
    Ok(())
  }

  async fn cleanup_cors_route_for_bucket(&self, bucket_id: u64) -> S3Result<()> {
    let cfg_key = bucket_cfg_key(bucket_id, CFG_CORS_ROUTE);
    if let Some(raw) = self.plane.store().get(&cfg_key, None, None).await? {
      self.cleanup_cors_route_raw(&raw, bucket_id).await?;
    }
    Ok(())
  }
}
