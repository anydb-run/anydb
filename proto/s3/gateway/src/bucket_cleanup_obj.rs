//! Object Lock pre-flight verification and bounded KV/blob draining for retired S3 buckets.

use core::cell::Cell;

use anydb_base::hio_ctrl::cas_backoff_wait_ns;
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord, Placement,
  key::{ObjKey as S3MetaKey, bucket_object_range, decode_obj_key},
};
use anydb_spi_kv::{CdcSource, KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use crate::{
  auth::now_ms,
  bucket_cleanup::{DELETE_BATCH_LIMIT, consume_page_budget, has_page_budget},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    FenceSet, ObjStatDelta, ObjectExtraMeta, ObjectVersionMeta, OrphanBlob, PartManifest, S3Store,
    WriteIntentRecord, WriteIntentState, WriteIntentTarget, decode_row_exact,
    object_version_bucket_range, object_version_range, version_meta_bucket_range, write_intent_key,
  },
  multipart_copy::coord_from_obj_key,
  object_version::enforce_delete_lock,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

const RETIRE_TXN_CONFLICT_RETRIES: u8 = 8;

type OrphanBlobItem = (OrphanBlob, Option<Vec<u8>>);
type CleanupPrepResult = S3Result<Option<(FenceSet, Vec<OrphanBlobItem>, ObjStatDelta)>>;

#[derive(Debug, Clone, Copy)]
enum LockScanKind {
  ObjectCurrent,
  VersionMeta,
}

#[derive(Debug, Clone)]
pub(crate) enum RetiredLockStage {
  ObjectCurrent(Vec<u8>),
  VersionMeta(Vec<u8>),
  Verified,
}

/// Resumable Object Lock scan state for the retired bucket currently being swept.
#[derive(Debug, Clone)]
pub(crate) struct RetiredLockCheck {
  bucket_id: u64,
  stage: RetiredLockStage,
}

struct LockScanSpec<'a, SFn> {
  end: Vec<u8>,
  should_stop: &'a SFn,
  rem_pages: &'a Cell<Option<usize>>,
  kind: LockScanKind,
  now: u64,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  async fn scan_lock_range<SFn: Fn() -> bool>(
    &self,
    mut start: Vec<u8>,
    spec: LockScanSpec<'_, SFn>,
  ) -> S3Result<Option<Vec<u8>>> {
    let LockScanSpec {
      end,
      should_stop,
      rem_pages,
      kind,
      now,
    } = spec;
    let kv = self.plane.store();
    while start < end {
      if should_stop() || !has_page_budget(rem_pages) {
        return Ok(Some(start));
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), DELETE_BATCH_LIMIT),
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
        last_key = pair.key;
        match kind {
          LockScanKind::ObjectCurrent => {
            let cur: ObjectCurrentRecord = decode_row_exact(&pair.val)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
            if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) == 0 {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "ObjectCurrentRecord missing inline ObjectExtraMeta flag",
              ));
            }
            let ex: ObjectExtraMeta = decode_row_exact(&cur.http_meta_raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?;
            enforce_delete_lock(false, Some(&ex), now)?;
          }
          LockScanKind::VersionMeta => {
            let vm: ObjectVersionMeta = decode_row_exact(&pair.val)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
            if !vm.is_delete_marker() {
              enforce_delete_lock(false, vm.extra.as_ref(), now)?;
            }
          }
        }
      }
      if batch_len < DELETE_BATCH_LIMIT {
        break;
      }
      last_key.push(0);
      start = last_key;
    }
    Ok(None)
  }

  /// Verifies that no live object or version in `bucket_id` holds an active
  /// Legal Hold or unexpired Retention before any retired-bucket deletion begins.
  pub(crate) async fn verify_retired_bucket_unlocked<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    let now = now_ms();
    let (cur_base, cur_end) = bucket_object_range(bucket_id);
    let (vm_base, vm_end) = version_meta_bucket_range(bucket_id);
    let mut stage = {
      let guard = self.retired_lock_state.borrow();
      match guard.as_ref() {
        Some(state) if state.bucket_id == bucket_id => state.stage.clone(),
        _ => RetiredLockStage::ObjectCurrent(cur_base),
      }
    };
    if let RetiredLockStage::ObjectCurrent(start) = stage {
      if let Some(next) = self
        .scan_lock_range(
          start,
          LockScanSpec {
            end: cur_end,
            should_stop,
            rem_pages,
            kind: LockScanKind::ObjectCurrent,
            now,
          },
        )
        .await?
      {
        *self.retired_lock_state.borrow_mut() = Some(RetiredLockCheck {
          bucket_id,
          stage: RetiredLockStage::ObjectCurrent(next),
        });
        return Ok(false);
      }
      stage = RetiredLockStage::VersionMeta(vm_base);
    }
    let vm_start = match stage {
      RetiredLockStage::Verified => return Ok(true),
      RetiredLockStage::ObjectCurrent(_) => {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "unexpected retired lock stage",
        ));
      }
      RetiredLockStage::VersionMeta(start) => start,
    };
    if let Some(next) = self
      .scan_lock_range(
        vm_start,
        LockScanSpec {
          end: vm_end,
          should_stop,
          rem_pages,
          kind: LockScanKind::VersionMeta,
          now,
        },
      )
      .await?
    {
      *self.retired_lock_state.borrow_mut() = Some(RetiredLockCheck {
        bucket_id,
        stage: RetiredLockStage::VersionMeta(next),
      });
      return Ok(false);
    }
    *self.retired_lock_state.borrow_mut() = Some(RetiredLockCheck {
      bucket_id,
      stage: RetiredLockStage::Verified,
    });
    Ok(true)
  }

  /// Drains `ObjectCurrent` (`0x10`) and `ObjectVersion` (`0x11`) rows along with
  /// any `ObjStore` blobs whose `BlobEntry` reference count drops to zero.
  pub(crate) async fn drain_retired_bucket_objects<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    Ok(
      self
        .drain_object_records_with_stop(
          bucket_id,
          bucket_object_range(bucket_id),
          false,
          should_stop,
          rem_pages,
        )
        .await?
        && self
          .drain_object_records_with_stop(
            bucket_id,
            object_version_bucket_range(bucket_id),
            true,
            should_stop,
            rem_pages,
          )
          .await?,
    )
  }

  async fn drain_object_records_with_stop<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    (mut start, end): (Vec<u8>, Vec<u8>),
    is_version: bool,
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let mut retries = 0u8;
    while start < end {
      if should_stop() || !has_page_budget(rem_pages) {
        return Ok(false);
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), DELETE_BATCH_LIMIT),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if pairs.is_empty() {
        return Ok(true);
      }
      let batch_len = pairs.len();
      let last_key = pairs.last().map(|p| p.key.clone()).unwrap_or_default();
      let mut txn = kv.begin(None).await?;
      let intent_ts = now_ms();
      let prep: CleanupPrepResult = async {
        let mut fence_li = FenceSet::new();
        let mut orphan_li = Vec::new();
        let mut stat_delta = ObjStatDelta::default();
        for pair in &pairs {
          if should_stop() {
            return Ok(None);
          }
          let (blob_ref, manifest_opt, ctx_key, ctx_seq) = if is_version {
            let ver: ObjectVersionRecord = decode_row_exact(&pair.val)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord"))?;
            let (key, seq) = match decode_obj_key(&pair.key) {
              Ok(S3MetaKey::ObjectVersion { key, seq, .. }) => (key, seq),
              _ => {
                return Err(S3Error::new(
                  S3ErrCode::InternalError,
                  "corrupt ObjectVersion key",
                ));
              }
            };
            let manifest_opt = (ver.blob_ref.is_none()
              && ver.placement == Placement::Strip
              && !ver.http_meta_raw.is_empty())
            .then(|| decode_row_exact::<PartManifest>(&ver.http_meta_raw))
            .transpose()
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PartManifest"))?;
            (ver.blob_ref, manifest_opt, key, seq)
          } else {
            let cur: ObjectCurrentRecord = decode_row_exact(&pair.val)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
            let cur_manifest = if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0
              && cur.blob_ref.is_none()
              && cur.placement == Placement::Strip
            {
              decode_row_exact::<ObjectExtraMeta>(&cur.http_meta_raw)
                .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?
                .part_manifest()
                .cloned()
            } else {
              None
            };
            if cur.blob_ref.is_some() || cur_manifest.is_some() {
              let S3MetaKey::ObjectCurrent { key: obj_key, .. } = decode_obj_key(&pair.key)
                .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrent key"))?
              else {
                return Err(S3Error::new(
                  S3ErrCode::InternalError,
                  "unexpected key subdomain in bucket_object_range",
                ));
              };
              let (vs, ve) = object_version_range(bucket_id, &obj_key);
              if txn
                .scan(&KeyRange::forward(vs, ve, 1), None)
                .await?
                .is_empty()
              {
                (cur.blob_ref, cur_manifest, obj_key, cur.version_seq)
              } else {
                (None, None, String::new(), 0)
              }
            } else {
              (None, None, String::new(), 0)
            }
          };
          let version_ctx = (!ctx_key.is_empty()).then_some((bucket_id, ctx_key.as_str(), ctx_seq));
          let (orphans, dec_delta) = self
            .dec_object_blobs_in_txn(
              &mut txn,
              &mut fence_li,
              blob_ref.as_ref(),
              manifest_opt.as_ref(),
              version_ctx,
            )
            .await?;
          stat_delta.merge(dec_delta);
          for blob in orphans {
            let ikey = if let Some(coord) = coord_from_obj_key(blob.obj_key()) {
              let ikey = write_intent_key(&coord);
              let rec = WriteIntentRecord {
                coord,
                state: WriteIntentState::Revoked,
                target: WriteIntentTarget::RetiredBlob,
                writer_id: self.writer_id,
                paired_key: Vec::new(),
                ref_key: Vec::new(),
                created_ms: intent_ts,
              };
              fence_li.push(kv, &ikey)?;
              txn.put(ikey.clone(), icode::encode(&rec))?;
              Some(ikey)
            } else {
              None
            };
            orphan_li.push((blob, ikey));
          }
          fence_li.push(kv, &pair.key)?;
          txn.delete(pair.key.clone())?;
        }
        Ok(Some((fence_li, orphan_li, stat_delta)))
      }
      .await;
      let Some((fence_li, orphan_li, stat_delta)) = (match prep {
        Ok(v) => v,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      // Commit KV metadata deletions and revoked write-intent tombstones before issuing remote
      // ObjStore deletes so no transaction holds locks across ObjStore network IO.
      match txn.commit(fence_li.as_slice(), None).await {
        Ok(_) => {
          retries = 0;
          self.apply_obj_stat_delta(stat_delta).await;
          self.delete_retired_orphans(orphan_li).await?;
          if batch_len < DELETE_BATCH_LIMIT {
            return Ok(true);
          }
          let mut next = last_key;
          next.push(0);
          start = next;
        }
        Err(KvErr::Conflict) if retries < RETIRE_TXN_CONFLICT_RETRIES => {
          retries += 1;
          let _ = cas_backoff_wait_ns(u32::from(retries), None).await;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Ok(true)
  }
}
