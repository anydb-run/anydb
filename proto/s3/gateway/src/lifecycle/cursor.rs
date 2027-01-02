//! Persisted lifecycle sweep cursor enabling resumable cross-round scans.

use anydb_obj_s3::key::{
  OBJ_BUCKET_CFG, OBJ_LIFECYCLE_CURSOR, OBJ_PREFIX, bucket_cfg_key, version_list_bucket_range,
};
use anydb_spi_kv::{CdcSource, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use icode::{Decode, Encode};

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta::{S3Store, decode_cfg_exact, push_unique_fence},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Explicit stage of a bucket lifecycle scan persisted in the cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub(super) enum LifecycleScanStage {
  /// No bucket scan is in progress; bucket config scanning continues after `last_bucket_id`.
  #[default]
  Bucket = 0,
  /// Multipart upload scan is in progress; resume after `last_upload_key`.
  Upload = 1,
  /// Version-list scan is in progress; resume after `last_version_list_key`.
  Version = 2,
}

/// Persisted lifecycle sweep resume point shared across bounded rounds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Encode, Decode)]
pub(super) struct LifecycleScanCursor {
  /// Last completed bucket id, or the bucket owning the active stage keys.
  pub(super) last_bucket_id: u64,
  /// Last processed version-list key while `stage` is `Version`.
  pub(super) last_version_list_key: Vec<u8>,
  /// Last completed multipart upload key while `stage` is `Upload`.
  pub(super) last_upload_key: Vec<u8>,
  /// Explicit scan stage so upload pauses never masquerade as version progress.
  pub(super) stage: LifecycleScanStage,
}

fn lifecycle_cursor_key() -> Vec<u8> {
  vec![OBJ_PREFIX, OBJ_LIFECYCLE_CURSOR]
}

/// Lower bound of the version-list key range for one bucket.
pub(super) fn version_list_start(bucket_id: u64) -> Vec<u8> {
  version_list_bucket_range(bucket_id).0
}

impl LifecycleScanCursor {
  /// First bucket-config scan key after the last completed bucket, or `None` at `u64::MAX`.
  pub(super) fn bucket_cfg_start(&self) -> Option<Vec<u8>> {
    if self.last_bucket_id == 0 {
      Some(vec![OBJ_PREFIX, OBJ_BUCKET_CFG])
    } else {
      self
        .last_bucket_id
        .checked_add(1)
        .map(|next| bucket_cfg_key(next, 0))
    }
  }

  /// Whether a bucket scan stage is still pending resumption.
  pub(super) fn is_paused(&self) -> bool {
    self.stage != LifecycleScanStage::Bucket
  }

  /// Records a paused multipart upload scan at the last completed upload key.
  pub(super) fn pause_upload(&mut self, bucket_id: u64, last_upload_key: Vec<u8>) {
    self.last_bucket_id = bucket_id;
    self.last_upload_key = last_upload_key;
    self.last_version_list_key.clear();
    self.stage = LifecycleScanStage::Upload;
  }

  /// Marks the upload stage finished so the same bucket continues with version scanning.
  pub(super) fn enter_version_stage(&mut self, bucket_id: u64) {
    self.last_bucket_id = bucket_id;
    self.last_upload_key.clear();
    self.last_version_list_key.clear();
    self.stage = LifecycleScanStage::Version;
  }

  /// Records a paused version-list scan at the last processed version-list key.
  pub(super) fn pause_version(&mut self, bucket_id: u64, last_key: Vec<u8>) {
    self.last_bucket_id = bucket_id;
    self.last_upload_key.clear();
    self.last_version_list_key = last_key;
    self.stage = LifecycleScanStage::Version;
  }

  /// Records a completed bucket scan so later rounds advance past it.
  pub(super) fn finish_bucket(&mut self, bucket_id: u64) {
    self.last_bucket_id = bucket_id;
    self.last_upload_key.clear();
    self.last_version_list_key.clear();
    self.stage = LifecycleScanStage::Bucket;
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn load_lifecycle_cursor(&self) -> S3Result<LifecycleScanCursor> {
    let kv = self.plane.store();
    let Some(raw) = kv.get(&lifecycle_cursor_key(), None, None).await? else {
      return Ok(LifecycleScanCursor::default());
    };
    let cursor = decode_cfg_exact::<LifecycleScanCursor>(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt lifecycle sweep cursor"))?;
    let valid_stage = match cursor.stage {
      LifecycleScanStage::Bucket => {
        cursor.last_upload_key.is_empty() && cursor.last_version_list_key.is_empty()
      }
      LifecycleScanStage::Upload => cursor.last_version_list_key.is_empty(),
      LifecycleScanStage::Version => cursor.last_upload_key.is_empty(),
    };
    if !valid_stage {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "corrupt lifecycle sweep cursor stage state",
      ));
    }
    Ok(cursor)
  }

  pub(super) async fn save_lifecycle_cursor(&self, cursor: &LifecycleScanCursor) -> S3Result<()> {
    let kv = self.plane.store();
    let key = lifecycle_cursor_key();
    let mut fence_li = Vec::with_capacity(1);
    push_unique_fence(kv, &mut fence_li, &key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(cursor)),
      cond: WriteCond::None,
    };
    kv.write_batch(&fence_li, &[item], None).await?;
    Ok(())
  }
}
