//! Retired bucket notification cleanup and bounded key-range delete helpers.

use core::cell::Cell;

use anydb_obj_s3::unregister_bucket_rules;
use anydb_rel_sys::ResourceRow;
use anydb_spi_kv::{CdcSource, KeyRange, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_rel::{RelErr, RelRow, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

use super::{DELETE_BATCH_LIMIT, commit_delete_keys, consume_page_budget, has_page_budget};
use crate::{
  auth::{now_ms, refresh_tenant_state},
  bucket_cfg::CFG_NOTIFICATION,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    BucketNotificationBinding, S3Store, bucket_cfg_key, decode_cfg_exact, notify_route_key,
    push_unique_fence,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

const NOTIFY_CLEANUP_RETRIES: u8 = 31;

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn cleanup_notifications_for_bucket(&self, bucket_id: u64) -> S3Result<()> {
    let kv = self.plane.store();
    let cfg_key = bucket_cfg_key(bucket_id, CFG_NOTIFICATION);
    let Some(raw) = kv.get(&cfg_key, None, None).await? else {
      return Ok(());
    };
    let binding: BucketNotificationBinding = decode_cfg_exact(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt notification binding"))?;
    if !binding.rule_ids.is_empty() {
      let tenant_id = TenantId::new(binding.tenant_id)
        .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "invalid notification tenant"))?;
      let mut retries = NOTIFY_CLEANUP_RETRIES;
      let deleted = loop {
        let mut txn = self
          .plane
          .rel()
          .begin(
            tenant_id,
            DatabaseId::new(0),
            SchemaId::new(0),
            ResourceRow::TABLE,
          )
          .await?;
        let deleted_cnt =
          unregister_bucket_rules(&mut txn, tenant_id, &binding.rule_ids, now_ms()).await?;
        match txn.commit().await {
          Ok(_) => break deleted_cnt,
          Err(RelErr::Kv(err)) if matches!(*err, KvErr::Conflict) && retries > 0 => {
            retries -= 1;
          }
          Err(err) => return Err(err.into()),
        }
      };
      if deleted > 0 {
        if let Err(err) = self.plane.load_tenant(tenant_id).await {
          let err = S3Error::from(err);
          if err.code() != S3ErrCode::NoSuchBucket {
            return Err(err);
          }
        }
        if let Err(err) = refresh_tenant_state(&self.plane, tenant_id).await
          && err.code() != S3ErrCode::NoSuchBucket
        {
          return Err(err);
        }
      }
    }
    let route_key = notify_route_key(&binding.bucket, binding.tenant_id);
    let expected = bucket_id.to_be_bytes();
    let mut fence_li = Vec::with_capacity(2);
    let mut item_li = Vec::with_capacity(2);
    if let Some(current) = kv.get_versioned(&route_key, None, None).await?
      && current.val.as_slice() == expected.as_slice()
    {
      push_unique_fence(kv, &mut fence_li, &route_key)?;
      item_li.push(WriteItem {
        key: route_key,
        op: WriteOp::Delete,
        cond: WriteCond::IfVersion(current.version),
      });
    }
    if let Some(current) = kv.get_versioned(&cfg_key, None, None).await? {
      push_unique_fence(kv, &mut fence_li, &cfg_key)?;
      item_li.push(WriteItem {
        key: cfg_key,
        op: WriteOp::Delete,
        cond: WriteCond::IfVersion(current.version),
      });
    }
    if item_li.is_empty() {
      return Ok(());
    }
    match kv.write_batch(&fence_li, &item_li, None).await {
      Ok(_) | Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }

  /// Conditionally deletes `key` when its live value still equals `expected`.
  pub(crate) async fn delete_key_if_value(&self, key: &[u8], expected: &[u8]) -> S3Result<bool> {
    let kv = self.plane.store();
    let Some(current) = kv.get_versioned(key, None, None).await? else {
      return Ok(false);
    };
    if current.val.as_slice() != expected {
      return Ok(false);
    }
    let fence = kv.shard_fence(key)?;
    let item = WriteItem {
      key: key.to_vec(),
      op: WriteOp::Delete,
      cond: WriteCond::IfVersion(current.version),
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => Ok(true),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(false),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn delete_range_in_batches_with_stop<SFn: Fn() -> bool>(
    &self,
    (start, end): (Vec<u8>, Vec<u8>),
    should_stop: &SFn,
    rem_pages: &Cell<Option<usize>>,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    loop {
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
      let keys = pairs.into_iter().map(|pair| pair.key).collect();
      commit_delete_keys(kv, keys).await?;
      if batch_len < DELETE_BATCH_LIMIT {
        return Ok(true);
      }
    }
  }
}
