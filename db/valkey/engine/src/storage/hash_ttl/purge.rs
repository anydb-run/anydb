//! Sidecar scan and lazy purge helpers for expired hash fields.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};

use super::{
  super::{instance_subkey_prefix, prefix_end},
  Batch, Failure, HASH_SUBKEY_TAG, HASH_TTL_SUBKEY_TAG, InstanceHead, Result, TAG_HASH,
  decode_field_expiry, instance_subkey,
};

type ExpiredField = (Vec<u8>, Vec<u8>);
const SCAN_PAGE_SIZE: usize = 256;

impl<'a, K: KvStore> Batch<'a, K> {
  /// Counts live value fields whose sidecar TTL deadline has elapsed (read-only).
  pub(in crate::storage) async fn count_expired_hash_fields(
    &self,
    k: &[u8],
    instance: u128,
  ) -> Result<u64> {
    let prefix = instance_subkey_prefix(k, HASH_TTL_SUBKEY_TAG, instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut expired = 0_u64;
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      let last_scanned = batch.iter().last().map(|(raw_key, _)| raw_key.to_vec());
      for (raw_key, raw_val) in batch.iter() {
        let ts = decode_field_expiry(raw_val)?;
        if ts <= self.now {
          let field = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          let val_key = instance_subkey(k, HASH_SUBKEY_TAG, instance, field);
          if self.txn.get(&val_key, None).await?.is_some() {
            expired = expired.checked_add(1).ok_or(Failure::Storage)?;
          }
        }
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let Some(mut next) = last_scanned else {
            break;
          };
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(expired)
  }

  /// Scans one hash instance's expiry sidecar domain and purges expired fields.
  ///
  /// Returns the number of live field entries deleted and updates or removes
  /// the parent hash header as needed.
  pub(in crate::storage) async fn purge_expired_hash_fields(
    &mut self,
    k: &[u8],
    head: &mut InstanceHead,
  ) -> Result<u64> {
    if !head.has_field_ttl {
      return Ok(0);
    }
    let prefix = instance_subkey_prefix(k, HASH_TTL_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut expired_fields: Vec<ExpiredField> = Vec::new();
    let mut removed = 0_u64;
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      let last_scanned = batch.iter().last().map(|(raw_key, _)| raw_key.to_vec());
      expired_fields.clear();
      for (raw_key, raw_val) in batch.iter() {
        let ts = decode_field_expiry(raw_val)?;
        if ts <= self.now {
          let field = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          expired_fields.push((raw_key.to_vec(), field.to_vec()));
        }
      }
      for (ttl_key, field) in expired_fields.drain(..) {
        let val_key = instance_subkey(k, HASH_SUBKEY_TAG, head.instance, &field);
        if self.txn.get(&val_key, None).await?.is_some() {
          self.delete(val_key)?;
          head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
          removed = removed.checked_add(1).ok_or(Failure::Storage)?;
        }
        self.delete(ttl_key)?;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let Some(mut next) = last_scanned else {
            break;
          };
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    if removed > 0 {
      if head.len == 0 {
        self.delete_main_key(k.to_vec(), head.expiry)?;
      } else {
        self.put_instance_head(k.to_vec(), TAG_HASH, head)?;
      }
    }
    Ok(removed)
  }
}
