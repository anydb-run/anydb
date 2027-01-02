//! Packed needle reference maintenance and blob-ref accounting inside KV transactions.

use anydb_obj_s3::{
  BlobRef, ObjectCurrentRecord, PackCatalogRecord,
  key::{CLEANUP_KIND_PACK_REL, OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_key},
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvPair, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use super::{AbortRestoreGuard, PackBatchState, PackRefWrite, internal};
use crate::{
  epoch_alloc::jitter_backoff_sleep,
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err},
  keys::{pack_obj_key, pack_obj_ref_key},
  meta::{
    BlobEntry, FenceSink, ObjStatDelta, ObjectExtraMeta, OrphanBlob, PartManifest, S3Store,
    blob_entry_key, decode_cfg_exact, push_unique_fence,
  },
  pack_ops::next_scan_cursor,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

const REL_PREFIX: [u8; 3] = [OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_REL];
const REL_END: [u8; 3] = [OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_REL + 1];
const ABORTED_RELEASE_PAGE: usize = 4096;
const ABORTED_RELEASE_ATTEMPTS: usize = 8;
const ABORTED_RELEASE_PAIR_OFF: usize = 3;
const ABORTED_RELEASE_PAIR_LEN: usize = 16;
const ABORTED_RELEASE_SEQ_TRIES: u64 = 16;

/// Builds the durable cleanup marker key of one aborted packed needle release.
///
/// The key embeds `writer_id` so a restarted process with a fresh writer identity
/// never collides with markers persisted before the restart.
fn aborted_release_pending_key(writer_id: u64, pack_id: u64, len: u64, seq: u64) -> Vec<u8> {
  let mut key = REL_PREFIX.to_vec();
  key.extend_from_slice(&pack_id.to_be_bytes());
  key.extend_from_slice(&len.to_be_bytes());
  key.extend_from_slice(&writer_id.to_be_bytes());
  key.extend_from_slice(&seq.to_be_bytes());
  key
}

/// Decodes the packed `(pack_id, len)` pair carried by one cleanup marker key.
fn decode_aborted_release_key(raw: &[u8]) -> Option<(u64, u64)> {
  let pair =
    raw.get(ABORTED_RELEASE_PAIR_OFF..ABORTED_RELEASE_PAIR_OFF + ABORTED_RELEASE_PAIR_LEN)?;
  Some((
    u64::from_be_bytes(pair.get(..8)?.try_into().ok()?),
    u64::from_be_bytes(pair.get(8..16)?.try_into().ok()?),
  ))
}

/// Enqueues one scanned page of persisted aborted release markers into the retry queue.
fn enqueue_aborted_release_pairs(st: &mut PackBatchState, pairs: Vec<KvPair>) -> usize {
  let mut added = 0usize;
  for pair in pairs {
    let Some((pack_id, len)) = decode_aborted_release_key(&pair.key) else {
      continue;
    };
    if st.push_aborted_release(pack_id, len, Some(pair.key)) {
      added += 1;
    }
  }
  added
}

#[inline]
fn signed_bytes(len: u64) -> i64 {
  i64::try_from(len).unwrap_or(i64::MAX)
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  /// Writes the packed object-reference row of one version inside `txn`.
  ///
  /// Deliberately leaves `PackCatalogRecord.live_byte` untouched so zero-copy
  /// `CopyObject` never inflates the live-byte accounting of a shared needle.
  pub(crate) fn write_pack_refs_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    req: PackRefWrite<'_>,
  ) -> S3Result<()> {
    let PackRefWrite {
      bucket_id,
      key,
      hlc_ms,
      hlc_logical,
      version_seq,
      bref,
    } = req;
    let kv = self.plane.store();
    let ref_key = pack_obj_ref_key(bref.pack_id, bref.blob_id, bucket_id, version_seq, key);
    push_unique_fence(kv, fence_li, &ref_key)?;
    let mut val = [0u8; 12];
    val[..8].copy_from_slice(&hlc_ms.to_be_bytes());
    val[8..].copy_from_slice(&hlc_logical.to_be_bytes());
    txn.put(ref_key, val.to_vec())?;
    Ok(())
  }

  /// Decrements one blob reference inside `txn` and returns any orphaned blob plus stat delta.
  pub(crate) async fn dec_blob_ref_for_version_in_txn<F: FenceSink>(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut F,
    blob_ref: Option<&BlobRef>,
    version_ctx: Option<(u64, &str, u64)>,
  ) -> S3Result<(Option<OrphanBlob>, ObjStatDelta)> {
    let kv = self.plane.store();
    let Some(bref) = blob_ref else {
      return Ok((None, ObjStatDelta::default()));
    };
    if bref.packed
      && let Some((bucket_id, key, version_seq)) = version_ctx
    {
      let ref_key = pack_obj_ref_key(bref.pack_id, bref.blob_id, bucket_id, version_seq, key);
      fence_li.push_key(kv, &ref_key)?;
      txn.delete(ref_key)?;
    }
    let bkey = blob_entry_key(bref.blob_id);
    let Some(raw) = txn.get(&bkey, None).await? else {
      return Ok((None, ObjStatDelta::default()));
    };
    let mut entry: BlobEntry =
      decode_cfg_exact(&raw).map_err(|_| internal("corrupt blob entry"))?;
    let blob_bytes = signed_bytes(if entry.size_byte > 0 {
      entry.size_byte
    } else {
      bref.len
    });
    fence_li.push_key(kv, &bkey)?;
    if entry.ref_cnt > 1 {
      entry.ref_cnt = entry.ref_cnt.saturating_sub(1);
      txn.put(bkey, icode::encode(&entry))?;
      return Ok((
        None,
        ObjStatDelta {
          dedup_logical_delta: -blob_bytes,
          ..ObjStatDelta::default()
        },
      ));
    }
    txn.delete(bkey)?;
    let mut delta = ObjStatDelta {
      dedup_logical_delta: -blob_bytes,
      dedup_unique_delta: -blob_bytes,
      ..ObjStatDelta::default()
    };
    if !bref.packed {
      let key = entry.blob_coord.to_obj_key()?;
      return Ok((Some(OrphanBlob::Object(key)), delta));
    }
    let cat_key = pack_catalog_key(bref.pack_id);
    let Some(cat_raw) = txn.get(&cat_key, None).await? else {
      return Ok((None, delta));
    };
    let mut cat: PackCatalogRecord =
      decode_cfg_exact(&cat_raw).map_err(|_| internal("corrupt pack catalog"))?;
    fence_li.push_key(kv, &cat_key)?;
    let released = cat.live_byte.min(bref.len);
    cat.live_byte = cat.live_byte.saturating_sub(bref.len);
    delta.pack_live_delta = -signed_bytes(released);
    if cat.sealed && cat.live_byte == 0 {
      txn.delete(cat_key)?;
      let pack_key = pack_obj_key(bref.pack_id)?;
      return Ok((Some(OrphanBlob::EmptyPack(pack_key)), delta));
    }
    txn.put(cat_key, icode::encode(&cat))?;
    Ok((None, delta))
  }

  /// Registers `BlobEntry` ownership inside `txn` for every out-of-line part in `manifest`.
  pub(crate) async fn adopt_manifest_blobs_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    manifest: &PartManifest,
  ) -> S3Result<()> {
    let kv = self.plane.store();
    for entry in &manifest.parts {
      let Some(coord) = entry.blob_coord else {
        continue;
      };
      let bkey = blob_entry_key(coord.ver);
      push_unique_fence(kv, fence_li, &bkey)?;
      if let Some(raw) = txn.get(&bkey, None).await? {
        let mut existing: BlobEntry =
          decode_cfg_exact(&raw).map_err(|_| internal("corrupt BlobEntry"))?;
        existing.ref_cnt = existing.ref_cnt.saturating_add(1);
        txn.put(bkey, icode::encode(&existing))?;
      } else {
        let rec = BlobEntry {
          blob_id: coord.ver,
          blob_coord: coord,
          ref_cnt: 1,
          crc32c: entry.crc32c,
          size_byte: entry.stored_len,
        };
        txn.put(bkey, icode::encode(&rec))?;
      }
    }
    Ok(())
  }

  /// Increments `BlobEntry.ref_cnt` for every out-of-line part shared by a zero-copy `PartManifest`.
  pub(crate) async fn ref_copy_manifest_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    manifest: &PartManifest,
  ) -> S3Result<Option<u64>> {
    let mut total = 0_u64;
    for entry in &manifest.parts {
      let Some(coord) = entry.blob_coord else {
        continue;
      };
      let bref = BlobRef {
        blob_id: coord.ver,
        pack_id: 0,
        offset: 0,
        len: entry.stored_len,
        packed: false,
        pool_id: 0,
      };
      let Some(bytes) = self.ref_copy_blob_in_txn(txn, fence_li, &bref).await? else {
        return Ok(None);
      };
      total = total.saturating_add(bytes);
    }
    Ok(Some(total))
  }

  /// Decrements blob reference counts for either a single `BlobRef` or all parts of a `PartManifest`.
  pub(crate) async fn dec_object_blobs_in_txn<F: FenceSink>(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut F,
    blob_ref: Option<&BlobRef>,
    manifest: Option<&PartManifest>,
    version_ctx: Option<(u64, &str, u64)>,
  ) -> S3Result<(Vec<OrphanBlob>, ObjStatDelta)> {
    let mut orphans = Vec::new();
    let mut total_delta = ObjStatDelta::default();
    if blob_ref.is_some() {
      let (orphan, delta) = self
        .dec_blob_ref_for_version_in_txn(txn, fence_li, blob_ref, version_ctx)
        .await?;
      total_delta.merge(delta);
      if let Some(blob) = orphan {
        orphans.push(blob);
      }
    }
    if let Some(m) = manifest {
      for entry in &m.parts {
        let Some(coord) = entry.blob_coord else {
          continue;
        };
        let bref = BlobRef {
          blob_id: coord.ver,
          pack_id: 0,
          offset: 0,
          len: entry.stored_len,
          packed: false,
          pool_id: 0,
        };
        let (orphan, delta) = self
          .dec_blob_ref_for_version_in_txn(txn, fence_li, Some(&bref), version_ctx)
          .await?;
        total_delta.merge(delta);
        if let Some(blob) = orphan {
          orphans.push(blob);
        }
      }
    }
    Ok((orphans, total_delta))
  }

  /// Reloads the source object version during a non-reencrypting copy retry.
  pub(crate) async fn reload_copy_source(
    &self,
    bucket_id: u64,
    key: &str,
    version_id: Option<&str>,
    expected_seq: u64,
  ) -> S3Result<(ObjectCurrentRecord, Option<ObjectExtraMeta>)> {
    let Some((cur, ex_opt, is_dm)) = self
      .load_object_by_version(bucket_id, key, version_id)
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchKey,
        "copy source object does not exist",
      ));
    };
    if is_dm || cur.version_seq != expected_seq {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "copy source modified concurrently",
      ));
    }
    Ok((cur, ex_opt))
  }

  /// Validates a source pack catalog (if packed), increments `BlobEntry.ref_cnt` in `txn`,
  /// and returns the referenced blob byte length when valid.
  pub(crate) async fn ref_copy_blob_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    bref: &BlobRef,
  ) -> S3Result<Option<u64>> {
    let kv = self.plane.store();
    if bref.packed {
      let pcat_key = pack_catalog_key(bref.pack_id);
      let Some(raw_cat) = txn.get(&pcat_key, None).await? else {
        return Ok(None);
      };
      let cat: PackCatalogRecord =
        decode_cfg_exact(&raw_cat).map_err(|_| internal("corrupt PackCatalogRecord"))?;
      if !cat.sealed {
        return Ok(None);
      }
      push_unique_fence(kv, fence_li, &pcat_key)?;
      txn.put(pcat_key, raw_cat)?;
    }
    let bkey = blob_entry_key(bref.blob_id);
    let raw_entry = txn
      .get(&bkey, None)
      .await?
      .ok_or_else(|| S3Error::new(S3ErrCode::NoSuchKey, "source blob reference missing"))?;
    let mut entry: BlobEntry =
      decode_cfg_exact(&raw_entry).map_err(|_| internal("corrupt BlobEntry"))?;
    let blob_bytes = if entry.size_byte > 0 {
      entry.size_byte
    } else {
      bref.len
    };
    entry.ref_cnt = entry.ref_cnt.saturating_add(1);
    push_unique_fence(kv, fence_li, &bkey)?;
    txn.put(bkey, icode::encode(&entry))?;
    Ok(Some(blob_bytes))
  }
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  /// Retries queued aborted packed needle releases once per item, returning the remaining backlog.
  pub async fn flush_aborted_pack_releases(&self) -> usize {
    self.recover_aborted_releases().await;
    let pending = self.pack_acc.borrow().aborted_releases.len();
    for _ in 0..pending {
      let Some(item) = self.pack_acc.borrow_mut().pop_aborted_release() else {
        break;
      };
      let (pack_id, len, persisted_key) = (item.0, item.1, item.2.clone());
      let mut restore = AbortRestoreGuard {
        state: &self.pack_acc,
        item: Some(item),
      };
      let released = self
        .release_keyed(pack_id, len, persisted_key.as_deref())
        .await;
      let Some(mut item) = restore.item.take() else {
        continue;
      };
      if !released {
        if item.2.is_none() {
          item.2 = self.persist_aborted_release(pack_id, len).await;
        }
        self
          .pack_acc
          .borrow_mut()
          .push_aborted_release(pack_id, len, item.2);
      }
    }
    self.pack_acc.borrow().aborted_releases.len()
  }

  async fn recover_aborted_releases(&self) {
    let cursor = {
      let st = self.pack_acc.borrow();
      if st.recovered_releases {
        return;
      }
      st.release_scan_cursor.clone()
    };
    let kv = self.plane.store();
    let start = cursor.unwrap_or_else(|| REL_PREFIX.to_vec());
    let range = KeyRange::forward(start, REL_END, ABORTED_RELEASE_PAGE);
    let Ok(pairs) = kv.scan(&range, None, None).await else {
      log::warn!("s3 load persisted aborted pack releases failed");
      return;
    };
    let next_cursor = next_scan_cursor(&pairs, ABORTED_RELEASE_PAGE);
    let mut st = self.pack_acc.borrow_mut();
    enqueue_aborted_release_pairs(&mut st, pairs);
    st.release_scan_cursor = next_cursor;
    if st.release_scan_cursor.is_none() {
      st.recovered_releases = true;
    }
  }

  async fn persist_aborted_release(&self, pack_id: u64, len: u64) -> Option<Vec<u8>> {
    let kv = self.plane.store();
    for _ in 0..ABORTED_RELEASE_SEQ_TRIES {
      let seq = {
        let mut st = self.pack_acc.borrow_mut();
        st.release_persist_seq = st.release_persist_seq.wrapping_add(1);
        st.release_persist_seq
      };
      let key = aborted_release_pending_key(self.writer_id, pack_id, len, seq);
      let Ok(fence) = kv.shard_fence(&key) else {
        log::warn!("s3 persist aborted pack release fence failed (pack_id={pack_id})");
        return None;
      };
      let item = WriteItem {
        key: key.clone(),
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::IfAbsent,
      };
      match kv.write_batch(&[fence], &[item], None).await {
        Ok(_) => return Some(key),
        Err(KvErr::AlreadyExists) => continue,
        Err(err) => {
          log::warn!("s3 persist aborted pack release failed (pack_id={pack_id}): {err}");
          return None;
        }
      }
    }
    log::warn!("s3 persist aborted pack release exhausted sequence retries (pack_id={pack_id})");
    None
  }

  /// Returns the number of aborted packed needle releases queued for retry.
  pub fn aborted_pack_release_pending_len(&self) -> usize {
    self.pack_acc.borrow().aborted_releases.len()
  }

  /// Releases one aborted packed needle, durable-queueing it on failure.
  ///
  /// Returns `true` when the needle was released or its cleanup marker was
  /// durably persisted. Returns `false` when both paths failed, although the
  /// release still stays queued in memory for a later retry.
  ///
  /// Only the release produced by this call owns its new queue entry: entries
  /// queued by `WaiterGuard::drop` for other requests of the same pack and
  /// needle length are never removed or overwritten here, otherwise their
  /// live-byte accounting would be lost forever.
  pub(crate) async fn release_aborted_packed_needle(&self, pack_id: u64, len: u64) -> bool {
    if self.release_keyed(pack_id, len, None).await {
      return true;
    }
    let key = self.persist_aborted_release(pack_id, len).await;
    let durable = key.is_some();
    self
      .pack_acc
      .borrow_mut()
      .push_aborted_release(pack_id, len, key);
    durable
  }

  async fn release_keyed(&self, pack_id: u64, len: u64, persisted_key: Option<&[u8]>) -> bool {
    let kv = self.plane.store();
    let cat_key = pack_catalog_key(pack_id);
    for attempt in 0..ABORTED_RELEASE_ATTEMPTS {
      let mut txn = match kv.begin(None).await {
        Ok(txn) => txn,
        Err(err) => {
          log::warn!("s3 release aborted packed needle begin failed (pack_id={pack_id}): {err}");
          if is_retryable_kv_err(&err) && attempt + 1 < ABORTED_RELEASE_ATTEMPTS {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          return false;
        }
      };
      let staged: S3Result<Option<(Vec<ShardFence>, bool, u64)>> = async {
        let mode = (LockMode::Exclusive, LockWaitPolicy::Block);
        let mut fence_li = Vec::new();
        if let Some(pk) = persisted_key {
          txn.lock_keys(&[pk], mode.0, mode.1, None).await?;
          if txn.get(pk, None).await?.is_none() {
            return Ok(None);
          }
          push_unique_fence(kv, &mut fence_li, pk)?;
          txn.delete(pk.to_vec())?;
        }
        let lock_li = [cat_key.as_slice()];
        txn.lock_keys(&lock_li, mode.0, mode.1, None).await?;
        let Some(raw) = txn.get(&cat_key, None).await? else {
          return Ok(persisted_key.map(|_| (fence_li, false, 0)));
        };
        let mut cat: PackCatalogRecord =
          decode_cfg_exact(&raw).map_err(|_| internal("corrupt pack catalog"))?;
        push_unique_fence(kv, &mut fence_li, &cat_key)?;
        let released = cat.live_byte.min(len);
        cat.live_byte = cat.live_byte.saturating_sub(len);
        let drop_pack = cat.sealed && cat.live_byte == 0;
        if drop_pack {
          txn.delete(cat_key.clone())?;
        } else {
          txn.put(cat_key.clone(), icode::encode(&cat))?;
        }
        Ok(Some((fence_li, drop_pack, released)))
      }
      .await;
      let (fence_li, drop_pack, released) = match staged {
        Ok(Some(res)) => res,
        Ok(None) => {
          let _ = txn.rollback().await;
          return true;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          log::warn!(
            "s3 release aborted packed needle stage failed (pack_id={pack_id}): {}",
            err.message()
          );
          if err.is_retryable() && attempt + 1 < ABORTED_RELEASE_ATTEMPTS {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          return false;
        }
      };
      match txn.commit(&fence_li, None).await {
        Ok(_) => {
          if released > 0 {
            self
              .apply_obj_stat_delta(ObjStatDelta {
                pack_live_delta: -(i64::try_from(released).unwrap_or(i64::MAX)),
                ..ObjStatDelta::default()
              })
              .await;
          }
          if drop_pack {
            match pack_obj_key(pack_id) {
              Ok(pack_key) => {
                if let Err(err) = self.reclaim_empty_pack(pack_id, &pack_key).await {
                  log::warn!(
                    "s3 aborted empty pack volume delete failed (pack_id={pack_id}): {}",
                    err.message()
                  );
                }
              }
              Err(err) => {
                log::warn!(
                  "s3 aborted empty pack key invalid (pack_id={pack_id}): {}",
                  err.message()
                );
              }
            }
          }
          return true;
        }
        Err(err) if is_retryable_kv_err(&err) && attempt + 1 < ABORTED_RELEASE_ATTEMPTS => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => {
          log::warn!("s3 release aborted packed needle commit failed (pack_id={pack_id}): {err}");
          return false;
        }
      }
    }
    log::warn!("s3 release aborted packed needle exhausted retries (pack_id={pack_id})");
    false
  }
}
