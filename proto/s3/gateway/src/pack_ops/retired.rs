//! Persisted retired pack intents and orphan pack sweep.

use anydb_base::now_ms;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_key, pack_obj_ref_pack_range},
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvPair, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore};
use hio_exec::join_wave;

use crate::{
  bucket_cleanup::DELETE_BATCH_LIMIT,
  error::{S3ErrCode, S3Error, S3Result},
  keys::pack_obj_key,
  meta::{
    BLOB_KIND_OBJECT, FenceSet, OrphanBlob, S3Store, ScopedBlobCoord, WriteIntentRecord,
    WriteIntentState, WriteIntentTarget, push_unique_fence,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Maximum rows drained from one `PackCatalog` scan page.
pub(super) const PACK_SCAN_PAGE: usize = 256;
/// Sub-kind under `OBJ_CLEANUP_PENDING` for persisted retired pack volume intents.
const CLEANUP_KIND_PACK: u8 = 2;
/// Cross-node grace window before reclaiming an unseen writer's retired pack volume.
pub(super) const RETIRED_PACK_GRACE_MS: u64 = 120_000;
/// Concurrent in-flight physical deletes for retired orphan blobs.
const RETIRED_ORPHAN_DELETE_CONCURRENCY: usize = 8;

pub(crate) fn retired_pack_intent_key(pack_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(3 + 8);
  key.extend_from_slice(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK]);
  key.extend_from_slice(&pack_id.to_be_bytes());
  key
}

fn retired_pack_intent_range() -> (Vec<u8>, Vec<u8>) {
  (
    vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK],
    vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK + 1],
  )
}

fn decode_pack_id_from_key(key: &ObjKey) -> Option<u64> {
  let hex = key.as_str().strip_prefix("pack/")?;
  if hex.len() != 16 {
    return None;
  }
  u64::from_str_radix(hex, 16).ok()
}

/// Advances a KV prefix scan cursor when a full page was returned.
pub(crate) fn next_scan_cursor(pairs: &[KvPair], page_limit: usize) -> Option<Vec<u8>> {
  if pairs.len() < page_limit {
    return None;
  }
  let mut next = pairs.last()?.key.clone();
  next.push(0);
  Some(next)
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  pub(super) fn active_pack_reader_cnt(&self, pack_id: u64) -> usize {
    self
      .pack_acc
      .borrow()
      .read_leases
      .get(&pack_id)
      .copied()
      .unwrap_or(0)
  }

  fn retired_pack_record(&self, pack_id: u64) -> WriteIntentRecord {
    WriteIntentRecord {
      coord: ScopedBlobCoord {
        tenant_id: 0,
        bucket_id: 0,
        kind: BLOB_KIND_OBJECT,
        key_hash: [0u8; 16],
        ver: pack_id,
      },
      state: WriteIntentState::Revoked,
      target: WriteIntentTarget::RetiredBlob,
      writer_id: self.writer_id,
      paired_key: Vec::new(),
      ref_key: Vec::new(),
      created_ms: now_ms(),
    }
  }

  pub(super) fn stage_retired_pack_intent_in_txn(
    &self,
    kv: &B,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    pack_id: u64,
  ) -> S3Result<()> {
    let key = retired_pack_intent_key(pack_id);
    push_unique_fence(kv, fence_li, &key)?;
    txn.put(key, icode::encode(&self.retired_pack_record(pack_id)))?;
    Ok(())
  }

  pub(crate) async fn delete_cleanup_key(&self, key: &[u8]) -> S3Result<()> {
    let kv = self.plane.store();
    let fence = kv.shard_fence(key)?;
    let item = WriteItem {
      key: key.to_vec(),
      op: WriteOp::Delete,
      cond: WriteCond::IfPresent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) | Err(KvErr::KeyNotFound | KvErr::VersionMismatch) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn defer_retired_pack_gc(&self, pack_id: u64) -> S3Result<()> {
    let kv = self.plane.store();
    let key = retired_pack_intent_key(pack_id);
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(&self.retired_pack_record(pack_id))),
      cond: WriteCond::IfAbsent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) | Err(KvErr::AlreadyExists | KvErr::VersionMismatch) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }

  fn retired_pack_reclaimable(&self, rec: &WriteIntentRecord, pack_id: u64) -> bool {
    if self.active_pack_reader_cnt(pack_id) > 0 {
      return false;
    }
    now_ms().saturating_sub(rec.created_ms) >= RETIRED_PACK_GRACE_MS
  }

  /// Verifies that `pack_id` has neither a non-empty catalog row nor any `PackObjRef` rows.
  async fn verify_retired_pack_empty(&self, pack_id: u64) -> S3Result<()> {
    let kv = self.plane.store();
    if let Some(cat_raw) = kv.get(&pack_catalog_key(pack_id), None, None).await? {
      let cat: PackCatalogRecord = icode::decode(&cat_raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PackCatalogRecord"))?;
      if cat.live_byte > 0 {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "cannot reclaim retired pack with non-zero catalog live_byte",
        ));
      }
    }
    let (rs, re) = pack_obj_ref_pack_range(pack_id);
    if !kv
      .scan(&KeyRange::forward(rs, re, 1), None, None)
      .await?
      .is_empty()
    {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "cannot reclaim retired pack with active PackObjRef rows",
      ));
    }
    Ok(())
  }

  /// Reclaims an empty retired pack volume once its read leases and grace window clear.
  pub(crate) async fn reclaim_empty_pack(&self, pack_id: u64, pack_key: &ObjKey) -> S3Result<()> {
    self.defer_retired_pack_gc(pack_id).await?;
    let kv = self.plane.store();
    let intent_key = retired_pack_intent_key(pack_id);
    let Some(raw) = kv.get(&intent_key, None, None).await? else {
      return Ok(());
    };
    let rec: WriteIntentRecord = icode::decode(&raw).map_err(|_| {
      S3Error::new(
        S3ErrCode::InternalError,
        "corrupt retired pack intent record",
      )
    })?;
    if rec.target != WriteIntentTarget::RetiredBlob {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "invalid retired pack intent target",
      ));
    }
    self.verify_retired_pack_empty(pack_id).await?;
    if !self.retired_pack_reclaimable(&rec, pack_id) {
      return Ok(());
    }
    match self
      .obj
      .delete_empty_pack(pack_key, DeleteCond::any())
      .await
    {
      Ok(_) | Err(ObjErr::NotFound) => self.delete_cleanup_key(&intent_key).await,
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn reclaim_orphan_blob(&self, blob: &OrphanBlob) -> S3Result<()> {
    match blob {
      OrphanBlob::Object(key) => match self.obj.delete(key, DeleteCond::any()).await {
        Ok(_) | Err(ObjErr::NotFound) => Ok(()),
        Err(err) => Err(err.into()),
      },
      OrphanBlob::EmptyPack(key) => {
        let Some(pack_id) = decode_pack_id_from_key(key) else {
          match self.obj.delete_empty_pack(key, DeleteCond::any()).await {
            Ok(_) | Err(ObjErr::NotFound) => return Ok(()),
            Err(err) => return Err(err.into()),
          }
        };
        self.reclaim_empty_pack(pack_id, key).await
      }
    }
  }

  /// Reclaims retired orphan blobs with a sliding concurrency window, then removes the
  /// revoked write-intent tombstones whose physical deletes succeeded.
  pub(crate) async fn delete_retired_orphans(
    &self,
    orphan_li: Vec<(OrphanBlob, Option<Vec<u8>>)>,
  ) -> S3Result<()> {
    if orphan_li.is_empty() {
      return Ok(());
    }
    let results = join_wave(
      orphan_li.into_iter().map(|(blob, ikey)| async move {
        self.reclaim_orphan_blob(&blob).await?;
        Ok::<_, S3Error>(ikey)
      }),
      RETIRED_ORPHAN_DELETE_CONCURRENCY,
    )
    .await;
    let mut done_intents: Vec<Vec<u8>> = Vec::new();
    let mut first_err: Option<S3Error> = None;
    for res in results {
      match res {
        Ok(Some(ikey)) => done_intents.push(ikey),
        Ok(None) => {}
        Err(err) if first_err.is_none() => first_err = Some(err),
        Err(_) => {}
      }
    }
    if !done_intents.is_empty() {
      let kv = self.plane.store();
      for chunk in done_intents.chunks(DELETE_BATCH_LIMIT) {
        let mut fence_li = FenceSet::new();
        let mut items = Vec::with_capacity(chunk.len());
        for ikey in chunk {
          fence_li.push(kv, ikey)?;
          items.push(WriteItem {
            key: ikey.clone(),
            op: WriteOp::Delete,
            cond: WriteCond::IfPresent,
          });
        }
        if let Err(err) = kv.write_batch(fence_li.as_slice(), &items, None).await
          && !matches!(err, KvErr::KeyNotFound | KvErr::VersionMismatch)
        {
          return Err(err.into());
        }
      }
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(())
  }

  /// Deletes persisted retired pack volumes whose read leases and cross-node grace have cleared.
  pub async fn flush_retired_packs(&self) -> S3Result<usize> {
    let kv = self.plane.store();
    let (mut cursor, end) = retired_pack_intent_range();
    let mut deleted = 0usize;
    let mut first_err: Option<S3Error> = None;
    while cursor < end {
      let pairs = kv
        .scan(
          &KeyRange::forward(cursor, end.clone(), PACK_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      let next_cursor = next_scan_cursor(&pairs, PACK_SCAN_PAGE);
      for pair in pairs {
        let rec = match icode::decode::<WriteIntentRecord>(&pair.val) {
          Ok(rec) if rec.target == WriteIntentTarget::RetiredBlob => rec,
          Ok(_) => {
            // Preserve mismatched intent keys so unexpected targets stay inspectable.
            if first_err.is_none() {
              first_err = Some(S3Error::new(
                S3ErrCode::InternalError,
                "invalid retired pack intent target",
              ));
            }
            continue;
          }
          Err(_) => {
            // Preserve corrupt intent keys for diagnosis instead of deleting them.
            if first_err.is_none() {
              first_err = Some(S3Error::new(
                S3ErrCode::InternalError,
                "corrupt retired pack intent record",
              ));
            }
            continue;
          }
        };
        let pack_id = rec.coord.ver;
        if !self.retired_pack_reclaimable(&rec, pack_id) {
          continue;
        }
        if let Err(err) = self.verify_retired_pack_empty(pack_id).await {
          if first_err.is_none() {
            first_err = Some(err);
          }
          continue;
        }
        let key = match pack_obj_key(pack_id) {
          Ok(k) => k,
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err);
            }
            continue;
          }
        };
        match self.obj.delete_empty_pack(&key, DeleteCond::any()).await {
          Ok(_) | Err(ObjErr::NotFound) => {
            if let Err(err) = self.delete_cleanup_key(&pair.key).await
              && first_err.is_none()
            {
              first_err = Some(err);
            }
            deleted += 1;
          }
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err.into());
            }
          }
        }
      }
      let Some(next) = next_cursor else {
        break;
      };
      cursor = next;
    }
    let orphan_res = self.sweep_orphan_pack_targets().await;
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(deleted + orphan_res?)
  }
}
