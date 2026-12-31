//! Pack volume compaction and live-needle index migration.

use core::{cell::RefCell, pin::pin, time::Duration};

use anydb_base::now_ms;
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord, PackBackRefRecord, PackCatalogRecord,
  key::{
    object_current_key, object_version_key, pack_backref_key, pack_catalog_key, pack_catalog_range,
  },
};
use anydb_spi_kv::{CdcSource, KeyRange, KvErr, KvStore, KvTxn, ShardFence};
use anydb_spi_obj::{
  DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore, PackSealResult, PackedNeedleRef, PutCond,
};
use hio::{Either, select, time::sleep};
use ihash::{HashMap, HashMapExt};

mod scan;

use self::scan::{CompactCopyReq, catalog_label, catalog_of, decode_pack_ref_hlc};
use super::{
  retired::{PACK_SCAN_PAGE, next_scan_cursor},
  target::{COMPACT_TARGET_RENEW_MS, PackCompactTargetRecord, compact_target_key},
};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  keys::{decode_pack_obj_ref_key, pack_obj_key, pack_obj_ref_key, pack_obj_ref_pack_range},
  meta::{S3Store, blob_entry_key, push_unique_fence},
  pack::PackBatchState,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Maximum `PackObjRef` pointers migrated within one KV compaction transaction.
const COMPACT_TXN_MAX_REFS: usize = 64;
/// Maximum `BlobEntry` keys fetched per `batch_get` during live needle scanning.
pub(super) const LIVE_BLOB_BATCH_GET: usize = 256;

struct CompactBatchPrep {
  fence_li: Vec<ShardFence>,
  is_final: bool,
  batch_blobs: Vec<(u64, u64)>,
  new_live_zero: bool,
}

enum CompactBatchPrepOutcome {
  Ready(CompactBatchPrep),
  Abandon,
  Lost,
}

enum CompactCopyOutcome {
  Done(Option<PackSealResult>),
  Lost,
}

/// RAII read lease guarding an active packed needle read from eager physical deletion.
pub(crate) struct PackReadLease<'a> {
  state: &'a RefCell<PackBatchState>,
  pack_id: u64,
}

impl Drop for PackReadLease<'_> {
  fn drop(&mut self) {
    let mut st = self.state.borrow_mut();
    if let Some(cnt) = st.read_leases.get_mut(&self.pack_id) {
      if *cnt <= 1 {
        st.read_leases.remove(&self.pack_id);
      } else {
        *cnt -= 1;
      }
    }
  }
}

/// RAII guard preventing same-instance reentry on one old pack compaction target.
struct CompactClaimGuard<'a> {
  state: &'a RefCell<PackBatchState>,
  old_pack_id: u64,
  token: u64,
}

impl CompactClaimGuard<'_> {
  fn token(&self) -> u64 {
    self.token
  }
}

impl Drop for CompactClaimGuard<'_> {
  fn drop(&mut self) {
    self
      .state
      .borrow_mut()
      .end_compact_claim(self.old_pack_id, self.token);
  }
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  pub(crate) fn acquire_pack_read_lease(&self, pack_id: u64) -> PackReadLease<'_> {
    let mut st = self.pack_acc.borrow_mut();
    let cnt = st.read_leases.entry(pack_id).or_insert(0);
    *cnt = cnt.saturating_add(1);
    PackReadLease {
      state: &self.pack_acc,
      pack_id,
    }
  }

  fn acquire_compact_claim(&self, old_pack_id: u64) -> Option<CompactClaimGuard<'_>> {
    let token = self
      .pack_acc
      .borrow_mut()
      .begin_compact_claim(old_pack_id)?;
    Some(CompactClaimGuard {
      state: &self.pack_acc,
      old_pack_id,
      token,
    })
  }

  async fn delete_uncommitted_pack_volume(&self, pack_key: &ObjKey, pack_id: u64) {
    if let Err(err) = self.obj.delete(pack_key, DeleteCond::any()).await
      && !matches!(err, ObjErr::NotFound)
    {
      log::warn!("s3 failed removing uncommitted compacted pack {pack_id}: {err}");
    }
  }

  async fn discard_uncommitted_compact(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    old_pack_id: u64,
    generation: u64,
  ) {
    match self
      .tombstone_owned_compact_target(old_pack_id, generation, pack_id)
      .await
    {
      Ok(Some(tombstone_generation)) => {
        self.delete_uncommitted_pack_volume(pack_key, pack_id).await;
        if let Err(err) = self
          .delete_compact_target(old_pack_id, pack_id, tombstone_generation)
          .await
        {
          log::warn!(
            "s3 failed removing compact target {old_pack_id}: {}",
            err.message()
          );
        }
      }
      Ok(None) => {}
      Err(err) => log::warn!(
        "s3 failed tombstoning compact target {old_pack_id}: {}",
        err.message()
      ),
    }
  }

  async fn release_owned_compact_target(
    &self,
    old_pack_id: u64,
    generation: u64,
    target_pack_id: u64,
  ) -> S3Result<bool> {
    let Some(tombstone_generation) = self
      .tombstone_owned_compact_target(old_pack_id, generation, target_pack_id)
      .await?
    else {
      return Ok(false);
    };
    self
      .delete_compact_target(old_pack_id, target_pack_id, tombstone_generation)
      .await
  }

  async fn copy_compact_volume_owned(
    &self,
    req: CompactCopyReq<'_>,
    target: &mut PackCompactTargetRecord,
  ) -> S3Result<CompactCopyOutcome> {
    let mut copy = pin!(self.obj.compact_packed_volume(
      req.old_key,
      req.new_key,
      req.new_pack_id,
      req.live_ids,
      PutCond::if_absent(),
    ));
    let renew = Duration::from_millis(COMPACT_TARGET_RENEW_MS.max(1));
    loop {
      match select(copy.as_mut(), sleep(renew)).await {
        Either::Left(res) => return Ok(CompactCopyOutcome::Done(res?)),
        Either::Right(()) => {
          if !self.renew_compact_target(req.old_pack_id, target).await? {
            return Ok(CompactCopyOutcome::Lost);
          }
        }
      }
    }
  }

  /// Compacts every sealed pack volume at or below `max_live_pct` live bytes, up to `limit` packs.
  pub async fn compact_low_live_packs(
    &self,
    max_live_pct: u64,
    limit: usize,
  ) -> S3Result<Vec<u64>> {
    self
      .compact_low_live_packs_with_stop(max_live_pct, limit, &|| false)
      .await
  }

  /// Cooperatively cancellable variant of [`Self::compact_low_live_packs`].
  ///
  /// A corrupt `PackCatalog` row or one failing volume only skips that volume: healthy
  /// candidates still compact in the same pass, and the failed volumes are reported together
  /// once the pass finishes. Underlying KV scan failures still abort immediately.
  pub(crate) async fn compact_low_live_packs_with_stop<SFn: Fn() -> bool>(
    &self,
    max_live_pct: u64,
    limit: usize,
    should_stop: &SFn,
  ) -> S3Result<Vec<u64>> {
    self.flush_retired_packs().await?;
    if should_stop() {
      return Ok(Vec::new());
    }
    let kv = self.plane.store();
    let (mut cursor, end) = pack_catalog_range();
    let mut cand_li = Vec::new();
    let mut fail_li: Vec<(String, S3Error)> = Vec::new();
    while cand_li.len() < limit && cursor < end && !should_stop() {
      let pairs = kv
        .scan(
          &KeyRange::forward(cursor, end.clone(), PACK_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      let next_cursor = next_scan_cursor(&pairs, PACK_SCAN_PAGE);
      for pair in pairs {
        let (pack_id, total_byte, live_byte) = match catalog_of(&pair) {
          Ok(parsed) => parsed,
          Err(err) => {
            let label = catalog_label(&pair.key);
            log::warn!(
              "s3 isolated corrupt pack catalog row {label}: {}",
              err.message()
            );
            fail_li.push((label, err));
            continue;
          }
        };
        if total_byte == 0 {
          continue;
        }
        let low_live = live_byte == 0
          || live_byte.saturating_mul(100) <= total_byte.saturating_mul(max_live_pct);
        if low_live {
          cand_li.push(pack_id);
          if cand_li.len() >= limit {
            break;
          }
        }
      }
      let Some(next) = next_cursor else {
        break;
      };
      cursor = next;
    }
    let mut compacted = Vec::new();
    for pack_id in cand_li {
      if should_stop() {
        break;
      }
      match self.compact_packed_volume_by_id(pack_id).await {
        Ok(Some(new_id)) => compacted.push(new_id),
        Ok(None) => {}
        Err(err) => {
          log::warn!(
            "s3 isolated pack {pack_id} compaction failure: {}",
            err.message()
          );
          fail_li.push((format!("pack {pack_id}"), err));
        }
      }
    }
    if !fail_li.is_empty() {
      let detail = fail_li
        .iter()
        .map(|(label, err)| format!("{label}: {}", err.message()))
        .collect::<Vec<_>>()
        .join("; ");
      let msg = format!(
        "pack compaction finished with {} failed volume(s): {detail}",
        fail_li.len()
      );
      log::warn!("s3 {msg}");
      let err = match fail_li.iter().find(|(_, err)| !err.is_retryable()) {
        Some((_, err)) => S3Error::new(err.code(), msg),
        None => S3Error::retryable_unavailable(msg),
      };
      return Err(err);
    }
    Ok(compacted)
  }

  /// Rewrites one pack volume, migrates pointers in bounded txns, and retires the old volume.
  pub async fn compact_packed_volume_by_id(&self, old_pack_id: u64) -> S3Result<Option<u64>> {
    let Some(compact_claim) = self.acquire_compact_claim(old_pack_id) else {
      return Ok(None);
    };
    self.flush_aborted_pack_releases().await;
    self.flush_retired_packs().await?;
    let kv = self.plane.store();
    let cat_key = pack_catalog_key(old_pack_id);
    let Some(cat_raw) = kv.get(&cat_key, None, None).await? else {
      return Ok(None);
    };
    let cat: PackCatalogRecord = icode::decode(&cat_raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt pack catalog"))?;
    if !cat.sealed {
      return Ok(None);
    }
    let old_key = pack_obj_key(old_pack_id)?;
    let mut fresh_live = None;
    let mut target = match self.load_compact_target(old_pack_id).await? {
      Some(rec) => match self
        .adopt_compact_target(old_pack_id, &rec, compact_claim.token())
        .await?
      {
        Some(rec) => rec,
        None => return Ok(None),
      },
      None => {
        let live_ids = self.live_pack_blob_ids(old_pack_id).await?;
        if live_ids.is_empty() {
          self
            .gc_empty_pack_volume(old_pack_id, &old_key, cat.live_byte)
            .await?;
          return Ok(None);
        }
        let new_pack_id = self.alloc_blob_id().await?;
        let Some(rec) = self.claim_compact_target(old_pack_id, new_pack_id).await? else {
          return Ok(None);
        };
        fresh_live = Some(live_ids);
        rec
      }
    };
    let new_pack_id = target.target_pack_id;
    let new_key = pack_obj_key(new_pack_id)?;
    let new_cat_key = pack_catalog_key(new_pack_id);
    let existing_new_raw = kv.get(&new_cat_key, None, None).await?;
    let mut any_batch_committed = false;
    if let Some(raw) = &existing_new_raw {
      let cur_new: PackCatalogRecord = icode::decode(raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt pack catalog"))?;
      if cur_new.sealed {
        return Ok(None);
      }
      any_batch_committed = true;
    }
    let mut total_byte = target.total_byte;
    let mut need_copy = false;
    if target.needle_li.is_empty() {
      if any_batch_committed {
        return Err(S3Error::new(
          S3ErrCode::ServiceUnavailable,
          "target compaction metadata missing",
        ));
      }
      need_copy = true;
    } else {
      match self.obj.head(&new_key).await {
        Ok(meta) => {
          if total_byte == 0 {
            total_byte = meta.size_byte;
          }
        }
        Err(ObjErr::NotFound) => need_copy = true,
        Err(err) => return Err(err.into()),
      }
    }
    if need_copy {
      let live_ids: Vec<u64> = if let Some(ids) = fresh_live.take().filter(|ids| !ids.is_empty()) {
        ids
      } else if target.needle_li.is_empty() {
        self.live_pack_blob_ids(old_pack_id).await?
      } else {
        target
          .needle_li
          .iter()
          .map(|&(blob_id, ..)| blob_id)
          .collect()
      };
      if live_ids.is_empty() {
        if !self
          .release_owned_compact_target(old_pack_id, target.generation, new_pack_id)
          .await?
        {
          return Ok(None);
        }
        self
          .gc_empty_pack_volume(old_pack_id, &old_key, cat.live_byte)
          .await?;
        return Ok(None);
      }
      let seal = match self
        .copy_compact_volume_owned(
          CompactCopyReq {
            old_key: &old_key,
            new_key: &new_key,
            new_pack_id,
            live_ids: &live_ids,
            old_pack_id,
          },
          &mut target,
        )
        .await?
      {
        CompactCopyOutcome::Done(Some(seal)) => seal,
        CompactCopyOutcome::Done(None) => {
          let _ = self
            .release_owned_compact_target(old_pack_id, target.generation, new_pack_id)
            .await;
          return Ok(None);
        }
        CompactCopyOutcome::Lost => return Ok(None),
      };
      total_byte = seal.meta.size_byte;
      target.total_byte = total_byte;
      target.needle_li = seal
        .needles
        .iter()
        .map(|needle| (needle.blob_id, needle.offset, needle.len))
        .collect();
    }
    target.writer_id = self.writer_id;
    target.created_ms = now_ms();
    match self.save_compact_target(old_pack_id, &target).await {
      Ok(true) => {}
      Ok(false) => return Ok(None),
      Err(err) => {
        if !any_batch_committed {
          self
            .discard_uncommitted_compact(&new_key, new_pack_id, old_pack_id, target.generation)
            .await;
        }
        return Err(err);
      }
    }
    let mut needles: HashMap<u64, PackedNeedleRef> = HashMap::with_capacity(target.needle_li.len());
    for &(blob_id, offset, len) in &target.needle_li {
      needles.insert(
        blob_id,
        PackedNeedleRef {
          blob_id,
          pack_id: new_pack_id,
          offset,
          len,
        },
      );
    }

    let (rs_base, re_end) = pack_obj_ref_pack_range(old_pack_id);
    let mut final_new_live_zero = false;
    let mut migrated_blobs: HashMap<u64, u64> = HashMap::new();
    for &blob_id in &target.counted_blob_li {
      let len = needles
        .get(&blob_id)
        .map_or(0, |needle| u64::from(needle.len));
      migrated_blobs.insert(blob_id, len);
    }

    loop {
      let mut chunk_committed = false;
      let mut chunk_final = false;
      for _attempt in 0..16_u8 {
        let mut txn = kv.begin(None).await?;
        let prep: S3Result<CompactBatchPrepOutcome> = async {
          let Some(target_raw) = txn.get(&compact_target_key(old_pack_id), None).await? else {
            return Ok(CompactBatchPrepOutcome::Lost);
          };
          let Ok(cur_target) = icode::decode::<PackCompactTargetRecord>(&target_raw) else {
            return Ok(CompactBatchPrepOutcome::Lost);
          };
          if self.writer_id == 0
            || cur_target.writer_id != self.writer_id
            || cur_target.generation != target.generation
            || cur_target.target_pack_id != new_pack_id
          {
            return Ok(CompactBatchPrepOutcome::Lost);
          }
          let mut fence_li = Vec::new();
          let mut cur_new_cat_opt: Option<PackCatalogRecord> = None;
          if !any_batch_committed {
            let Some(cur_cat_raw) = txn.get(&cat_key, None).await? else {
              return Ok(CompactBatchPrepOutcome::Abandon);
            };
            let cur_cat: PackCatalogRecord = icode::decode(&cur_cat_raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt pack catalog"))?;
            if !cur_cat.sealed {
              return Ok(CompactBatchPrepOutcome::Abandon);
            }
          } else {
            let Some(new_raw) = txn.get(&new_cat_key, None).await? else {
              return Err(S3Error::new(
                S3ErrCode::ServiceUnavailable,
                "target compaction pack catalog disappeared",
              ));
            };
            let cur_new: PackCatalogRecord = icode::decode(&new_raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt pack catalog"))?;
            cur_new_cat_opt = Some(cur_new);
          }
          let ref_pairs = txn
            .scan(
              &KeyRange::forward(rs_base.clone(), re_end.clone(), COMPACT_TXN_MAX_REFS),
              None,
            )
            .await?;
          let is_final = ref_pairs.len() < COMPACT_TXN_MAX_REFS;
          if ref_pairs.is_empty() && !any_batch_committed {
            return Ok(CompactBatchPrepOutcome::Abandon);
          }
          let mut batch_live: HashMap<u64, u64> = HashMap::new();
          for pair in &ref_pairs {
            let Some((_, blob_id, bucket_id, version_seq, key)) =
              decode_pack_obj_ref_key(&pair.key)
            else {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "corrupt PackObjRef key",
              ));
            };
            let Some((hlc_ms, hlc_logical)) = decode_pack_ref_hlc(&pair.val) else {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "corrupt PackObjRef value",
              ));
            };
            push_unique_fence(kv, &mut fence_li, &pair.key)?;
            txn.delete(pair.key.clone())?;
            let Some(needle) = needles.get(&blob_id) else {
              continue;
            };
            let mut still_live = false;
            let vk = object_version_key(bucket_id, &key, hlc_ms, hlc_logical, version_seq);
            if let Some(vraw) = txn.get(&vk, None).await? {
              let mut ver: ObjectVersionRecord = icode::decode(&vraw).map_err(|_| {
                S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord")
              })?;
              if let Some(bref) = ver.blob_ref.as_mut()
                && bref.packed
                && bref.pack_id == old_pack_id
                && bref.blob_id == blob_id
              {
                bref.pack_id = new_pack_id;
                bref.offset = needle.offset;
                bref.len = u64::from(needle.len);
                push_unique_fence(kv, &mut fence_li, &vk)?;
                txn.put(vk, icode::encode(&ver))?;
                still_live = true;
              }
            }
            let cur_key = object_current_key(bucket_id, &key);
            if let Some(craw) = txn.get(&cur_key, None).await? {
              let mut cur: ObjectCurrentRecord = icode::decode(&craw).map_err(|_| {
                S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord")
              })?;
              if cur.version_seq == version_seq
                && let Some(bref) = cur.blob_ref.as_mut()
                && bref.packed
                && bref.pack_id == old_pack_id
                && bref.blob_id == blob_id
              {
                bref.pack_id = new_pack_id;
                bref.offset = needle.offset;
                bref.len = u64::from(needle.len);
                push_unique_fence(kv, &mut fence_li, &cur_key)?;
                txn.put(cur_key, icode::encode(&cur))?;
                still_live = true;
              }
            }
            if !still_live {
              continue;
            }
            batch_live.insert(blob_id, u64::from(needle.len));
            let old_back = pack_backref_key(bucket_id, old_pack_id, blob_id);
            if let Some(back_raw) = txn.get(&old_back, None).await? {
              let mut back: PackBackRefRecord = icode::decode(&back_raw)
                .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PackBackRefRecord"))?;
              back.pack_id = new_pack_id;
              let new_back = pack_backref_key(bucket_id, new_pack_id, blob_id);
              push_unique_fence(kv, &mut fence_li, &old_back)?;
              txn.delete(old_back)?;
              push_unique_fence(kv, &mut fence_li, &new_back)?;
              txn.put(new_back, icode::encode(&back))?;
            }
            let new_ref = pack_obj_ref_key(new_pack_id, blob_id, bucket_id, version_seq, &key);
            push_unique_fence(kv, &mut fence_li, &new_ref)?;
            txn.put(new_ref, pair.val.clone())?;
          }
          // Touch every migrated BlobEntry so concurrent zero-copy CopyObject or Delete conflicts
          // under OCC, keeping only blobs whose BlobEntry is still live inside this transaction.
          let mut live_batch_blobs: HashMap<u64, u64> = HashMap::new();
          if !batch_live.is_empty() {
            let entries: Vec<(u64, u64)> = batch_live.into_iter().collect();
            let bkeys: Vec<Vec<u8>> = entries
              .iter()
              .map(|&(bid, _)| blob_entry_key(bid))
              .collect();
            let bref_li: Vec<&[u8]> = bkeys.iter().map(Vec::as_slice).collect();
            let bvals = txn.batch_get(&bref_li, None).await?;
            for (((bid, len), bkey), braw_opt) in entries.into_iter().zip(bkeys).zip(bvals) {
              push_unique_fence(kv, &mut fence_li, &bkey)?;
              if let Some(braw) = braw_opt {
                txn.put(bkey, braw)?;
                live_batch_blobs.insert(bid, len);
              }
            }
          }
          let mut new_live_zero = false;
          push_unique_fence(kv, &mut fence_li, &new_cat_key)?;
          if !is_final {
            let added_bytes: u64 = live_batch_blobs
              .iter()
              .filter(|&(&bid, _)| !migrated_blobs.contains_key(&bid))
              .map(|(_, &len)| len)
              .sum();
            let base_live = cur_new_cat_opt.as_ref().map_or(0, |cat| cat.live_byte);
            let new_cat = PackCatalogRecord {
              bucket_id: 0,
              pack_id: new_pack_id,
              total_byte,
              live_byte: base_live.saturating_add(added_bytes),
              sealed: false,
            };
            txn.put(new_cat_key.clone(), icode::encode(&new_cat))?;
            let mut counted_blob_li: Vec<u64> = migrated_blobs.keys().copied().collect();
            for &blob_id in live_batch_blobs.keys() {
              if !migrated_blobs.contains_key(&blob_id) {
                counted_blob_li.push(blob_id);
              }
            }
            counted_blob_li.sort_unstable();
            let created_ms = now_ms();
            let mut next_target = target.clone();
            next_target.created_ms = created_ms;
            next_target.counted_blob_li = counted_blob_li;
            target.created_ms = created_ms;
            self.stage_compact_target_update_in_txn(
              kv,
              &mut txn,
              &mut fence_li,
              old_pack_id,
              &next_target,
            )?;
          } else {
            let mut exact_live: u64 = live_batch_blobs.values().copied().sum();
            let prior_only: Vec<(u64, u64)> = migrated_blobs
              .iter()
              .filter(|&(&bid, _)| !live_batch_blobs.contains_key(&bid))
              .map(|(&bid, &len)| (bid, len))
              .collect();
            for chunk in prior_only.chunks(LIVE_BLOB_BATCH_GET) {
              let bkeys: Vec<Vec<u8>> = chunk.iter().map(|&(bid, _)| blob_entry_key(bid)).collect();
              let bref_li: Vec<&[u8]> = bkeys.iter().map(Vec::as_slice).collect();
              let bvals = txn.batch_get(&bref_li, None).await?;
              for (((_, len), bkey), braw_opt) in chunk.iter().zip(bkeys).zip(bvals) {
                push_unique_fence(kv, &mut fence_li, &bkey)?;
                if let Some(braw) = braw_opt {
                  txn.put(bkey, braw)?;
                  exact_live = exact_live.saturating_add(*len);
                }
              }
            }
            if exact_live == 0 {
              new_live_zero = true;
              if any_batch_committed {
                txn.delete(new_cat_key.clone())?;
              }
            } else {
              let new_cat = PackCatalogRecord {
                bucket_id: 0,
                pack_id: new_pack_id,
                total_byte,
                live_byte: exact_live,
                sealed: true,
              };
              txn.put(new_cat_key.clone(), icode::encode(&new_cat))?;
            }
            self.stage_retired_pack_intent_in_txn(kv, &mut txn, &mut fence_li, old_pack_id)?;
            self.stage_compact_target_delete_in_txn(kv, &mut txn, &mut fence_li, old_pack_id)?;
            push_unique_fence(kv, &mut fence_li, &cat_key)?;
            txn.delete(cat_key.clone())?;
          }
          let batch_blobs: Vec<(u64, u64)> = live_batch_blobs.into_iter().collect();
          Ok(CompactBatchPrepOutcome::Ready(CompactBatchPrep {
            fence_li,
            is_final,
            batch_blobs,
            new_live_zero,
          }))
        }
        .await;
        let CompactBatchPrep {
          fence_li,
          is_final,
          batch_blobs,
          new_live_zero,
        } = match prep {
          Ok(CompactBatchPrepOutcome::Ready(res)) => res,
          Ok(CompactBatchPrepOutcome::Abandon) => {
            let _ = txn.rollback().await;
            if !any_batch_committed {
              self
                .discard_uncommitted_compact(&new_key, new_pack_id, old_pack_id, target.generation)
                .await;
            }
            return Ok(None);
          }
          Ok(CompactBatchPrepOutcome::Lost) => {
            let _ = txn.rollback().await;
            return Ok(None);
          }
          Err(err) => {
            let _ = txn.rollback().await;
            if !any_batch_committed {
              self
                .discard_uncommitted_compact(&new_key, new_pack_id, old_pack_id, target.generation)
                .await;
            }
            return Err(err);
          }
        };
        match txn.commit(&fence_li, None).await {
          Ok(_) => {
            any_batch_committed = true;
            migrated_blobs.extend(batch_blobs);
            chunk_committed = true;
            chunk_final = is_final;
            final_new_live_zero = new_live_zero;
            break;
          }
          Err(KvErr::Conflict) => continue,
          Err(err) => {
            if !any_batch_committed {
              self
                .discard_uncommitted_compact(&new_key, new_pack_id, old_pack_id, target.generation)
                .await;
            }
            return Err(err.into());
          }
        }
      }
      if !chunk_committed {
        if !any_batch_committed {
          self
            .discard_uncommitted_compact(&new_key, new_pack_id, old_pack_id, target.generation)
            .await;
        }
        return Err(S3Error::new(
          S3ErrCode::ServiceUnavailable,
          "concurrent pack compaction conflict",
        ));
      }
      if chunk_final {
        break;
      }
    }

    if final_new_live_zero {
      self.reclaim_empty_pack(new_pack_id, &new_key).await?;
      return Ok(None);
    }
    Ok(Some(new_pack_id))
  }
}
