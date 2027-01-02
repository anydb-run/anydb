//! In-flight pack compaction target ownership claims and orphan target sweep.

mod occupancy;

use anydb_base::now_ms;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_key, pack_obj_ref_pack_range},
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjStore, ObjStreamStore};
use icode::{Decode, Encode};

use self::occupancy::{
  SweepTombstone, TargetPackOccupancy, check_target_pack_occupancy, is_target_pack_free_in_txn,
};
use super::retired::{PACK_SCAN_PAGE, RETIRED_PACK_GRACE_MS, next_scan_cursor};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  keys::pack_obj_key,
  meta::{S3Store, push_unique_fence},
  pack::pack_writer_known_dropped,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Sub-kind under `OBJ_CLEANUP_PENDING` for in-flight compaction target records.
const CLEANUP_KIND_PACK_TARGET: u8 = 3;
/// Renewal interval for an active compaction target ownership claim.
pub(super) const COMPACT_TARGET_RENEW_MS: u64 = RETIRED_PACK_GRACE_MS / 4;

/// Persisted in-flight compaction target bound to one old pack volume.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub(super) struct PackCompactTargetRecord {
  /// New pack volume allocated for the compaction attempt.
  pub(super) target_pack_id: u64,
  /// Identity of the writer currently owning the compaction attempt.
  pub(super) writer_id: u64,
  /// Registration timestamp in epoch ms.
  pub(super) created_ms: u64,
  /// Sealed new pack volume size in bytes.
  pub(super) total_byte: u64,
  /// Exact needle locators `(blob_id, offset, len)` of the sealed target volume.
  pub(super) needle_li: Vec<(u64, u64, u32)>,
  /// Unique blob ids already counted in the target catalog live byte total.
  pub(super) counted_blob_li: Vec<u64>,
  /// Monotonic ownership generation used to fence stale writers and sweepers.
  pub(super) generation: u64,
}

pub(super) fn compact_target_key(old_pack_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(3 + 8);
  key.extend_from_slice(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET]);
  key.extend_from_slice(&old_pack_id.to_be_bytes());
  key
}

fn compact_target_range() -> (Vec<u8>, Vec<u8>) {
  (
    vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET],
    vec![
      OBJ_PREFIX,
      OBJ_CLEANUP_PENDING,
      CLEANUP_KIND_PACK_TARGET + 1,
    ],
  )
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  pub(super) fn stage_compact_target_delete_in_txn(
    &self,
    kv: &B,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    old_pack_id: u64,
  ) -> S3Result<()> {
    let key = compact_target_key(old_pack_id);
    push_unique_fence(kv, fence_li, &key)?;
    txn.delete(key)?;
    Ok(())
  }

  pub(super) fn stage_compact_target_update_in_txn(
    &self,
    kv: &B,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    old_pack_id: u64,
    rec: &PackCompactTargetRecord,
  ) -> S3Result<()> {
    let key = compact_target_key(old_pack_id);
    push_unique_fence(kv, fence_li, &key)?;
    txn.put(key, icode::encode(rec))?;
    Ok(())
  }

  /// Loads the persisted in-flight target record of `old_pack_id` when present.
  pub(super) async fn load_compact_target(
    &self,
    old_pack_id: u64,
  ) -> S3Result<Option<PackCompactTargetRecord>> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    let Some(raw) = kv.get(&key, None, None).await? else {
      return Ok(None);
    };
    let rec = icode::decode(&raw).map_err(|_| {
      S3Error::new(
        S3ErrCode::InternalError,
        "corrupt pack compaction target record",
      )
    })?;
    Ok(Some(rec))
  }

  /// Returns whether another writer's claim has lost its ownership lease.
  fn compact_target_stale(&self, rec: &PackCompactTargetRecord) -> bool {
    pack_writer_known_dropped(rec.writer_id)
      || now_ms().saturating_sub(rec.created_ms) >= RETIRED_PACK_GRACE_MS
  }

  /// Adopts an existing target record when this writer still owns it or its lease expired.
  pub(super) async fn adopt_compact_target(
    &self,
    old_pack_id: u64,
    rec: &PackCompactTargetRecord,
    local_token: u64,
  ) -> S3Result<Option<PackCompactTargetRecord>> {
    if rec.writer_id == 0 {
      return Ok(None);
    }
    if rec.writer_id == self.writer_id {
      if self
        .pack_acc
        .borrow()
        .compact_claim_conflict(old_pack_id, local_token)
      {
        return Ok(None);
      }
      let mut own = rec.clone();
      if !self.renew_compact_target(old_pack_id, &mut own).await? {
        return Ok(None);
      }
      return Ok(Some(own));
    }
    if !self.compact_target_stale(rec) {
      return Ok(None);
    }
    self.takeover_compact_target(old_pack_id, rec).await
  }

  /// Claims the single in-flight target for `old_pack_id` using an absent-only write.
  pub(super) async fn claim_compact_target(
    &self,
    old_pack_id: u64,
    new_pack_id: u64,
  ) -> S3Result<Option<PackCompactTargetRecord>> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    let rec = PackCompactTargetRecord {
      target_pack_id: new_pack_id,
      writer_id: self.writer_id,
      generation: 1,
      created_ms: now_ms(),
      total_byte: 0,
      needle_li: Vec::new(),
      counted_blob_li: Vec::new(),
    };
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::IfAbsent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => Ok(Some(rec)),
      Err(KvErr::AlreadyExists | KvErr::VersionMismatch) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  /// Takes over an expired claim after a transactionally verified generation match.
  async fn takeover_compact_target(
    &self,
    old_pack_id: u64,
    expected: &PackCompactTargetRecord,
  ) -> S3Result<Option<PackCompactTargetRecord>> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(&key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      let Ok(mut cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      if cur.writer_id == 0
        || cur.writer_id != expected.writer_id
        || cur.generation != expected.generation
        || cur.target_pack_id != expected.target_pack_id
        || !self.compact_target_stale(&cur)
      {
        let _ = txn.rollback().await;
        return Ok(None);
      }
      cur.writer_id = self.writer_id;
      cur.generation = cur.generation.saturating_add(1);
      cur.created_ms = now_ms();
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &key)?;
      txn.put(key.clone(), icode::encode(&cur))?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(Some(cur)),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(None)
  }

  /// Renews this writer's claim timestamp under a transactional writer and generation check.
  pub(super) async fn renew_compact_target(
    &self,
    old_pack_id: u64,
    rec: &mut PackCompactTargetRecord,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(&key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(mut cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if self.writer_id == 0
        || cur.writer_id != self.writer_id
        || cur.generation != rec.generation
        || cur.target_pack_id != rec.target_pack_id
      {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let now = now_ms();
      cur.created_ms = now;
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &key)?;
      txn.put(key.clone(), icode::encode(&cur))?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => {
          rec.created_ms = now;
          return Ok(true);
        }
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }

  /// Persists an owned target record after checking writer, generation, and target in the txn.
  pub(super) async fn save_compact_target(
    &self,
    old_pack_id: u64,
    rec: &PackCompactTargetRecord,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(&key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if self.writer_id == 0
        || cur.writer_id != self.writer_id
        || cur.generation != rec.generation
        || cur.target_pack_id != rec.target_pack_id
      {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &key)?;
      txn.put(key.clone(), icode::encode(rec))?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(true),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }

  /// Tombstones this writer's own claim before deleting its temporary target volume.
  /// Returns the generation of the persisted tombstone on success.
  pub(super) async fn tombstone_owned_compact_target(
    &self,
    old_pack_id: u64,
    generation: u64,
    expected_target_pack_id: u64,
  ) -> S3Result<Option<u64>> {
    let kv = self.plane.store();
    let key = compact_target_key(old_pack_id);
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(&key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      let Ok(mut cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      if self.writer_id == 0
        || cur.writer_id != self.writer_id
        || cur.generation != generation
        || cur.target_pack_id != expected_target_pack_id
      {
        if let Err(err) = txn.rollback().await {
          log::warn!("compact target mismatch rollback failed: {err}");
        }
        return Ok(None);
      }
      if !is_target_pack_free_in_txn(&mut txn, cur.target_pack_id).await? {
        if let Err(err) = txn.rollback().await {
          log::warn!("compact target occupancy rollback failed: {err}");
        }
        return Ok(None);
      }
      cur.writer_id = 0;
      cur.generation = cur.generation.saturating_add(1);
      cur.created_ms = now_ms();
      let tombstone_generation = cur.generation;
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &key)?;
      txn.put(key.clone(), icode::encode(&cur))?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(Some(tombstone_generation)),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(None)
  }

  /// Removes a tombstoned target record only when its generation and target still match.
  pub(super) async fn delete_compact_target(
    &self,
    old_pack_id: u64,
    expected_target_pack_id: u64,
    expected_generation: u64,
  ) -> S3Result<bool> {
    self
      .delete_tombstone_compact_target(
        &compact_target_key(old_pack_id),
        expected_target_pack_id,
        expected_generation,
      )
      .await
  }

  /// Transactionally verifies tombstone owner, target, and generation before removing its key.
  async fn delete_tombstone_compact_target(
    &self,
    target_key: &[u8],
    expected_target_pack_id: u64,
    expected_generation: u64,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(target_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if cur.writer_id != 0
        || cur.target_pack_id != expected_target_pack_id
        || cur.generation != expected_generation
      {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, target_key)?;
      txn.delete(target_key.to_vec())?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(true),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }

  pub(super) async fn sweep_orphan_pack_targets(&self) -> S3Result<usize> {
    let kv = self.plane.store();
    let (mut cursor, end) = compact_target_range();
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
        let rec = match icode::decode::<PackCompactTargetRecord>(&pair.val) {
          Ok(rec) => rec,
          Err(_) => {
            // Keep the corrupt claim key so the fault stays inspectable instead of
            // silently releasing a possibly live compaction target.
            if first_err.is_none() {
              first_err = Some(S3Error::new(
                S3ErrCode::InternalError,
                "corrupt pack compaction target record",
              ));
            }
            continue;
          }
        };
        match self.reclaim_orphan_pack_target(&pair.key, &rec).await {
          Ok(true) => deleted += 1,
          Ok(false) => {}
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err);
            }
          }
        }
      }
      let Some(next) = next_cursor else {
        break;
      };
      cursor = next;
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(deleted)
  }

  async fn reclaim_orphan_pack_target(
    &self,
    target_key: &[u8],
    rec: &PackCompactTargetRecord,
  ) -> S3Result<bool> {
    if rec.writer_id == 0 {
      return self.finish_reclaim_tombstone(target_key, rec).await;
    }
    if self.active_pack_reader_cnt(rec.target_pack_id) > 0 {
      return Ok(false);
    }
    if now_ms().saturating_sub(rec.created_ms) < RETIRED_PACK_GRACE_MS {
      return Ok(false);
    }
    match self.tombstone_sweep_target(target_key, rec).await? {
      SweepTombstone::Tombstoned(tomb) => self.finish_reclaim_tombstone(target_key, &tomb).await,
      SweepTombstone::SealedTargetDropped => Ok(true),
      SweepTombstone::Skipped => Ok(false),
    }
  }

  /// Transactionally converts an expired orphan target claim into a tombstone.
  async fn tombstone_sweep_target(
    &self,
    target_key: &[u8],
    expected: &PackCompactTargetRecord,
  ) -> S3Result<SweepTombstone> {
    let kv = self.plane.store();
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(target_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(SweepTombstone::Skipped);
      };
      let Ok(mut cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        if let Err(err) = txn.rollback().await {
          log::warn!("compact tombstone corrupt rollback failed: {err}");
        }
        return Ok(SweepTombstone::Skipped);
      };
      if cur.writer_id == 0
        || cur.writer_id != expected.writer_id
        || cur.generation != expected.generation
        || cur.target_pack_id != expected.target_pack_id
        || now_ms().saturating_sub(cur.created_ms) < RETIRED_PACK_GRACE_MS
      {
        if let Err(err) = txn.rollback().await {
          log::warn!("compact tombstone stale rollback failed: {err}");
        }
        return Ok(SweepTombstone::Skipped);
      }
      match check_target_pack_occupancy(&mut txn, cur.target_pack_id).await? {
        TargetPackOccupancy::Sealed => {
          let mut fence_li = Vec::new();
          push_unique_fence(kv, &mut fence_li, target_key)?;
          txn.delete(target_key.to_vec())?;
          match txn.commit(&fence_li, None).await {
            Ok(_) => return Ok(SweepTombstone::SealedTargetDropped),
            Err(KvErr::Conflict) => continue,
            Err(err) => return Err(err.into()),
          }
        }
        TargetPackOccupancy::Referenced => {
          if let Err(err) = txn.rollback().await {
            log::warn!("compact tombstone referenced rollback failed: {err}");
          }
          return Ok(SweepTombstone::Skipped);
        }
        TargetPackOccupancy::Free => {}
      }
      if !is_target_pack_free_in_txn(&mut txn, cur.target_pack_id).await? {
        if let Err(err) = txn.rollback().await {
          log::warn!("compact tombstone pack busy rollback failed: {err}");
        }
        return Ok(None);
      }
      cur.writer_id = 0;
      cur.generation = cur.generation.saturating_add(1);
      cur.created_ms = now_ms();
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, target_key)?;
      txn.put(target_key.to_vec(), icode::encode(&cur))?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(SweepTombstone::Tombstoned(cur)),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(SweepTombstone::Skipped)
  }

  /// Drops a tombstoned target record when its target pack catalog became sealed.
  async fn drop_sealed_tombstone_target(
    &self,
    target_key: &[u8],
    rec: &PackCompactTargetRecord,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let cat_key = pack_catalog_key(rec.target_pack_id);
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(target_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if cur.writer_id != 0
        || cur.target_pack_id != rec.target_pack_id
        || cur.generation != rec.generation
      {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let Some(cat_raw) = txn.get(&cat_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(cat) = icode::decode::<PackCatalogRecord>(&cat_raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if !cat.sealed {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, target_key)?;
      txn.delete(target_key.to_vec())?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(true),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }

  /// Completes physical deletion of a tombstoned target volume and its catalog row.
  async fn finish_reclaim_tombstone(
    &self,
    target_key: &[u8],
    rec: &PackCompactTargetRecord,
  ) -> S3Result<bool> {
    if self.active_pack_reader_cnt(rec.target_pack_id) > 0 {
      return Ok(false);
    }
    let kv = self.plane.store();
    let cat_key = pack_catalog_key(rec.target_pack_id);
    let cat_raw = kv.get(&cat_key, None, None).await?;
    if let Some(raw) = &cat_raw {
      let Ok(cat) = icode::decode::<PackCatalogRecord>(raw) else {
        return Ok(false);
      };
      if cat.sealed {
        return self.drop_sealed_tombstone_target(target_key, rec).await;
      }
      if cat.live_byte > 0 {
        return Ok(false);
      }
    }
    let (rs, re) = pack_obj_ref_pack_range(rec.target_pack_id);
    if !kv
      .scan(&KeyRange::forward(rs, re, 1), None, None)
      .await?
      .is_empty()
    {
      return Ok(false);
    }
    let target_obj_key = pack_obj_key(rec.target_pack_id)?;
    match self
      .obj
      .delete_empty_pack(&target_obj_key, DeleteCond::any())
      .await
    {
      Ok(_) | Err(ObjErr::NotFound) => {}
      Err(err) => return Err(err.into()),
    }
    self
      .delete_reclaimed_tombstone_in_txn(target_key, &cat_key, rec)
      .await
  }

  /// Re-verifies the target tombstone and unsealed catalog before deleting both keys.
  async fn delete_reclaimed_tombstone_in_txn(
    &self,
    target_key: &[u8],
    cat_key: &[u8],
    rec: &PackCompactTargetRecord,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    for _attempt in 0..8_u8 {
      let mut txn = kv.begin(None).await?;
      let Some(raw) = txn.get(target_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let Ok(cur) = icode::decode::<PackCompactTargetRecord>(&raw) else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      if cur.writer_id != 0
        || cur.target_pack_id != rec.target_pack_id
        || cur.generation != rec.generation
      {
        if let Err(err) = txn.rollback().await {
          log::warn!("delete reclaimed tombstone mismatch rollback failed: {err}");
        }
        return Ok(false);
      }
      let cat_raw = txn.get(cat_key, None).await?;
      if let Some(cat_raw) = &cat_raw {
        let Ok(cat) = icode::decode::<PackCatalogRecord>(cat_raw) else {
          if let Err(err) = txn.rollback().await {
            log::warn!("delete reclaimed tombstone corrupt cat rollback failed: {err}");
          }
          return Ok(false);
        };
        if cat.sealed || cat.live_byte > 0 {
          if let Err(err) = txn.rollback().await {
            log::warn!("delete reclaimed tombstone busy cat rollback failed: {err}");
          }
          return Ok(false);
        }
      }
      let (rs, re) = pack_obj_ref_pack_range(rec.target_pack_id);
      if !txn
        .scan(&KeyRange::forward(rs, re, 1), None)
        .await?
        .is_empty()
      {
        if let Err(err) = txn.rollback().await {
          log::warn!("delete reclaimed tombstone ref scan rollback failed: {err}");
        }
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, target_key)?;
      push_unique_fence(kv, &mut fence_li, cat_key)?;
      if cat_raw.is_some() {
        txn.delete(cat_key.to_vec())?;
      }
      txn.delete(target_key.to_vec())?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(true),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }
}
