//! Pack volume scan, live needle discovery, and empty pack release helpers.

use core::cell::RefCell;

use anydb_obj_s3::{
  PackCatalogRecord,
  key::{ObjKey as MetaKey, decode_obj_key, pack_catalog_key},
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvPair, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use ihash::{HashSet, HashSetExt};

use super::{super::retired::next_scan_cursor, LIVE_BLOB_BATCH_GET};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  keys::{decode_pack_obj_ref_key, pack_obj_ref_pack_range},
  meta::{ObjStatDelta, S3Store, blob_entry_key, decode_cfg_exact, push_unique_fence},
  pack::PackBatchState,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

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
pub(super) struct CompactClaimGuard<'a> {
  state: &'a RefCell<PackBatchState>,
  old_pack_id: u64,
  token: u64,
}

impl CompactClaimGuard<'_> {
  pub(super) fn token(&self) -> u64 {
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

/// Maximum rows drained from one `PackObjRef` scan page.
const PACK_REF_SCAN_PAGE: usize = 4096;

/// Inputs for copying live needles from an old pack volume into a new one.
pub(super) struct CompactCopyReq<'a> {
  pub(super) old_key: &'a ObjKey,
  pub(super) new_key: &'a ObjKey,
  pub(super) new_pack_id: u64,
  pub(super) live_ids: &'a [u64],
  pub(super) old_pack_id: u64,
}

/// Decodes the 12-byte `(hlc_ms, hlc_logical)` value stored by a `PackObjRef` row.
pub(super) fn decode_pack_ref_hlc(raw: &[u8]) -> Option<(u64, u32)> {
  let ms: [u8; 8] = raw.get(..8)?.try_into().ok()?;
  let logical: [u8; 4] = raw.get(8..12)?.try_into().ok()?;
  Some((u64::from_be_bytes(ms), u32::from_be_bytes(logical)))
}

/// Extracts `(pack_id, total_byte, live_byte)` from one `PackCatalog` KV pair.
pub(super) fn catalog_of(pair: &KvPair) -> S3Result<(u64, u64, u64)> {
  let rec: PackCatalogRecord = decode_cfg_exact(&pair.val)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PackCatalogRecord"))?;
  Ok((rec.pack_id, rec.total_byte, rec.live_byte))
}

/// Labels one `PackCatalog` key by its pack id for diagnostics, falling back to raw key bytes.
pub(super) fn catalog_label(key: &[u8]) -> String {
  match decode_obj_key(key) {
    Ok(MetaKey::PackCatalog { pack_id }) => format!("pack {pack_id}"),
    _ => format!("catalog key {key:02x?}"),
  }
}

/// Merges two sorted `u64` slices into a deduplicated sorted `Vec<u64>` in linear time.
pub(super) fn merge_sorted_unique(lhs: &[u64], rhs: &[u64]) -> Vec<u64> {
  let mut out = Vec::with_capacity(lhs.len() + rhs.len());
  let (mut i, mut j) = (0usize, 0usize);
  let mut push_dedup = |val: u64| {
    if out.last().copied() != Some(val) {
      out.push(val);
    }
  };
  while i < lhs.len() && j < rhs.len() {
    if lhs[i] <= rhs[j] {
      push_dedup(lhs[i]);
      i += 1;
    } else {
      push_dedup(rhs[j]);
      j += 1;
    }
  }
  for &val in &lhs[i..] {
    push_dedup(val);
  }
  for &val in &rhs[j..] {
    push_dedup(val);
  }
  out
}

/// Acquires shared read locks on `entries`' `BlobEntry` keys and returns only live `(blob_id, len)` pairs.
///
/// Returns `Ok(None)` when a concurrent transaction holds a conflicting lock on any `BlobEntry`.
pub(super) async fn check_blobs_with_read_lock<B: KvStore>(
  kv: &B,
  txn: &mut B::Txn,
  fence_li: &mut Vec<ShardFence>,
  entries: &[(u64, u64)],
) -> S3Result<Option<Vec<(u64, u64)>>> {
  let mut live = Vec::with_capacity(entries.len());
  for chunk in entries.chunks(LIVE_BLOB_BATCH_GET) {
    let bkeys: Vec<Vec<u8>> = chunk.iter().map(|&(bid, _)| blob_entry_key(bid)).collect();
    let bref_li: Vec<&[u8]> = bkeys.iter().map(Vec::as_slice).collect();
    for bkey in &bkeys {
      push_unique_fence(kv, fence_li, bkey)?;
    }
    match txn
      .lock_keys(&bref_li, LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await
    {
      Ok(()) => {}
      Err(KvErr::KeyLocked | KvErr::Conflict) => return Ok(None),
      Err(err) => return Err(err.into()),
    }
    // Read the latest committed state under the shared lock so deletes committed after
    // `txn.start_ts()` are observed without rewriting `BlobEntry`.
    let bvals = kv.batch_get(&bref_li, None, None).await?;
    for (&(bid, len), braw_opt) in chunk.iter().zip(bvals) {
      if braw_opt.is_some() {
        live.push((bid, len));
      }
    }
  }
  Ok(Some(live))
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

  pub(super) fn acquire_compact_claim(&self, old_pack_id: u64) -> Option<CompactClaimGuard<'_>> {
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

  pub(super) async fn pack_ref_blob_ids(&self, pack_id: u64) -> S3Result<Vec<u64>> {
    let kv = self.plane.store();
    let (mut rs, re) = pack_obj_ref_pack_range(pack_id);
    let mut seen = HashSet::new();
    let mut cand_ids = Vec::new();
    while rs < re {
      let pairs = kv
        .scan(
          &KeyRange::forward(rs, re.clone(), PACK_REF_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      let next_cursor = next_scan_cursor(&pairs, PACK_REF_SCAN_PAGE);
      for pair in pairs {
        let Some((_, blob_id, ..)) = decode_pack_obj_ref_key(&pair.key) else {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            "corrupt PackObjRef key",
          ));
        };
        if seen.insert(blob_id) {
          cand_ids.push(blob_id);
        }
      }
      let Some(next) = next_cursor else {
        break;
      };
      rs = next;
    }
    Ok(cand_ids)
  }

  pub(super) async fn live_pack_blob_ids(&self, pack_id: u64) -> S3Result<Vec<u64>> {
    let kv = self.plane.store();
    let cand_ids = self.pack_ref_blob_ids(pack_id).await?;
    let mut ids = Vec::new();
    for chunk in cand_ids.chunks(LIVE_BLOB_BATCH_GET) {
      let bkeys: Vec<Vec<u8>> = chunk.iter().map(|&bid| blob_entry_key(bid)).collect();
      let bref_li: Vec<&[u8]> = bkeys.iter().map(Vec::as_slice).collect();
      let vals = kv.batch_get(&bref_li, None, None).await?;
      for (&bid, val_opt) in chunk.iter().zip(vals) {
        if val_opt.is_some() {
          ids.push(bid);
        }
      }
    }
    ids.sort_unstable();
    Ok(ids)
  }

  pub(super) async fn gc_empty_pack_volume(
    &self,
    pack_id: u64,
    pack_key: &ObjKey,
    stale_live_bytes: u64,
  ) -> S3Result<()> {
    let kv = self.plane.store();
    let key = pack_catalog_key(pack_id);
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::IfPresent,
    };
    let deleted_cat = match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => true,
      Err(KvErr::KeyNotFound | KvErr::VersionMismatch) => false,
      Err(err) => return Err(err.into()),
    };
    if deleted_cat && stale_live_bytes > 0 {
      self
        .apply_obj_stat_delta(ObjStatDelta {
          pack_live_delta: -(i64::try_from(stale_live_bytes).unwrap_or(i64::MAX)),
          ..ObjStatDelta::default()
        })
        .await;
    }
    self.reclaim_empty_pack(pack_id, pack_key).await
  }
}
