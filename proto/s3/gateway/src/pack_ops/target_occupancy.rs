//! Target pack occupancy inspection helpers for compaction sweep.

use anydb_obj_s3::{
  PackCatalogRecord,
  key::{pack_catalog_key, pack_obj_ref_pack_range},
};
use anydb_spi_kv::{KeyRange, KvTxn};

use super::target::PackCompactTargetRecord;
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta::decode_cfg_exact,
};

pub(super) enum SweepTombstone {
  Tombstoned(PackCompactTargetRecord),
  SealedTargetDropped,
  Skipped,
}

pub(super) enum TargetPackOccupancy {
  Free,
  Sealed,
  Referenced,
}

pub(super) async fn check_target_pack_occupancy<T: KvTxn>(
  txn: &mut T,
  target_pack_id: u64,
) -> S3Result<TargetPackOccupancy> {
  let cat_key = pack_catalog_key(target_pack_id);
  if let Some(raw) = txn.get(&cat_key, None).await? {
    let cat: PackCatalogRecord = decode_cfg_exact(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PackCatalogRecord"))?;
    return Ok(if cat.sealed {
      TargetPackOccupancy::Sealed
    } else {
      TargetPackOccupancy::Referenced
    });
  }
  let (rs, re) = pack_obj_ref_pack_range(target_pack_id);
  if !txn
    .scan(&KeyRange::forward(rs, re, 1), None)
    .await?
    .is_empty()
  {
    return Ok(TargetPackOccupancy::Referenced);
  }
  Ok(TargetPackOccupancy::Free)
}

pub(super) async fn is_target_pack_free_in_txn<T: KvTxn>(
  txn: &mut T,
  target_pack_id: u64,
) -> S3Result<bool> {
  Ok(matches!(
    check_target_pack_occupancy(txn, target_pack_id).await?,
    TargetPackOccupancy::Free
  ))
}
