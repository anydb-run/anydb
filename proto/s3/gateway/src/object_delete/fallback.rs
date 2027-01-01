//! Unversioned current-object deletion fallback and version-promotion helpers.

use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord,
  key::{object_current_key, object_version_key},
};
use anydb_spi_kv::{CdcSource, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use super::{
  DeleteCtx, DeleteOutcome,
  cache::{BatchVersionCache, VersionListRow},
  cur_hlc_ms, dec_cur_err, dec_ex_err, dec_ver_err, dec_vm_err, usage_del_delta,
};
use crate::{
  bucket_cfg::BucketVersioningState,
  error::S3Result,
  meta::{
    FenceSet, ObjStatDelta, ObjectExtraMeta, ObjectVersionMeta, OrphanBlob, S3Store,
    StoredVersionId, extra_meta_key, version_list_key, version_meta_key,
  },
  object_version::enforce_delete_lock,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn load_promoted_version(
    &self,
    txn: &B::Txn,
    bucket_id: u64,
    key: &str,
    row: &VersionListRow,
  ) -> S3Result<Option<(ObjectVersionRecord, ObjectVersionMeta)>> {
    let vid = row.version_id();
    let vm_key = version_meta_key(bucket_id, key, &vid);
    let vk = object_version_key(bucket_id, key, row.hlc_ms, row.hlc_logical, row.seq);
    let vals = txn
      .batch_get(&[vm_key.as_slice(), vk.as_slice()], None)
      .await?;
    let Some(vm_raw) = vals.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let vm: ObjectVersionMeta = icode::decode(vm_raw).map_err(|_| dec_vm_err())?;
    let ver = match vals.get(1).and_then(Option::as_deref) {
      Some(vraw) => icode::decode(vraw).map_err(|_| dec_ver_err())?,
      None => ObjectVersionRecord::default(),
    };
    Ok(Some((ver, vm)))
  }

  pub(super) async fn promote_or_clear_current(
    &self,
    txn: &mut B::Txn,
    fences: &mut FenceSet,
    vcache: &mut BatchVersionCache,
    spec: &DeleteCtx<'_>,
    clean_legacy_ex: bool,
  ) -> S3Result<()> {
    let kv = self.plane.store();
    let cur_key = object_current_key(spec.bucket_id, spec.key);
    let ex_key = extra_meta_key(spec.bucket_id, spec.key);
    let next_row = vcache.peek_latest(txn, spec.bucket_id, spec.key).await?;
    fences.push(kv, &cur_key)?;
    if clean_legacy_ex {
      let prev_legacy_ex = match txn.get(&cur_key, None).await? {
        Some(raw) => {
          let cur: ObjectCurrentRecord = icode::decode(&raw).map_err(|_| dec_cur_err())?;
          (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) == 0
        }
        None => false,
      };
      if prev_legacy_ex && txn.get(&ex_key, None).await?.is_some() {
        fences.push(kv, &ex_key)?;
        txn.delete(ex_key)?;
      }
    }
    if let Some(row) = next_row.filter(|r| !r.is_dm) {
      if let Some((next_ver, mut next_vm)) = self
        .load_promoted_version(txn, spec.bucket_id, spec.key, &row)
        .await?
      {
        let next_extra = next_vm.take_hydrated_extra();
        let mut promoted = ObjectCurrentRecord::from_version(next_vm.seq, next_vm.hlc_ms, next_ver);
        promoted.flags |= ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
        promoted.http_meta_raw = icode::encode(&next_extra);
        txn.put(cur_key, icode::encode(&promoted))?;
      }
    } else if txn.get(&cur_key, None).await?.is_some() {
      txn.delete(cur_key)?;
    }
    Ok(())
  }

  pub(super) async fn delete_unversioned_current_in_txn(
    &self,
    txn: &mut B::Txn,
    fences: &mut FenceSet,
    vcache: &mut BatchVersionCache,
    orphan_li: &mut Vec<OrphanBlob>,
    spec: &DeleteCtx<'_>,
  ) -> S3Result<DeleteOutcome> {
    let kv = self.plane.store();
    let cur_key = object_current_key(spec.bucket_id, spec.key);
    let ex_key = extra_meta_key(spec.bucket_id, spec.key);
    let Some(raw) = txn.get(&cur_key, None).await? else {
      return Ok(DeleteOutcome::default());
    };
    let cur: ObjectCurrentRecord = icode::decode(&raw).map_err(|_| dec_cur_err())?;
    let inline_extra = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
    let ex = if inline_extra {
      Some(icode::decode::<ObjectExtraMeta>(&cur.http_meta_raw).map_err(|_| dec_ex_err())?)
    } else if let Some(eraw) = txn.get(&ex_key, None).await? {
      Some(icode::decode::<ObjectExtraMeta>(&eraw).map_err(|_| dec_ex_err())?)
    } else {
      None
    };
    if spec.versioning != BucketVersioningState::Unversioned {
      let is_unv = ex.as_ref().is_some_and(|e| {
        matches!(
          e.stored_version(cur.updated_ms, cur.version_seq),
          StoredVersionId::Unversioned | StoredVersionId::Null
        )
      });
      if !is_unv {
        return Ok(DeleteOutcome::default());
      }
    }
    enforce_delete_lock(spec.bypass_governance, ex.as_ref(), spec.now)?;
    let delta = usage_del_delta(spec.key, cur.size_byte);
    let mut stat_delta = ObjStatDelta::default();
    let vctx = Some((spec.bucket_id, spec.key, cur.version_seq));
    self
      .dec_blob_push_orphan(
        txn,
        fences,
        (orphan_li, &mut stat_delta),
        cur.blob_ref.as_ref(),
        vctx,
      )
      .await?;
    if !inline_extra && ex.is_some() {
      fences.push(kv, &ex_key)?;
      txn.delete(ex_key)?;
    }

    let mut deleted_vl = false;
    if !inline_extra && spec.versioning == BucketVersioningState::Unversioned {
      let null_vm_key = version_meta_key(spec.bucket_id, spec.key, "null");
      if let Some(vm_raw) = txn.get(&null_vm_key, None).await? {
        let vm: ObjectVersionMeta = icode::decode(&vm_raw).map_err(|_| dec_vm_err())?;
        let vk = object_version_key(spec.bucket_id, spec.key, vm.hlc_ms, vm.hlc_logical, vm.seq);
        fences.push(kv, &vk)?;
        if txn.get(&vk, None).await?.is_some() {
          txn.delete(vk)?;
        }
        let vlk = version_list_key(spec.bucket_id, spec.key, vm.hlc_ms, vm.hlc_logical, vm.seq);
        fences.push(kv, &vlk)?;
        txn.delete(vlk.clone())?;
        vcache.mark_deleted(spec.key, vlk);
        fences.push(kv, &null_vm_key)?;
        txn.delete(null_vm_key)?;
        deleted_vl = true;
      }
    }
    let cur_vlk = version_list_key(
      spec.bucket_id,
      spec.key,
      cur_hlc_ms(&cur),
      cur.hlc_logical,
      cur.version_seq,
    );
    let was_latest = if spec.versioning == BucketVersioningState::Unversioned {
      true
    } else {
      vcache
        .peek_latest(txn, spec.bucket_id, spec.key)
        .await?
        .is_none_or(|row| row.vlk == cur_vlk)
    };
    if !deleted_vl {
      fences.push(kv, &cur_vlk)?;
      txn.delete(cur_vlk.clone())?;
      vcache.mark_deleted(spec.key, cur_vlk);
    }
    if spec.versioning == BucketVersioningState::Unversioned {
      fences.push(kv, &cur_key)?;
      txn.delete(cur_key)?;
    } else if was_latest {
      self
        .promote_or_clear_current(txn, fences, vcache, spec, false)
        .await?;
    }
    let event_vid = (spec.versioning != BucketVersioningState::Unversioned).then_some("null");
    self.stage_delete_event(txn, fences, spec, ("delete", cur.size_byte, event_vid))?;
    Ok(DeleteOutcome {
      deleted_version_id: spec.version_id.map(str::to_owned),
      delta,
      stat_delta,
      ..DeleteOutcome::default()
    })
  }
}
