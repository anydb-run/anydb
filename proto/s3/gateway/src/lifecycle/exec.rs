//! Transactional deletion, delete-marker creation, and blob reclamation helpers for lifecycle.

use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord, Placement,
  key::{object_current_key, object_version_key},
};
use anydb_spi_kv::{
  CdcSource, KeyRange, KeyVersion, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{HlcTs, TenantId};
use anydb_tenant::ResourceRecord;

use super::LIFECYCLE_CONFLICT_RETRIES;
use crate::{
  bucket_cfg::BucketVersioningState,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    ObjStatDelta, ObjectExtraMeta, ObjectVersionMeta, OrphanBlob, S3Store, StoredVersionId,
    VersionListEntry, WriteIntentRecord, WriteIntentState, WriteIntentTarget,
    bucket_lifecycle_lock_key, decode_version_list_parts, extra_meta_key, format_version_id,
    format_version_id_for, push_unique_fence, version_list_key, version_list_object_range,
    version_meta_key, write_intent_key,
  },
  multipart_copy::coord_from_obj_key,
  object_version::{enforce_delete_lock, next_version_coords},
  usage_ops::UsageDeltaSummary,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

type RetiredOrphan = (OrphanBlob, Option<Vec<u8>>);

fn delete_usage_delta(key: &str, size_byte: u64) -> UsageDeltaSummary {
  let meta_unit = i64::try_from(key.len()).unwrap_or(0).saturating_add(64);
  UsageDeltaSummary {
    logical_bytes: -(i64::try_from(size_byte).unwrap_or(i64::MAX)),
    obj_cnt: -1,
    meta_bytes: -meta_unit,
  }
}

pub(super) struct ExpireSoleDmReq<'a> {
  pub(super) bucket_id: u64,
  pub(super) key: &'a str,
  pub(super) hlc_ms: u64,
  pub(super) hlc_logical: u32,
  pub(super) seq: u64,
  pub(super) is_null: bool,
}

struct CommitExpiredDeleteReq<'a> {
  owner: Option<&'a (TenantId, ResourceRecord)>,
  commit_ts: HlcTs,
  usage_delta: UsageDeltaSummary,
  stat_delta: ObjStatDelta,
  retired_orphans: Vec<RetiredOrphan>,
  eval_now_ms: u64,
}

pub(super) struct ExpireCurrentReq<'a> {
  pub(super) bucket_id: u64,
  pub(super) owner: Option<&'a (TenantId, ResourceRecord)>,
  pub(super) versioning: BucketVersioningState,
  pub(super) key: &'a str,
  pub(super) prev_hlc: u64,
  pub(super) prev_logical: u32,
  pub(super) expected_seq: u64,
  pub(super) prev_is_null: bool,
  pub(super) eval_now_ms: u64,
}

pub(super) struct DeleteNoncurrentReq<'a> {
  pub(super) bucket_id: u64,
  pub(super) owner: Option<&'a (TenantId, ResourceRecord)>,
  pub(super) key: &'a str,
  pub(super) hlc_ms: u64,
  pub(super) hlc_logical: u32,
  pub(super) seq: u64,
  pub(super) is_null: bool,
  pub(super) is_dm: bool,
  pub(super) eval_now_ms: u64,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  fn stage_retired_intents_in_txn(
    &self,
    kv: &B,
    txn: &mut B::Txn,
    fence_li: &mut Vec<anydb_spi_kv::ShardFence>,
    orphan_li: Vec<OrphanBlob>,
    intent_ts: u64,
  ) -> S3Result<Vec<RetiredOrphan>> {
    let mut out = Vec::with_capacity(orphan_li.len());
    for blob in orphan_li {
      let ikey = if let Some(coord) = coord_from_obj_key(blob.obj_key()) {
        let ikey = write_intent_key(&coord);
        let rec = WriteIntentRecord {
          coord,
          state: WriteIntentState::Revoked,
          target: WriteIntentTarget::RetiredBlob,
          writer_id: self.writer_id,
          paired_key: Vec::new(),
          ref_key: Vec::new(),
          created_ms: intent_ts,
        };
        push_unique_fence(kv, fence_li, &ikey)?;
        txn.put(ikey.clone(), icode::encode(&rec))?;
        Some(ikey)
      } else {
        None
      };
      out.push((blob, ikey));
    }
    Ok(out)
  }

  async fn commit_expired_delete(&self, req: CommitExpiredDeleteReq<'_>) -> S3Result<()> {
    let CommitExpiredDeleteReq {
      owner,
      commit_ts,
      usage_delta,
      stat_delta,
      retired_orphans,
      eval_now_ms,
    } = req;
    if let Some((tenant_id, res)) = owner {
      self.record_delete_usage(
        *tenant_id,
        res,
        KeyVersion::new(commit_ts),
        usage_delta,
        eval_now_ms,
      );
    }
    self.apply_obj_stat_delta(stat_delta).await;
    self.delete_retired_orphans(retired_orphans).await
  }

  pub(super) async fn delete_expired_unversioned_key(
    &self,
    bucket_id: u64,
    owner: Option<&(TenantId, ResourceRecord)>,
    key: &str,
    expected_seq: u64,
    eval_now_ms: u64,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let ex_key = extra_meta_key(bucket_id, key);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    for _ in 0..LIFECYCLE_CONFLICT_RETRIES {
      let mut txn = kv.begin(None).await?;
      txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Shared,
          LockWaitPolicy::Block,
          None,
        )
        .await?;
      let Some(cur_raw) = txn.get(&cur_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let cur: ObjectCurrentRecord = icode::decode(&cur_raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
      if cur.version_seq != expected_seq {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let inline_extra = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
      let ex = if inline_extra {
        Some(
          icode::decode::<ObjectExtraMeta>(&cur.http_meta_raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
        )
      } else {
        match txn.get(&ex_key, None).await? {
          Some(eraw) => Some(
            icode::decode::<ObjectExtraMeta>(&eraw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
          ),
          None => None,
        }
      };
      if enforce_delete_lock(false, ex.as_ref(), eval_now_ms).is_err() {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      let mut orphan_li = Vec::new();
      let vctx = Some((bucket_id, key, cur.version_seq));
      let (orphan, stat_delta) = self
        .dec_blob_ref_for_version_in_txn(&mut txn, &mut fence_li, cur.blob_ref.as_ref(), vctx)
        .await?;
      if let Some(ok) = orphan {
        orphan_li.push(ok);
      }
      let cur_hlc_ms = if cur.hlc_physical_ms != 0 {
        cur.hlc_physical_ms
      } else {
        cur.updated_ms
      };
      let vl_key = version_list_key(bucket_id, key, cur_hlc_ms, cur.hlc_logical, cur.version_seq);
      if txn.get(&vl_key, None).await?.is_some() {
        push_unique_fence(kv, &mut fence_li, &vl_key)?;
        txn.delete(vl_key)?;
      }
      if !inline_extra {
        let vmk = version_meta_key(bucket_id, key, "null");
        if let Some(vm_raw) = txn.get(&vmk, None).await? {
          let vm: ObjectVersionMeta = icode::decode(&vm_raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
          let vk = object_version_key(bucket_id, key, vm.hlc_ms, vm.hlc_logical, vm.seq);
          if txn.get(&vk, None).await?.is_some() {
            push_unique_fence(kv, &mut fence_li, &vk)?;
            txn.delete(vk)?;
          }
          push_unique_fence(kv, &mut fence_li, &vmk)?;
          txn.delete(vmk)?;
        }
      }
      push_unique_fence(kv, &mut fence_li, &cur_key)?;
      txn.delete(cur_key.clone())?;
      if !inline_extra && ex.is_some() {
        push_unique_fence(kv, &mut fence_li, &ex_key)?;
        txn.delete(ex_key.clone())?;
      }
      let usage_delta = delete_usage_delta(key, cur.size_byte);
      let retired_orphans =
        self.stage_retired_intents_in_txn(kv, &mut txn, &mut fence_li, orphan_li, eval_now_ms)?;
      match txn.commit(&fence_li, None).await {
        Ok(commit) => {
          self
            .commit_expired_delete(CommitExpiredDeleteReq {
              owner,
              commit_ts: commit.commit_ts,
              usage_delta,
              stat_delta,
              retired_orphans,
              eval_now_ms,
            })
            .await?;
          return Ok(true);
        }
        Err(KvErr::Conflict) => continue,
        Err(err) => {
          if err == KvErr::Undetermined {
            let blobs: Vec<OrphanBlob> = retired_orphans.into_iter().map(|(b, _)| b).collect();
            let retired = self.retired_object_intents(&blobs);
            self.note_undetermined_publication(None, retired).await;
            return Ok(false);
          }
          return Err(err.into());
        }
      }
    }
    Ok(false)
  }

  pub(super) async fn expire_sole_delete_marker(&self, req: ExpireSoleDmReq<'_>) -> S3Result<bool> {
    let ExpireSoleDmReq {
      bucket_id,
      key,
      hlc_ms,
      hlc_logical,
      seq,
      is_null,
    } = req;
    let kv = self.plane.store();
    let (vs, ve) = version_list_object_range(bucket_id, key);
    let vid = format_version_id_for(is_null, hlc_ms, hlc_logical, seq);
    let vk = object_version_key(bucket_id, key, hlc_ms, hlc_logical, seq);
    let vlk = version_list_key(bucket_id, key, hlc_ms, hlc_logical, seq);
    let vmk = version_meta_key(bucket_id, key, &vid);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    for _ in 0..LIFECYCLE_CONFLICT_RETRIES {
      let mut txn = kv.begin(None).await?;
      txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Shared,
          LockWaitPolicy::Block,
          None,
        )
        .await?;
      let rows = txn
        .scan(&KeyRange::forward(vs.clone(), ve.clone(), 2), None)
        .await?;
      if rows.len() != 1 || rows[0].key != vlk {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::with_capacity(3);
      push_unique_fence(kv, &mut fence_li, &vk)?;
      push_unique_fence(kv, &mut fence_li, &vlk)?;
      push_unique_fence(kv, &mut fence_li, &vmk)?;
      if txn.get(&vk, None).await?.is_some() {
        txn.delete(vk.clone())?;
      }
      txn.delete(vlk.clone())?;
      if txn.get(&vmk, None).await?.is_some() {
        txn.delete(vmk.clone())?;
      }
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(true),
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }

  pub(super) async fn expire_current_with_delete_marker(
    &self,
    req: ExpireCurrentReq<'_>,
  ) -> S3Result<bool> {
    let ExpireCurrentReq {
      bucket_id,
      owner,
      versioning,
      key,
      prev_hlc,
      prev_logical,
      expected_seq,
      prev_is_null,
      eval_now_ms,
    } = req;
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let ex_key = extra_meta_key(bucket_id, key);
    let prev_vid = format_version_id_for(prev_is_null, prev_hlc, prev_logical, expected_seq);
    let prev_vmk = version_meta_key(bucket_id, key, &prev_vid);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);

    for _ in 0..LIFECYCLE_CONFLICT_RETRIES {
      let mut txn = kv.begin(None).await?;
      txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Shared,
          LockWaitPolicy::Block,
          None,
        )
        .await?;
      let Some(cur_raw) = txn.get(&cur_key, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let cur: ObjectCurrentRecord = icode::decode(&cur_raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
      if cur.version_seq != expected_seq {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let inline_extra = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
      let inline_ex = if inline_extra {
        Some(
          icode::decode::<ObjectExtraMeta>(&cur.http_meta_raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
        )
      } else {
        None
      };
      let extra_for_lock = if let Some(vm_raw) = txn.get(&prev_vmk, None).await? {
        let vm: ObjectVersionMeta = icode::decode(&vm_raw)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
        vm.extra
      } else if inline_ex.is_some() {
        inline_ex.clone()
      } else if let Some(eraw) = txn.get(&ex_key, None).await? {
        Some(
          icode::decode::<ObjectExtraMeta>(&eraw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
        )
      } else {
        None
      };
      if enforce_delete_lock(false, extra_for_lock.as_ref(), eval_now_ms).is_err() {
        let _ = txn.rollback().await;
        return Ok(false);
      }

      let mut fence_li = Vec::new();
      let mut orphan_li = Vec::new();
      let mut stat_delta = ObjStatDelta::default();
      let mut usage_delta = UsageDeltaSummary::default();
      if versioning == BucketVersioningState::Enabled
        || (versioning == BucketVersioningState::Suspended && !prev_is_null)
      {
        let pvk = object_version_key(bucket_id, key, prev_hlc, prev_logical, expected_seq);
        let cur_unv_ex = if versioning == BucketVersioningState::Enabled {
          inline_ex.filter(|e| {
            e.stored_version(cur.updated_ms, expected_seq) == StoredVersionId::Unversioned
          })
        } else {
          None
        };
        if let Some(cur_ex) = cur_unv_ex
          && txn.get(&pvk, None).await?.is_none()
        {
          let prev_ver = ObjectVersionRecord {
            size_byte: cur.size_byte,
            etag: cur.etag,
            multipart_parts: cur.multipart_parts,
            is_current: false,
            placement: cur.placement,
            inline_data: cur.inline_data.clone(),
            blob_ref: cur.blob_ref.clone(),
            hlc_physical_ms: prev_hlc,
            hlc_logical: prev_logical,
            ..ObjectVersionRecord::default()
          };
          push_unique_fence(kv, &mut fence_li, &pvk)?;
          txn.put(pvk, icode::encode(&prev_ver))?;
          let mut prev_vm = ObjectVersionMeta {
            hlc_ms: prev_hlc,
            hlc_logical: prev_logical,
            seq: expected_seq,
            flags: ObjectVersionMeta::pack_flags(false, true),
            extra: None,
          };
          prev_vm.set_stripped_extra(cur_ex);
          push_unique_fence(kv, &mut fence_li, &prev_vmk)?;
          txn.put(prev_vmk.clone(), icode::encode(&prev_vm))?;
        } else if cur.placement == Placement::Inline
          && !cur.inline_data.is_empty()
          && let Some(pvraw) = txn.get(&pvk, None).await?
        {
          let mut prev_ver: ObjectVersionRecord = icode::decode(&pvraw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord"))?;
          if prev_ver.inline_data.is_empty() {
            prev_ver.inline_data = cur.inline_data;
            prev_ver.is_current = false;
            push_unique_fence(kv, &mut fence_li, &pvk)?;
            txn.put(pvk, icode::encode(&prev_ver))?;
          }
        }
      } else if versioning == BucketVersioningState::Suspended && prev_is_null {
        let old_vk = object_version_key(bucket_id, key, prev_hlc, prev_logical, expected_seq);
        if let Some(old_vraw) = txn.get(&old_vk, None).await? {
          let old_ver: ObjectVersionRecord = icode::decode(&old_vraw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord"))?;
          if (old_ver.flags & ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE) == 0 {
            usage_delta = delete_usage_delta(key, old_ver.size_byte);
          }
          let vctx = Some((bucket_id, key, expected_seq));
          let (orphan, dec_delta) = self
            .dec_blob_ref_for_version_in_txn(
              &mut txn,
              &mut fence_li,
              old_ver.blob_ref.as_ref(),
              vctx,
            )
            .await?;
          stat_delta.merge(dec_delta);
          if let Some(ok) = orphan {
            orphan_li.push(ok);
          }
          push_unique_fence(kv, &mut fence_li, &old_vk)?;
          txn.delete(old_vk)?;
        } else {
          // Pre-transition 2-key Unversioned object has no 0x11 record; release from cur (0x10).
          if (cur.flags & ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE) == 0 {
            usage_delta = delete_usage_delta(key, cur.size_byte);
          }
          let vctx = Some((bucket_id, key, expected_seq));
          let (orphan, dec_delta) = self
            .dec_blob_ref_for_version_in_txn(&mut txn, &mut fence_li, cur.blob_ref.as_ref(), vctx)
            .await?;
          stat_delta.merge(dec_delta);
          if let Some(ok) = orphan {
            orphan_li.push(ok);
          }
        }
        let old_vlk = version_list_key(bucket_id, key, prev_hlc, prev_logical, expected_seq);
        push_unique_fence(kv, &mut fence_li, &old_vlk)?;
        txn.delete(old_vlk)?;
        if txn.get(&prev_vmk, None).await?.is_some() {
          push_unique_fence(kv, &mut fence_li, &prev_vmk)?;
          txn.delete(prev_vmk.clone())?;
        }
      }
      push_unique_fence(kv, &mut fence_li, &cur_key)?;
      txn.delete(cur_key.clone())?;
      if !inline_extra && txn.get(&ex_key, None).await?.is_some() {
        push_unique_fence(kv, &mut fence_li, &ex_key)?;
        txn.delete(ex_key.clone())?;
      }

      let (hlc_ms, hlc_logical, next_seq) =
        next_version_coords(eval_now_ms, prev_hlc, prev_logical)?;
      let is_null_version = versioning != BucketVersioningState::Enabled;
      let dm_vid = if is_null_version {
        String::from("null")
      } else {
        format_version_id(hlc_ms, hlc_logical, next_seq)
      };
      let dm_ver = ObjectVersionRecord {
        size_byte: 0,
        etag: [0u8; 16],
        multipart_parts: 0,
        is_current: true,
        placement: Placement::Inline,
        hlc_physical_ms: hlc_ms,
        hlc_logical,
        flags: ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT
          | ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE,
        ..ObjectVersionRecord::default()
      };
      let dm_vk = object_version_key(bucket_id, key, hlc_ms, hlc_logical, next_seq);
      push_unique_fence(kv, &mut fence_li, &dm_vk)?;
      txn.put(dm_vk, icode::encode(&dm_ver))?;
      let dm_vlist = VersionListEntry {
        flags: VersionListEntry::pack_flags(true, is_null_version),
        size_byte: 0,
        etag: [0u8; 16],
        multipart_parts: 0,
      };
      let dm_vlk = version_list_key(bucket_id, key, hlc_ms, hlc_logical, next_seq);
      push_unique_fence(kv, &mut fence_li, &dm_vlk)?;
      txn.put(dm_vlk, icode::encode(&dm_vlist))?;
      let dm_vm = ObjectVersionMeta {
        hlc_ms,
        hlc_logical,
        seq: next_seq,
        flags: ObjectVersionMeta::pack_flags(true, is_null_version),
        extra: None,
      };
      let dm_vm_key = version_meta_key(bucket_id, key, &dm_vid);
      push_unique_fence(kv, &mut fence_li, &dm_vm_key)?;
      txn.put(dm_vm_key, icode::encode(&dm_vm))?;
      let retired_orphans =
        self.stage_retired_intents_in_txn(kv, &mut txn, &mut fence_li, orphan_li, eval_now_ms)?;

      match txn.commit(&fence_li, None).await {
        Ok(commit) => {
          self
            .commit_expired_delete(CommitExpiredDeleteReq {
              owner,
              commit_ts: commit.commit_ts,
              usage_delta,
              stat_delta,
              retired_orphans,
              eval_now_ms,
            })
            .await?;
          return Ok(true);
        }
        Err(KvErr::Conflict) => continue,
        Err(err) => {
          if err == KvErr::Undetermined {
            let blobs: Vec<OrphanBlob> = retired_orphans.into_iter().map(|(b, _)| b).collect();
            let retired = self.retired_object_intents(&blobs);
            self.note_undetermined_publication(None, retired).await;
            return Ok(false);
          }
          return Err(err.into());
        }
      }
    }
    Ok(false)
  }

  pub(super) async fn delete_expired_noncurrent_version(
    &self,
    req: DeleteNoncurrentReq<'_>,
  ) -> S3Result<bool> {
    let DeleteNoncurrentReq {
      bucket_id,
      owner,
      key,
      hlc_ms,
      hlc_logical,
      seq,
      is_null,
      is_dm,
      eval_now_ms,
    } = req;
    let kv = self.plane.store();
    let vid = format_version_id_for(is_null, hlc_ms, hlc_logical, seq);
    let vk = object_version_key(bucket_id, key, hlc_ms, hlc_logical, seq);
    let vlk = version_list_key(bucket_id, key, hlc_ms, hlc_logical, seq);
    let vmk = version_meta_key(bucket_id, key, &vid);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);

    for _ in 0..LIFECYCLE_CONFLICT_RETRIES {
      let mut txn = kv.begin(None).await?;
      txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Shared,
          LockWaitPolicy::Block,
          None,
        )
        .await?;
      let Some(vm_raw) = txn.get(&vmk, None).await? else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      let vm: ObjectVersionMeta = icode::decode(&vm_raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
      if !is_dm && enforce_delete_lock(false, vm.extra.as_ref(), eval_now_ms).is_err() {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::new();
      let mut orphan_li = Vec::new();
      let mut stat_delta = ObjStatDelta::default();
      let mut usage_delta = UsageDeltaSummary::default();
      if let Some(vraw) = txn.get(&vk, None).await? {
        let ver: ObjectVersionRecord = icode::decode(&vraw)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord"))?;
        let flagged_current =
          ver.is_current || (ver.flags & ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT) != 0;
        let cur_key = object_current_key(bucket_id, key);
        let current_seq = match txn.get(&cur_key, None).await? {
          Some(cur_raw) => {
            let cur: ObjectCurrentRecord = icode::decode(&cur_raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
            Some(cur.version_seq)
          }
          None => None,
        };
        // When the current record is absent (for example a delete marker is current),
        // resolve the current version from the latest version-list entry instead of stale flags.
        let is_current = if let Some(cur_seq) = current_seq {
          cur_seq == seq
        } else {
          let (vs, ve) = version_list_object_range(bucket_id, key);
          let latest = txn.scan(&KeyRange::forward(vs, ve, 1), None).await?;
          match latest.first() {
            Some(row) => decode_version_list_parts(&row.key)
              .is_some_and(|(_, _, _, _, latest_seq)| latest_seq == seq),
            None => flagged_current,
          }
        };
        if is_current {
          let _ = txn.rollback().await;
          return Ok(false);
        }
        if !is_dm && (ver.flags & ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE) == 0 {
          usage_delta = delete_usage_delta(key, ver.size_byte);
        }
        let vctx = Some((bucket_id, key, seq));
        let (orphan, dec_delta) = self
          .dec_blob_ref_for_version_in_txn(&mut txn, &mut fence_li, ver.blob_ref.as_ref(), vctx)
          .await?;
        stat_delta.merge(dec_delta);
        if let Some(ok) = orphan {
          orphan_li.push(ok);
        }
        push_unique_fence(kv, &mut fence_li, &vk)?;
        txn.delete(vk.clone())?;
      }
      push_unique_fence(kv, &mut fence_li, &vlk)?;
      txn.delete(vlk.clone())?;
      push_unique_fence(kv, &mut fence_li, &vmk)?;
      txn.delete(vmk.clone())?;
      let retired_orphans =
        self.stage_retired_intents_in_txn(kv, &mut txn, &mut fence_li, orphan_li, eval_now_ms)?;

      match txn.commit(&fence_li, None).await {
        Ok(commit) => {
          self
            .commit_expired_delete(CommitExpiredDeleteReq {
              owner,
              commit_ts: commit.commit_ts,
              usage_delta,
              stat_delta,
              retired_orphans,
              eval_now_ms,
            })
            .await?;
          return Ok(true);
        }
        Err(KvErr::Conflict) => continue,
        Err(err) => {
          if err == KvErr::Undetermined {
            let blobs: Vec<OrphanBlob> = retired_orphans.into_iter().map(|(b, _)| b).collect();
            let retired = self.retired_object_intents(&blobs);
            self.note_undetermined_publication(None, retired).await;
            return Ok(false);
          }
          return Err(err.into());
        }
      }
    }
    Ok(false)
  }
}
