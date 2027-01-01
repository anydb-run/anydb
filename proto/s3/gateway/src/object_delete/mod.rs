//! S3 single and batch object deletion (`DeleteObject`, `DeleteObjects`) with versioning & Object Lock.

mod cache;

use anydb_obj_s3::{
  BucketEventReq, ObjectCurrentRecord, ObjectVersionRecord, Placement,
  key::{object_current_key, object_version_key},
  stage_bucket_event,
};
use anydb_spi_kv::{CdcSource, KeyVersion, KvErr, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_tenant::ResourceRecord;
use hio::srv::{Ctx, Response, StatusCode};

use self::cache::{BatchVersionCache, VersionListRow};
use crate::{
  auth::{CAP_S3_DELETE, QueryParams, now_ms},
  bucket_cfg::BucketVersioningState,
  checksum::verify_content_md5,
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    FenceSet, GatewayTxnSink, ObjStatDelta, ObjectActionsReq, ObjectExtraMeta, ObjectVersionMeta,
    OrphanBlob, S3Store, StoredVersionId, VersionListEntry, bucket_lifecycle_lock_key,
    eval_auth_decision, extra_meta_key, format_version_id, format_version_id_for, version_list_key,
    version_meta_key,
  },
  object::{build_event_payload, validate_object_key},
  object_version::{enforce_delete_lock, next_version_coords},
  policy_eval::CallerSession,
  usage_ops::UsageDeltaSummary,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::{DeletedXmlEntry, parse_delete_xml, render_delete_objects},
};

#[derive(Default)]
struct DeleteOutcome {
  deleted_version_id: Option<String>,
  delete_marker: bool,
  delete_marker_version_id: Option<String>,
  delta: UsageDeltaSummary,
  stat_delta: ObjStatDelta,
}

fn cur_hlc_ms(cur: &ObjectCurrentRecord) -> u64 {
  if cur.hlc_physical_ms != 0 {
    cur.hlc_physical_ms
  } else {
    cur.updated_ms
  }
}

fn usage_del_delta(key: &str, size_byte: u64) -> UsageDeltaSummary {
  let meta_unit = i64::try_from(key.len()).unwrap_or(0).saturating_add(64);
  UsageDeltaSummary {
    logical_bytes: -(i64::try_from(size_byte).unwrap_or(i64::MAX)),
    obj_cnt: -1,
    meta_bytes: -meta_unit,
  }
}

fn corrupt(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InternalError, msg)
}

fn dec_cur_err() -> S3Error {
  corrupt("corrupt ObjectCurrentRecord")
}
fn dec_ex_err() -> S3Error {
  corrupt("corrupt ObjectExtraMeta")
}
fn dec_vm_err() -> S3Error {
  corrupt("corrupt ObjectVersionMeta")
}
fn dec_ver_err() -> S3Error {
  corrupt("corrupt ObjectVersionRecord")
}

struct DeleteCtx<'a> {
  versioning: BucketVersioningState,
  bucket_id: u64,
  bucket: &'a str,
  key: &'a str,
  version_id: Option<&'a str>,
  bypass_governance: bool,
  now: u64,
  session: &'a AuthSession,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  async fn load_promoted_version(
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
    let vm: ObjectVersionMeta = icode::decode(vm_raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
    let ver = match vals.get(1).and_then(Option::as_deref) {
      Some(vraw) => icode::decode(vraw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionRecord"))?,
      None => ObjectVersionRecord::default(),
    };
    Ok(Some((ver, vm)))
  }

  async fn dec_blob_push_orphan(
    &self,
    txn: &mut B::Txn,
    fences: &mut FenceSet,
    acc: (&mut Vec<OrphanBlob>, &mut ObjStatDelta),
    bref: Option<&anydb_obj_s3::BlobRef>,
    vctx: Option<(u64, &str, u64)>,
  ) -> S3Result<()> {
    let (orphan, dec_delta) = self.dec_blob_ref_for_version_in_txn(txn, fences, bref, vctx).await?;
    acc.1.merge(dec_delta);
    if let Some(ok) = orphan {
      acc.0.push(ok);
    }
    Ok(())
  }

  fn stage_delete_event(
    &self,
    txn: &mut B::Txn,
    fences: &mut FenceSet,
    spec: &DeleteCtx<'_>,
    ev: (&str, u64, Option<&str>),
  ) -> S3Result<()> {
    let mut sink = GatewayTxnSink::new(self.plane.store(), txn, fences);
    let _ = stage_bucket_event(
      &self.plane,
      &mut sink,
      BucketEventReq {
        tenant_id: spec.session.tenant_id,
        bucket: spec.bucket,
        object_key: spec.key,
        event_kind: ev.0,
        payload: build_event_payload(spec.bucket_id, spec.bucket, spec.key, "", ev.1, ev.2),
        ctx: &spec.session.trigger_ctx,
        commit_ts: spec.now,
      },
    )?;
    Ok(())
  }

  async fn delete_unversioned_current_in_txn(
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
    enforce_delete_lock(spec.bypass_governance, ex.as_ref(), spec.now)?;
    let delta = usage_del_delta(spec.key, cur.size_byte);
    let mut stat_delta = ObjStatDelta::default();
    let vctx = Some((spec.bucket_id, spec.key, cur.version_seq));
    self.dec_blob_push_orphan(txn, fences, (orphan_li, &mut stat_delta), cur.blob_ref.as_ref(), vctx).await?;
    fences.push(kv, &cur_key)?;
    txn.delete(cur_key)?;

    let mut deleted_vl = false;
    if !inline_extra {
      if ex.is_some() {
        fences.push(kv, &ex_key)?;
        txn.delete(ex_key)?;
      }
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
    if !deleted_vl {
      let vlk = version_list_key(spec.bucket_id, spec.key, cur_hlc_ms(&cur), cur.hlc_logical, cur.version_seq);
      fences.push(kv, &vlk)?;
      txn.delete(vlk.clone())?;
      vcache.mark_deleted(spec.key, vlk);
    }
    self.stage_delete_event(txn, fences, spec, ("delete", cur.size_byte, None))?;
    Ok(DeleteOutcome {
      deleted_version_id: spec.version_id.map(str::to_owned),
      delta,
      stat_delta,
      ..DeleteOutcome::default()
    })
  }

  async fn delete_single_in_txn(
    &self,
    txn: &mut B::Txn,
    fences: &mut FenceSet,
    vcache: &mut BatchVersionCache,
    orphan_li: &mut Vec<OrphanBlob>,
    spec: DeleteCtx<'_>,
  ) -> S3Result<DeleteOutcome> {
    let kv = self.plane.store();
    let cur_key = object_current_key(spec.bucket_id, spec.key);
    let ex_key = extra_meta_key(spec.bucket_id, spec.key);

    if let Some(vid) = spec.version_id {
      let vm_key = version_meta_key(spec.bucket_id, spec.key, vid);
      let Some(vm_raw) = txn.get(&vm_key, None).await? else {
        if vid == "null" && spec.versioning == BucketVersioningState::Unversioned {
          return self
            .delete_unversioned_current_in_txn(txn, fences, vcache, orphan_li, &spec)
            .await;
        }
        return Ok(DeleteOutcome::default());
      };
      let vm: ObjectVersionMeta = icode::decode(&vm_raw).map_err(|_| dec_vm_err())?;
      if vm.stored_version().format_http().as_deref() != Some(vid) {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "corrupt ObjectVersionMeta version identity mismatch",
        ));
      }
      let deleted_vid =
        format_version_id_for(vm.is_null_version(), vm.hlc_ms, vm.hlc_logical, vm.seq);
      if !vm.is_delete_marker() {
        enforce_delete_lock(spec.bypass_governance, vm.extra.as_ref(), spec.now)?;
      }
      let vk = object_version_key(spec.bucket_id, spec.key, vm.hlc_ms, vm.hlc_logical, vm.seq);
      let vlk = version_list_key(spec.bucket_id, spec.key, vm.hlc_ms, vm.hlc_logical, vm.seq);
      let latest_before = vcache.peek_latest(txn, spec.bucket_id, spec.key).await?;
      let was_latest = latest_before.as_ref().is_some_and(|row| row.vlk == vlk);

      fences.push(kv, &vk)?;
      let mut deleted_size = 0u64;
      let mut stat_delta = ObjStatDelta::default();
      if let Some(vraw) = txn.get(&vk, None).await? {
        let ver: ObjectVersionRecord = icode::decode(&vraw).map_err(|_| dec_ver_err())?;
        if !vm.is_delete_marker() {
          deleted_size = ver.size_byte;
        }
        let vctx = Some((spec.bucket_id, spec.key, vm.seq));
        self.dec_blob_push_orphan(txn, fences, (orphan_li, &mut stat_delta), ver.blob_ref.as_ref(), vctx).await?;
        txn.delete(vk)?;
      }
      fences.push(kv, &vlk)?;
      txn.delete(vlk.clone())?;
      vcache.mark_deleted(spec.key, vlk);
      fences.push(kv, &vm_key)?;
      txn.delete(vm_key)?;

      if was_latest {
        let next_row = vcache.peek_latest(txn, spec.bucket_id, spec.key).await?;
        fences.push(kv, &cur_key)?;
        let prev_legacy_ex = match txn.get(&cur_key, None).await? {
          Some(raw) => icode::decode::<ObjectCurrentRecord>(&raw)
            .is_ok_and(|c| (c.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) == 0),
          None => false,
        };
        if prev_legacy_ex && txn.get(&ex_key, None).await?.is_some() {
          fences.push(kv, &ex_key)?;
          txn.delete(ex_key)?;
        }
        if let Some(row) = next_row.filter(|r| !r.is_dm) {
          if let Some((next_ver, mut next_vm)) =
            self.load_promoted_version(txn, spec.bucket_id, spec.key, &row).await?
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
      }

      let event_vid = (!vm.is_null_version() || spec.versioning != BucketVersioningState::Unversioned)
        .then_some(deleted_vid.as_str());
      self.stage_delete_event(txn, fences, &spec, ("delete", deleted_size, event_vid))?;
      let delta = if vm.is_delete_marker() {
        UsageDeltaSummary::default()
      } else {
        usage_del_delta(spec.key, deleted_size)
      };

      return Ok(DeleteOutcome {
        deleted_version_id: Some(deleted_vid.clone()),
        delete_marker: vm.is_delete_marker(),
        delete_marker_version_id: vm.is_delete_marker().then_some(deleted_vid),
        delta,
        stat_delta,
      });
    }

    if spec.versioning == BucketVersioningState::Unversioned {
      return self
        .delete_unversioned_current_in_txn(txn, fences, vcache, orphan_li, &spec)
        .await;
    }

    // Enabled or Suspended versioning: insert a delete marker and clear `ObjectCurrent`.
    let mut delta = UsageDeltaSummary::default();
    let mut stat_delta = ObjStatDelta::default();
    let mut prev_hlc = 0u64;
    let mut prev_logical = 0u32;
    if let Some(latest_vl) = vcache.peek_latest(txn, spec.bucket_id, spec.key).await? {
      prev_hlc = latest_vl.hlc_ms;
      prev_logical = latest_vl.hlc_logical;
    }
    if spec.versioning == BucketVersioningState::Suspended {
      let null_vm_key = version_meta_key(spec.bucket_id, spec.key, "null");
      if let Some(vm_raw) = txn.get(&null_vm_key, None).await? {
        let old_vm: ObjectVersionMeta = icode::decode(&vm_raw).map_err(|_| dec_vm_err())?;
        if !old_vm.is_delete_marker() {
          enforce_delete_lock(spec.bypass_governance, old_vm.extra.as_ref(), spec.now)?;
        }
        let old_vk = object_version_key(
          spec.bucket_id,
          spec.key,
          old_vm.hlc_ms,
          old_vm.hlc_logical,
          old_vm.seq,
        );
        fences.push(kv, &old_vk)?;
        if let Some(vraw) = txn.get(&old_vk, None).await? {
          let old_ver: ObjectVersionRecord = icode::decode(&vraw).map_err(|_| dec_ver_err())?;
          if !old_vm.is_delete_marker() {
            delta = usage_del_delta(spec.key, old_ver.size_byte);
          }
          let vctx = Some((spec.bucket_id, spec.key, old_vm.seq));
          self.dec_blob_push_orphan(txn, fences, (orphan_li, &mut stat_delta), old_ver.blob_ref.as_ref(), vctx).await?;
        }
        txn.delete(old_vk)?;
        let old_vlk = version_list_key(spec.bucket_id, spec.key, old_vm.hlc_ms, old_vm.hlc_logical, old_vm.seq);
        fences.push(kv, &old_vlk)?;
        txn.delete(old_vlk.clone())?;
        vcache.mark_deleted(spec.key, old_vlk);
        fences.push(kv, &null_vm_key)?;
        txn.delete(null_vm_key)?;
      }
    }

    let mut check_legacy_ex = false;
    if let Some(raw) = txn.get(&cur_key, None).await? {
      let cur: ObjectCurrentRecord = icode::decode(&raw).map_err(|_| dec_cur_err())?;
      let inline_extra = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
      check_legacy_ex = !inline_extra;
      let cur_hlc = cur_hlc_ms(&cur);
      if spec.versioning == BucketVersioningState::Enabled {
        let pvk = object_version_key(spec.bucket_id, spec.key, cur_hlc, cur.hlc_logical, cur.version_seq);
        let cur_unv_ex = if inline_extra {
          let ex: ObjectExtraMeta = icode::decode(&cur.http_meta_raw).map_err(|_| dec_ex_err())?;
          (ex.stored_version(cur.updated_ms, cur.version_seq) == StoredVersionId::Unversioned)
            .then_some(ex)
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
            inline_data: cur.inline_data,
            blob_ref: cur.blob_ref,
            hlc_physical_ms: cur_hlc,
            hlc_logical: cur.hlc_logical,
            ..ObjectVersionRecord::default()
          };
          fences.push(kv, &pvk)?;
          txn.put(pvk, icode::encode(&prev_ver))?;
          let mut prev_vm = ObjectVersionMeta {
            hlc_ms: cur_hlc,
            hlc_logical: cur.hlc_logical,
            seq: cur.version_seq,
            flags: ObjectVersionMeta::pack_flags(false, true),
            extra: None,
          };
          prev_vm.set_stripped_extra(cur_ex);
          let null_vmk = version_meta_key(spec.bucket_id, spec.key, "null");
          fences.push(kv, &null_vmk)?;
          txn.put(null_vmk, icode::encode(&prev_vm))?;
        } else if cur.placement == Placement::Inline
          && !cur.inline_data.is_empty()
          && let Some(pvraw) = txn.get(&pvk, None).await?
        {
          let mut prev_ver: ObjectVersionRecord = icode::decode(&pvraw).map_err(|_| dec_ver_err())?;
          if prev_ver.inline_data.is_empty() {
            prev_ver.inline_data = cur.inline_data;
            prev_ver.is_current = false;
            fences.push(kv, &pvk)?;
            txn.put(pvk, icode::encode(&prev_ver))?;
          }
        }
      }
      if cur.updated_ms > prev_hlc {
        prev_hlc = cur.updated_ms;
        prev_logical = 0;
      }
      fences.push(kv, &cur_key)?;
      txn.delete(cur_key)?;
    }
    if check_legacy_ex && txn.get(&ex_key, None).await?.is_some() {
      fences.push(kv, &ex_key)?;
      txn.delete(ex_key)?;
    }

    let (hlc_ms, hlc_logical, next_seq) = next_version_coords(spec.now, prev_hlc, prev_logical)?;
    let is_null_version = spec.versioning != BucketVersioningState::Enabled;
    let dm_vid = if is_null_version {
      String::from("null")
    } else {
      format_version_id(hlc_ms, hlc_logical, next_seq)
    };
    let dm_ver = ObjectVersionRecord {
      is_current: true,
      placement: Placement::Inline,
      hlc_physical_ms: hlc_ms,
      hlc_logical,
      flags: ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT
        | ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE,
      ..ObjectVersionRecord::default()
    };
    let dm_vk = object_version_key(spec.bucket_id, spec.key, hlc_ms, hlc_logical, next_seq);
    fences.push(kv, &dm_vk)?;
    txn.put(dm_vk, icode::encode(&dm_ver))?;
    let dm_vlist = VersionListEntry {
      flags: VersionListEntry::pack_flags(true, is_null_version),
      ..VersionListEntry::default()
    };
    let dm_vlk = version_list_key(spec.bucket_id, spec.key, hlc_ms, hlc_logical, next_seq);
    fences.push(kv, &dm_vlk)?;
    txn.put(dm_vlk, icode::encode(&dm_vlist))?;
    let dm_vm = ObjectVersionMeta {
      hlc_ms,
      hlc_logical,
      seq: next_seq,
      flags: ObjectVersionMeta::pack_flags(true, is_null_version),
      extra: None,
    };
    let dm_vm_key = version_meta_key(spec.bucket_id, spec.key, &dm_vid);
    fences.push(kv, &dm_vm_key)?;
    txn.put(dm_vm_key, icode::encode(&dm_vm))?;
    self.stage_delete_event(txn, fences, &spec, ("delete_marker_created", 0, Some(&dm_vid)))?;
    Ok(DeleteOutcome {
      delete_marker: true,
      delete_marker_version_id: Some(dm_vid),
      delta,
      stat_delta,
      ..DeleteOutcome::default()
    })
  }

  async fn begin_checked_delete_txn(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    lock_key: &[u8],
    attempt: usize,
  ) -> S3Result<Option<B::Txn>> {
    let txn = match begin_locked_txn(self.plane.store(), &[lock_key], &[]).await {
      Ok(t) => t,
      Err(err) if err.is_retryable() && attempt + 1 < 16 => {
        jitter_backoff_sleep(attempt).await;
        return Ok(None);
      }
      Err(err) => return Err(err),
    };
    if let Err(err) = self.check_locked_bucket(session, res).await {
      should_retry_after_rollback(txn, err, attempt, 16).await?;
      return Ok(None);
    }
    Ok(Some(txn))
  }

  async fn commit_delete_txn(
    &self,
    txn: B::Txn,
    fences: &FenceSet,
    orphan_li: &mut Vec<OrphanBlob>,
    attempt: usize,
  ) -> S3Result<Option<KeyVersion>> {
    if fences.is_empty() {
      txn.rollback().await?;
      return Ok(None);
    }
    match txn.commit(fences.as_slice(), None).await {
      Ok(commit) => Ok(Some(KeyVersion::new(commit.commit_ts))),
      Err(err) if is_retryable_kv_err(&err) && attempt + 1 < 16 => {
        jitter_backoff_sleep(attempt).await;
        Ok(None)
      }
      Err(err) => {
        if err == KvErr::Undetermined {
          let retired = self.retired_object_intents(orphan_li);
          self.note_undetermined_publication(None, retired).await;
          orphan_li.clear();
        }
        Err(err.into())
      }
    }
  }

  /// `DELETE /{bucket}/{key}[?versionId=...]`.
  pub async fn delete_object<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let version_id = query.get("versionId");
    let action = if version_id.is_some() {
      "s3:DeleteObjectVersion"
    } else {
      "s3:DeleteObject"
    };
    let bypass_governance = ctx
      .header("x-amz-bypass-governance-retention")
      .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let res = self
      .authorize_object_actions(
        session,
        ObjectActionsReq {
          bucket,
          key,
          action,
          extra_action: bypass_governance.then_some("s3:BypassGovernanceRetention"),
          cap: CapMask::from_raw(CAP_S3_DELETE),
        },
      )
      .await?;
    let versioning = self.load_versioning_state(res.resource_id).await?;
    let now = now_ms();
    let mut outcome = DeleteOutcome::default();
    let mut orphan_li = Vec::new();
    let lock_key = bucket_lifecycle_lock_key(res.resource_id);
    for attempt in 0..16_usize {
      let Some(mut txn) = self.begin_checked_delete_txn(session, &res, &lock_key, attempt).await? else {
        continue;
      };
      let (mut fences, mut vcache) = (FenceSet::default(), BatchVersionCache::default());
      orphan_li.clear();
      let ctx_req = DeleteCtx {
        versioning,
        bucket_id: res.resource_id,
        bucket,
        key,
        version_id,
        bypass_governance,
        now,
        session,
      };
      outcome = match self
        .delete_single_in_txn(&mut txn, &mut fences, &mut vcache, &mut orphan_li, ctx_req)
        .await
      {
        Ok(o) => o,
        Err(err) => {
          should_retry_after_rollback(txn, err, attempt, 16).await?;
          continue;
        }
      };
      let had_fences = !fences.is_empty();
      match self.commit_delete_txn(txn, &fences, &mut orphan_li, attempt).await? {
        Some(ver) => {
          self.record_delete_usage(session.tenant_id, &res, ver, outcome.delta, now);
          self.apply_obj_stat_delta(outcome.stat_delta).await;
          break;
        }
        None if !had_fences => break,
        None => continue,
      }
    }
    if !orphan_li.is_empty() {
      self.delete_orphan_blobs(orphan_li).await;
    }

    let mut resp = Response::new(StatusCode::NO_CONTENT);
    if outcome.delete_marker {
      resp = resp.header("x-amz-delete-marker", "true");
    }
    if let Some(vid) = outcome
      .delete_marker_version_id
      .or(outcome.deleted_version_id)
    {
      resp = resp.header("x-amz-version-id", vid);
    }
    Ok(resp)
  }

  /// `POST /{bucket}?delete` — batch deletes up to 1000 keys/versions.
  pub async fn delete_objects<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    verify_content_md5(ctx.header("content-md5"), body)?;
    let del_cap = CapMask::from_raw(CAP_S3_DELETE);
    let caller = CallerSession::signed(session);
    let auth = self.prepare_bucket_auth(caller, bucket, del_cap).await?;
    let res = auth.res;
    let req = parse_delete_xml(body)?;
    let versioning = retry_s3_kv(8, || async {
      self.load_versioning_state(res.resource_id).await
    })
    .await?;
    let bypass_governance = ctx
      .header("x-amz-bypass-governance-retention")
      .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let session_has_cap = session.cap_mask.contains(del_cap);

    let mut allowed_targets = Vec::with_capacity(req.target_li.len());
    let mut pre_err_li = Vec::new();
    let eval_perm = |action: &str, key: &str| {
      let d = Self::evaluate_loaded_policy(
        auth.policy_ctx.as_ref(),
        caller,
        bucket,
        action,
        Some(key),
        None,
      );
      eval_auth_decision(d, auth.rbac_ok, session_has_cap)
    };
    for target in &req.target_li {
      validate_object_key(&target.key)?;
      let action = if target.version_id.is_some() {
        "s3:DeleteObjectVersion"
      } else {
        "s3:DeleteObject"
      };
      let ok = eval_perm(action, &target.key)
        && (!bypass_governance || eval_perm("s3:BypassGovernanceRetention", &target.key));
      if ok {
        allowed_targets.push(target);
      } else {
        pre_err_li.push((
          target.key.clone(),
          S3ErrCode::AccessDenied,
          String::from("Access Denied"),
        ));
      }
    }

    let now = now_ms();
    let mut orphan_li = Vec::new();
    let mut deleted_li = Vec::with_capacity(allowed_targets.len());
    let mut err_li = pre_err_li.clone();
    let lock_key = bucket_lifecycle_lock_key(res.resource_id);
    if !allowed_targets.is_empty() {
      'retry: for attempt in 0..16_usize {
        let Some(mut txn) = self
          .begin_checked_delete_txn(session, &res, &lock_key, attempt)
          .await?
        else {
          continue;
        };
        let mut fences = FenceSet::default();
        let mut vcache = BatchVersionCache::default();
        orphan_li.clear();
        deleted_li.clear();
        err_li.clone_from(&pre_err_li);
        let mut total_delta = UsageDeltaSummary::default();
        let mut total_stat_delta = ObjStatDelta::default();

        for target in &allowed_targets {
          let ctx_req = DeleteCtx {
            versioning,
            bucket_id: res.resource_id,
            bucket,
            key: &target.key,
            version_id: target.version_id.as_deref(),
            bypass_governance,
            now,
            session,
          };
          match self
            .delete_single_in_txn(&mut txn, &mut fences, &mut vcache, &mut orphan_li, ctx_req)
            .await
          {
            Ok(outcome) => {
              total_delta.logical_bytes =
                total_delta.logical_bytes.saturating_add(outcome.delta.logical_bytes);
              total_delta.obj_cnt = total_delta.obj_cnt.saturating_add(outcome.delta.obj_cnt);
              total_delta.meta_bytes =
                total_delta.meta_bytes.saturating_add(outcome.delta.meta_bytes);
              total_stat_delta.merge(outcome.stat_delta);
              deleted_li.push(DeletedXmlEntry {
                key: target.key.clone(),
                version_id: outcome.deleted_version_id,
                delete_marker: outcome.delete_marker,
                delete_marker_version_id: outcome.delete_marker_version_id,
              });
            }
            // Only lock denials occur before staging any changes for this key.
            Err(err) if err.code() == S3ErrCode::AccessDenied => {
              err_li.push((target.key.clone(), err.code(), err.message().to_owned()));
            }
            Err(err) => {
              should_retry_after_rollback(txn, err, attempt, 16).await?;
              continue 'retry;
            }
          }
        }
        let had_fences = !fences.is_empty();
        match self
          .commit_delete_txn(txn, &fences, &mut orphan_li, attempt)
          .await?
        {
          Some(ver) => {
            self.record_delete_usage(session.tenant_id, &res, ver, total_delta, now);
            self.apply_obj_stat_delta(total_stat_delta).await;
            break;
          }
          None if !had_fences => break,
          None => continue,
        }
      }
    }
    self.delete_orphan_blobs(orphan_li).await;
    let xml = render_delete_objects(req.quiet, &deleted_li, &err_li);
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }
}
