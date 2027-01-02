//! Versioned and unversioned object metadata/data write transactions.

use anydb_obj_s3::{
  BlobRef, BucketEventReq, ObjectCurrentRecord, ObjectVersionRecord, Placement,
  key::{object_current_key, object_version_key},
  stage_bucket_event,
};
use anydb_spi_kv::{CdcSource, KeyRange, KeyVersion, KvPair, KvStore, KvTxn, ShardFence};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::ResourceRecord;
use hio::srv::Response;
use hio_exec::try_join;

use super::{ExtractedHeaders, denied, enforce_delete_lock, internal};
use crate::{
  bucket_cfg::{
    BucketEncryptionConfig, BucketVersioningState, CFG_ENCRYPTION, CFG_OBJECT_LOCK, CFG_VERSIONING,
    ObjectLockConfig,
  },
  checksum::{SseEnvScope, SseTargetScope, apply_checksum_header},
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  meta::{
    BlobEntry, ChecksumDigest, GatewayTxnSink, ObjStatDelta, ObjectExtraMeta, ObjectVersionMeta,
    OrphanBlob, S3Store, SseAlg, SseCAlg, SseMeta, StoredVersionId, VersionListEntry,
    blob_entry_key, bucket_cfg_key, decode_cfg_exact, decode_row_exact, decode_version_list_parts,
    push_unique_fence, validate_placement_extra_pair, version_list_key, version_list_object_range,
    version_meta_key,
  },
  multipart::apply_sse_headers,
  object::{build_event_payload, check_current_write_preconditions},
  pack::PackRefWrite,
  usage_ops::UsageDeltaSummary,
  usage_quota::{S3BucketQuotaCfg, S3QuotaLeaseSpi, S3UsageSink},
};

pub(crate) struct WriteObjectSpec<'a> {
  pub versioning: BucketVersioningState,
  pub bucket_id: u64,
  pub bucket: &'a str,
  pub key: &'a str,
  pub now: u64,
  pub size_byte: u64,
  pub etag: [u8; 16],
  pub multipart_parts: u32,
  pub placement: Placement,
  pub inline_data: Vec<u8>,
  pub blob_ref: Option<BlobRef>,
  pub new_blob_entry: Option<BlobEntry>,
  pub extra_rec: ObjectExtraMeta,
  pub preferred_kek_id: u32,
  pub sse_dek: Option<[u8; 32]>,
  pub prev_cur: Option<&'a ObjectCurrentRecord>,
  pub write_cur_cond: anydb_spi_kv::WriteCond,
  pub session: &'a AuthSession,
  pub event_kind: &'a str,
  pub etag_str: &'a str,
}

pub(crate) struct WriteObjectOutcome {
  pub version_id: Option<String>,
  pub orphan_blobs: Vec<OrphanBlob>,
  pub delta: UsageDeltaSummary,
  pub stat_delta: ObjStatDelta,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn load_bucket_write_cfgs(
    &self,
    bucket_id: u64,
  ) -> S3Result<(
    BucketVersioningState,
    Option<ObjectLockConfig>,
    Option<BucketEncryptionConfig>,
  )> {
    let k_ver = bucket_cfg_key(bucket_id, CFG_VERSIONING);
    let k_lock = bucket_cfg_key(bucket_id, CFG_OBJECT_LOCK);
    let k_enc = bucket_cfg_key(bucket_id, CFG_ENCRYPTION);
    let mut vals = self
      .plane
      .store()
      .batch_get(&[&k_ver, &k_lock, &k_enc], None, None)
      .await?
      .into_iter();
    let ver = match vals.next().flatten() {
      Some(raw) => decode_cfg_exact::<BucketVersioningState>(&raw)
        .map_err(|_| internal("corrupt bucket configuration"))?,
      None => BucketVersioningState::Unversioned,
    };
    let lock = match vals.next().flatten() {
      Some(raw) => Some(
        decode_cfg_exact::<ObjectLockConfig>(&raw)
          .map_err(|_| internal("corrupt bucket configuration"))?,
      ),
      None => None,
    };
    let enc = match vals.next().flatten() {
      Some(raw) => Some(
        decode_cfg_exact::<BucketEncryptionConfig>(&raw)
          .map_err(|_| internal("corrupt bucket configuration"))?,
      ),
      None => None,
    };
    Ok((ver, lock, enc))
  }

  /// Fetches `(versioning, lock_cfg, enc_cfg)` and `CFG_QUOTA` in one parallel round-trip,
  /// overlapping `load_current_record_only` when conditional headers are present.
  pub(crate) async fn prefetch_put_state(
    &self,
    bucket_id: u64,
    incarnation: u64,
    key: &str,
    if_match: Option<&str>,
    if_none_match: Option<&str>,
  ) -> S3Result<(
    Option<Option<(ObjectCurrentRecord, Option<ObjectExtraMeta>)>>,
    (
      BucketVersioningState,
      Option<ObjectLockConfig>,
      Option<BucketEncryptionConfig>,
    ),
    Option<(S3BucketQuotaCfg, KeyVersion)>,
  )> {
    let fetch_cfgs = || async {
      try_join(
        retry_s3_kv(8, || async { self.load_bucket_write_cfgs(bucket_id).await }),
        retry_s3_kv(8, || async {
          self.load_quota_cfg_versioned(bucket_id, incarnation).await
        }),
      )
      .await
    };
    if if_match.is_some() || if_none_match.is_some() {
      let (loaded, (cfgs, quota_cfg)) =
        try_join(self.load_current_record_only(bucket_id, key), fetch_cfgs()).await?;
      check_current_write_preconditions(loaded.as_ref(), if_match, if_none_match)?;
      Ok((Some(loaded.map(|c| (c, None))), cfgs, quota_cfg))
    } else {
      let (cfgs, quota_cfg) = fetch_cfgs().await?;
      Ok((None, cfgs, quota_cfg))
    }
  }

  /// Resolves either current object or an explicit `versionId`. Returns `(cur, extra, is_delete_marker)`.
  pub(crate) async fn load_object_by_version(
    &self,
    bucket_id: u64,
    key: &str,
    version_id: Option<&str>,
  ) -> S3Result<Option<(ObjectCurrentRecord, Option<ObjectExtraMeta>, bool)>> {
    let kv = self.plane.store();
    if let Some(vid) = version_id {
      let vm_key = version_meta_key(bucket_id, key, vid);
      let Some(vm_ver) = kv.get_versioned(&vm_key, None, None).await? else {
        if vid == "null"
          && let Some((cur, ex_opt)) = self.load_current_object(bucket_id, key).await?
        {
          let is_unversioned = match ex_opt.as_ref() {
            Some(ex) => {
              ex.stored_version(cur.updated_ms, cur.version_seq) == StoredVersionId::Unversioned
            }
            None => {
              self.load_versioning_state(bucket_id).await? == BucketVersioningState::Unversioned
            }
          };
          if is_unversioned {
            let mut ex = ex_opt.unwrap_or_default();
            ex.set_version_kind(StoredVersionId::Null);
            return Ok(Some((cur, Some(ex), false)));
          }
        }
        return Err(S3Error::new(
          S3ErrCode::NoSuchVersion,
          "specified versionId does not exist",
        ));
      };
      let mut vm: ObjectVersionMeta =
        decode_row_exact(&vm_ver.val).map_err(|_| internal("corrupt ObjectVersionMeta"))?;
      if vm.stored_version().format_http().as_deref() != Some(vid) {
        return Err(denied("ObjectVersionMeta version identity mismatch"));
      }
      if vm.is_delete_marker() {
        let mut extra = ObjectExtraMeta::default();
        extra.set_version_kind(vm.stored_version());
        let cur = ObjectCurrentRecord {
          version_seq: vm.seq,
          size_byte: 0,
          etag: [0u8; 16],
          multipart_parts: 0,
          placement: Placement::Inline,
          updated_ms: vm.hlc_ms,
          hlc_physical_ms: vm.hlc_ms,
          hlc_logical: vm.hlc_logical,
          flags: ObjectCurrentRecord::OBJECT_FLAG_IS_TOMBSTONE,
          ..ObjectCurrentRecord::default()
        };
        return Ok(Some((cur, Some(extra), true)));
      }
      let vk = object_version_key(bucket_id, key, vm.hlc_ms, vm.hlc_logical, vm.seq);
      let Some(vraw) = kv.get(&vk, None, None).await? else {
        return Err(S3Error::new(
          S3ErrCode::NoSuchVersion,
          "version data row missing",
        ));
      };
      let mut ver: ObjectVersionRecord =
        decode_row_exact(&vraw).map_err(|_| internal("corrupt ObjectVersionRecord"))?;
      if ver.placement == Placement::Inline && ver.inline_data.is_empty() && ver.size_byte > 0 {
        let cur_key = object_current_key(bucket_id, key);
        if let Some(craw) = kv.get(&cur_key, None, None).await? {
          let cur: ObjectCurrentRecord =
            decode_row_exact(&craw).map_err(|_| internal("corrupt ObjectCurrentRecord"))?;
          if cur.version_seq == vm.seq {
            ver.inline_data = cur.inline_data;
          }
        }
      }
      validate_placement_extra_pair(
        ver.placement,
        ver.size_byte,
        ver.blob_ref.as_ref(),
        vm.extra.as_ref(),
      )?;
      let cur = ObjectCurrentRecord::from_version(vm.seq, vm.hlc_ms, ver);
      return Ok(Some((cur, Some(vm.take_hydrated_extra()), false)));
    }
    match self.load_current_object(bucket_id, key).await? {
      Some((cur, ex)) => Ok(Some((cur, ex, false))),
      None => Ok(None),
    }
  }

  /// Checks if the latest version of `(bucket_id, key)` is a delete marker (for `NoSuchKey` headers).
  pub(crate) async fn latest_is_delete_marker(
    &self,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<String>> {
    let (vs, ve) = version_list_object_range(bucket_id, key);
    let pairs = self
      .plane
      .store()
      .scan(&KeyRange::forward(vs, ve, 1), None, None)
      .await?;
    delete_marker_of(pairs.first())
  }

  /// Transaction-local delete-marker check reading from `txn` snapshot.
  pub(crate) async fn latest_is_delete_marker_in_txn(
    txn: &B::Txn,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<String>> {
    let (vs, ve) = version_list_object_range(bucket_id, key);
    let pairs = txn.scan(&KeyRange::forward(vs, ve, 1), None).await?;
    delete_marker_of(pairs.first())
  }

  /// Writes `ObjectCurrent`, `ObjectExtraMeta`, `ObjectVersion`, `VersionListEntry`, and `ObjectVersionMeta` inside `txn`.
  pub(crate) async fn write_object_records_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    spec: WriteObjectSpec<'_>,
  ) -> S3Result<WriteObjectOutcome> {
    let WriteObjectSpec {
      versioning,
      bucket_id,
      bucket,
      key,
      now,
      size_byte,
      etag,
      multipart_parts,
      placement,
      inline_data,
      blob_ref,
      new_blob_entry,
      extra_rec,
      preferred_kek_id: bucket_kek_id,
      sse_dek,
      prev_cur,
      write_cur_cond,
      session,
      event_kind,
      etag_str,
    } = spec;
    let kv = self.plane.store();
    let mut orphan_blobs = Vec::new();
    let mut stat_delta = ObjStatDelta::default();
    let mut prev_hlc = prev_cur.map_or(0, |c| c.updated_ms.max(c.hlc_physical_ms));
    let mut prev_logical = prev_cur.map_or(0, |c| c.hlc_logical);

    // Unversioned buckets cannot regress from Enabled/Suspended (xml_config.rs) and hold at
    // most one current "null" row whose HLC coordinates are already present on `prev_cur`.
    if versioning != BucketVersioningState::Unversioned {
      // Inspect latest committed VersionListEntry at LATEST without pulling 16 KiB inline_data
      // or triggering a txn-leased scan across shards; `txn` has no prior VersionList writes here.
      let (vs, ve) = version_list_object_range(bucket_id, key);
      let latest_pairs = kv.scan(&KeyRange::forward(vs, ve, 1), None, None).await?;
      if let Some(first) = latest_pairs.first() {
        let Some((_, _, hlc_physical_ms, hlc_logical, _)) = decode_version_list_parts(&first.key)
        else {
          return Err(internal("corrupt VersionList key"));
        };
        if hlc_physical_ms > prev_hlc {
          prev_hlc = hlc_physical_ms;
          prev_logical = hlc_logical;
        } else if hlc_physical_ms == prev_hlc {
          prev_logical = prev_logical.max(hlc_logical);
        }
      }
    }

    let (hlc_ms, hlc_logical, next_seq) = self
      .alloc_version_coords(now, prev_hlc, prev_logical)
      .await?;
    let new_bytes = i64::try_from(size_byte).unwrap_or(i64::MAX);
    let meta_unit = i64::try_from(key.len()).unwrap_or(0).saturating_add(64);
    let mut delta_logical_bytes = new_bytes;
    let mut delta_obj_cnt = 1i64;

    let prev_cur_ex = match prev_cur {
      Some(pc) => {
        if (pc.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) == 0 {
          return Err(internal(
            "ObjectCurrentRecord missing inline ObjectExtraMeta flag",
          ));
        }
        Some(
          decode_row_exact::<ObjectExtraMeta>(&pc.http_meta_raw)
            .map_err(|_| internal("corrupt ObjectExtraMeta"))?,
        )
      }
      None => None,
    };
    let prev_is_unv_or_null = prev_cur.is_some_and(|pc| {
      prev_cur_ex.as_ref().is_some_and(|ex| {
        matches!(
          ex.stored_version(pc.updated_ms, pc.version_seq),
          StoredVersionId::Unversioned | StoredVersionId::Null
        )
      })
    });
    let mut replaced_prev = false;

    let stored_version = match versioning {
      BucketVersioningState::Unversioned | BucketVersioningState::Suspended => {
        // Replace any existing `"null"` version and release its blob if unreferenced.
        let check_null_vm = versioning == BucketVersioningState::Suspended;
        let null_vm_key = version_meta_key(bucket_id, key, "null");
        let raw_vm_opt = if check_null_vm {
          txn.get(&null_vm_key, None).await?
        } else {
          None
        };
        if let Some(raw_vm) = raw_vm_opt {
          replaced_prev = true;
          let old_vm: ObjectVersionMeta =
            decode_row_exact(&raw_vm).map_err(|_| internal("corrupt ObjectVersionMeta"))?;
          if !old_vm.is_delete_marker() {
            enforce_delete_lock(false, old_vm.extra.as_ref(), now)?;
          }
          let old_vk = object_version_key(
            bucket_id,
            key,
            old_vm.hlc_ms,
            old_vm.hlc_logical,
            old_vm.seq,
          );
          push_unique_fence(kv, fence_li, &old_vk)?;
          if let Some(old_vraw) = txn.get(&old_vk, None).await? {
            let old_ver: ObjectVersionRecord =
              decode_row_exact(&old_vraw).map_err(|_| internal("corrupt ObjectVersionRecord"))?;
            if !old_vm.is_delete_marker() {
              let old_b = i64::try_from(old_ver.size_byte).unwrap_or(i64::MAX);
              delta_logical_bytes = new_bytes.saturating_sub(old_b);
              delta_obj_cnt = 0;
            }
            let vctx = Some((bucket_id, key, old_vm.seq));
            let (orphans, dec_delta) = self
              .dec_object_blobs_in_txn(
                txn,
                fence_li,
                old_ver.blob_ref.as_ref(),
                old_vm.extra.as_ref().and_then(|e| e.part_manifest()),
                vctx,
              )
              .await?;
            stat_delta.merge(dec_delta);
            orphan_blobs.extend(orphans);
          }
          txn.delete(old_vk)?;
          let old_vlk = version_list_key(
            bucket_id,
            key,
            old_vm.hlc_ms,
            old_vm.hlc_logical,
            old_vm.seq,
          );
          push_unique_fence(kv, fence_li, &old_vlk)?;
          txn.delete(old_vlk)?;
          push_unique_fence(kv, fence_li, &null_vm_key)?;
          txn.delete(null_vm_key)?;
        } else if let Some(pc) = prev_cur
          && (versioning == BucketVersioningState::Unversioned || prev_is_unv_or_null)
        {
          replaced_prev = true;
          let old_b = i64::try_from(pc.size_byte).unwrap_or(i64::MAX);
          delta_logical_bytes = new_bytes.saturating_sub(old_b);
          delta_obj_cnt = 0;
          let vctx = Some((bucket_id, key, pc.version_seq));
          let (orphans, dec_delta) = self
            .dec_object_blobs_in_txn(
              txn,
              fence_li,
              pc.blob_ref.as_ref(),
              prev_cur_ex.as_ref().and_then(|e| e.part_manifest()),
              vctx,
            )
            .await?;
          stat_delta.merge(dec_delta);
          orphan_blobs.extend(orphans);
          let old_hlc_ms = if pc.hlc_physical_ms != 0 {
            pc.hlc_physical_ms
          } else {
            pc.updated_ms
          };
          let old_vlk =
            version_list_key(bucket_id, key, old_hlc_ms, pc.hlc_logical, pc.version_seq);
          push_unique_fence(kv, fence_li, &old_vlk)?;
          txn.delete(old_vlk)?;
        }
        if versioning == BucketVersioningState::Suspended {
          StoredVersionId::Null
        } else {
          StoredVersionId::Unversioned
        }
      }
      BucketVersioningState::Enabled => StoredVersionId::Assigned {
        hlc_ms,
        hlc_logical,
        seq: next_seq,
      },
    };

    let mut extra_rec = extra_rec;
    extra_rec.set_version_kind(stored_version);
    if let Some(dek_bytes) = sse_dek {
      let sse_alg = extra_rec.sse.sse_alg();
      let kms_key_id = extra_rec.sse.kms_key_id().to_owned();
      let preferred_kek_id = self.effective_kek_id(session.tenant_id, bucket_kek_id);
      let wrapped = self.sse_provider.borrow().wrap_dek_for_tenant(
        SseTargetScope {
          tenant_id: session.tenant_id.get(),
          preferred_kek_id,
          bucket_id,
          alg: sse_alg,
          kms_key_id: &kms_key_id,
          scope: SseEnvScope::Object {
            key,
            hlc_ms,
            ver_seq: next_seq,
          },
        },
        &dek_bytes,
      )?;
      extra_rec.sse = SseMeta::from_parts_with_env(
        sse_alg,
        kms_key_id,
        wrapped,
        extra_rec.sse.sse_c_alg(),
        extra_rec.sse.sse_c_key_md5(),
      );
    }
    let packed_ref = blob_ref.clone().filter(|bref| bref.packed);
    if versioning != BucketVersioningState::Unversioned
      && !replaced_prev
      && let Some(pc) = prev_cur
    {
      let prev_hlc = if pc.hlc_physical_ms != 0 {
        pc.hlc_physical_ms
      } else {
        pc.updated_ms
      };
      let pvk = object_version_key(bucket_id, key, prev_hlc, pc.hlc_logical, pc.version_seq);
      let prev_unversioned_ex = if versioning == BucketVersioningState::Enabled {
        prev_cur_ex.filter(|ex| {
          ex.stored_version(pc.updated_ms, pc.version_seq) == StoredVersionId::Unversioned
        })
      } else {
        None
      };
      if let Some(pc_ex) = prev_unversioned_ex {
        if txn.get(&pvk, None).await?.is_none() {
          // Materialize missing 0x11/0x35 rows for a pre-versioning 2-key Unversioned object.
          let prev_ver = ObjectVersionRecord {
            size_byte: pc.size_byte,
            etag: pc.etag,
            multipart_parts: pc.multipart_parts,
            is_current: false,
            placement: pc.placement,
            inline_data: pc.inline_data.clone(),
            blob_ref: pc.blob_ref.clone(),
            hlc_physical_ms: prev_hlc,
            hlc_logical: pc.hlc_logical,
            http_meta_raw: match pc_ex.part_manifest() {
              Some(manifest) => icode::encode(manifest),
              None => Vec::new(),
            },
            ..ObjectVersionRecord::default()
          };
          push_unique_fence(kv, fence_li, &pvk)?;
          txn.put(pvk, icode::encode(&prev_ver))?;
          let mut prev_vm = ObjectVersionMeta {
            hlc_ms: prev_hlc,
            hlc_logical: pc.hlc_logical,
            seq: pc.version_seq,
            flags: ObjectVersionMeta::pack_flags(false, true),
            extra: None,
          };
          prev_vm.set_stripped_extra(pc_ex);
          let null_vmk = version_meta_key(bucket_id, key, "null");
          push_unique_fence(kv, fence_li, &null_vmk)?;
          txn.put(null_vmk, icode::encode(&prev_vm))?;
        }
      } else if pc.placement == Placement::Inline
        && !pc.inline_data.is_empty()
        && let Some(pvraw) = txn.get(&pvk, None).await?
      {
        // Spill previous current inline payload into its ObjectVersionRecord only on overwrite.
        let mut prev_ver: ObjectVersionRecord =
          decode_row_exact(&pvraw).map_err(|_| internal("corrupt ObjectVersionRecord"))?;
        if prev_ver.inline_data.is_empty() {
          prev_ver.inline_data = pc.inline_data.clone();
          prev_ver.is_current = false;
          push_unique_fence(kv, fence_li, &pvk)?;
          txn.put(pvk, icode::encode(&prev_ver))?;
        }
      }
    }

    let http_meta_raw = icode::encode(&extra_rec);
    let cur_rec = ObjectCurrentRecord {
      version_seq: next_seq,
      size_byte,
      etag,
      multipart_parts,
      placement,
      updated_ms: hlc_ms,
      inline_data,
      blob_ref: blob_ref.clone(),
      hlc_physical_ms: hlc_ms,
      hlc_logical,
      flags: ObjectCurrentRecord::OBJECT_FLAG_IS_CURRENT
        | ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA,
      http_meta_raw,
    };

    let cur_key = object_current_key(bucket_id, key);
    push_unique_fence(kv, fence_li, &cur_key)?;
    txn.put_cond(cur_key, icode::encode(&cur_rec), write_cur_cond)?;

    let is_null_version = !matches!(stored_version, StoredVersionId::Assigned { .. });
    let vlist = VersionListEntry {
      flags: VersionListEntry::pack_flags(false, is_null_version),
      size_byte,
      etag,
      multipart_parts,
    };
    let vl_key = version_list_key(bucket_id, key, hlc_ms, hlc_logical, next_seq);
    push_unique_fence(kv, fence_li, &vl_key)?;
    txn.put(vl_key, icode::encode(&vlist))?;

    if versioning != BucketVersioningState::Unversioned {
      let ver_manifest_raw = match extra_rec.part_manifest() {
        Some(manifest) => icode::encode(manifest),
        None => Vec::new(),
      };
      let ver_rec = ObjectVersionRecord {
        size_byte,
        etag,
        multipart_parts,
        is_current: true,
        placement,
        // Keep inline_data solely in ObjectCurrentRecord while current to avoid 2x KV write amp.
        inline_data: Vec::new(),
        blob_ref,
        hlc_physical_ms: hlc_ms,
        hlc_logical,
        flags: ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT,
        http_meta_raw: ver_manifest_raw,
      };
      let ver_key = object_version_key(bucket_id, key, hlc_ms, hlc_logical, next_seq);
      push_unique_fence(kv, fence_li, &ver_key)?;
      txn.put(ver_key, icode::encode(&ver_rec))?;

      let vm_key = version_meta_key(bucket_id, key, &stored_version.storage_key_id());
      let mut vm = ObjectVersionMeta {
        hlc_ms,
        hlc_logical,
        seq: next_seq,
        flags: ObjectVersionMeta::pack_flags(false, is_null_version),
        extra: None,
      };
      vm.set_stripped_extra(extra_rec);
      push_unique_fence(kv, fence_li, &vm_key)?;
      txn.put(vm_key, icode::encode(&vm))?;
    }

    if let Some(entry) = new_blob_entry {
      let blob_bytes = i64::try_from(entry.size_byte).unwrap_or(i64::MAX);
      stat_delta.dedup_logical_delta = stat_delta.dedup_logical_delta.saturating_add(blob_bytes);
      stat_delta.dedup_unique_delta = stat_delta.dedup_unique_delta.saturating_add(blob_bytes);
      let bkey = blob_entry_key(entry.blob_id);
      push_unique_fence(kv, fence_li, &bkey)?;
      txn.put(bkey, icode::encode(&entry))?;
    }
    if let Some(bref) = packed_ref {
      self.write_pack_refs_in_txn(
        txn,
        fence_li,
        PackRefWrite {
          bucket_id,
          key,
          hlc_ms,
          hlc_logical,
          version_seq: next_seq,
          bref: &bref,
        },
      )?;
    }

    let mut sink = GatewayTxnSink::new(kv, txn, fence_li);
    let _ = stage_bucket_event(
      &self.plane,
      &mut sink,
      BucketEventReq {
        tenant_id: session.tenant_id,
        bucket,
        object_key: key,
        event_kind,
        payload: build_event_payload(
          bucket_id,
          bucket,
          key,
          etag_str,
          size_byte,
          stored_version.format_http().as_deref(),
        ),
        ctx: &session.trigger_ctx,
        commit_ts: now,
      },
    )?;

    Ok(WriteObjectOutcome {
      version_id: stored_version.format_write_http(),
      orphan_blobs,
      delta: UsageDeltaSummary {
        logical_bytes: delta_logical_bytes,
        obj_cnt: delta_obj_cnt,
        meta_bytes: delta_obj_cnt.saturating_mul(meta_unit),
      },
      stat_delta,
    })
  }
}

/// Resolves the delete-marker version id stored in the first `VersionList` row.
fn delete_marker_of(pair: Option<&KvPair>) -> S3Result<Option<String>> {
  let Some(first) = pair else {
    return Ok(None);
  };
  let Some((_, _, hlc_ms, hlc_logical, seq)) = decode_version_list_parts(&first.key) else {
    return Err(internal("corrupt VersionList key"));
  };
  let entry: VersionListEntry =
    decode_cfg_exact(&first.val).map_err(|_| internal("corrupt VersionListEntry"))?;
  Ok(
    entry
      .is_delete_marker()
      .then(|| entry.version_id_str(hlc_ms, hlc_logical, seq)),
  )
}

pub(crate) struct PutWriteSpec<'a> {
  pub res: &'a ResourceRecord,
  pub bucket: &'a str,
  pub key: &'a str,
  pub versioning: BucketVersioningState,
  pub hdrs: ExtractedHeaders,
  pub existing: Option<Option<(ObjectCurrentRecord, Option<ObjectExtraMeta>)>>,
  pub if_match: Option<&'a str>,
  pub if_none_match: Option<&'a str>,
  pub event_kind: &'a str,
  pub prefetched_quota: Option<Option<(S3BucketQuotaCfg, KeyVersion)>>,
}

pub(crate) struct PutWriteOutcome {
  pub etag_str: String,
  pub version_id: Option<String>,
  pub sse_alg: SseAlg,
  pub eff_kms_key_id: String,
  pub sse_c_alg: SseCAlg,
  pub sse_c_key_md5: Option<[u8; 16]>,
  pub checksum: Option<ChecksumDigest>,
}

pub(crate) fn apply_put_write_headers(mut resp: Response, out: &PutWriteOutcome) -> Response {
  if let Some(vid) = &out.version_id {
    resp = resp.header("x-amz-version-id", vid.clone());
  }
  resp = apply_sse_headers(
    resp,
    out.sse_alg,
    &out.eff_kms_key_id,
    out.sse_c_alg,
    out.sse_c_key_md5,
  );
  apply_checksum_header(resp, out.checksum)
}
