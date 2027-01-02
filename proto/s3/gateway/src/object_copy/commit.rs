//! Transactional publication and write-intent lifecycle for S3 `CopyObject`.

use anydb_obj_s3::{BlobRef, ObjectCurrentRecord, Placement, key::object_current_key};
use anydb_spi_kv::{
  CdcSource, KeyVersion, KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::ResourceRecord;

use crate::{
  auth::now_ms,
  bucket_cfg::BucketVersioningState,
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    BlobEntry, HttpStdHeaders, ObjectExtraMeta, ObjectLockMeta, ObjectUserAttrs, S3Store,
    ScopedBlobCoord, SseCAlg, SseMeta, WriteIntentRecord, WriteIntentState,
    bucket_lifecycle_lock_key, decode_cfg_exact, decode_row_exact, format_etag_bytes,
    publication_error, push_unique_fence, write_intent_key,
  },
  multipart_copy::{InflightBlobGuard, ReplacedBlobIntent, put_intent_version},
  object::check_current_write_preconditions,
  object_version::{ExtractedHeaders, WriteObjectOutcome, WriteObjectSpec},
  usage_quota::{QuotaReservation, S3QuotaLeaseSpi, S3UsageSink},
};

pub(super) struct CopyPayload {
  pub(super) inline: Vec<u8>,
  pub(super) blob_entry: Option<BlobEntry>,
  pub(super) size: u64,
  pub(super) crc: u32,
  pub(super) placement: Placement,
  pub(super) sse_c_alg: SseCAlg,
  pub(super) sse_c_key_md5: Option<[u8; 16]>,
  pub(super) etag: [u8; 16],
  pub(super) coord: Option<ScopedBlobCoord>,
  pub(super) packed_blob_ref: Option<BlobRef>,
  pub(super) intent_guard: Option<InflightBlobGuard>,
}

pub(super) struct CopyCommitSpec<'a> {
  pub(super) session: &'a AuthSession,
  pub(super) src_res_id: u64,
  pub(super) src_key: &'a str,
  pub(super) src_ver: Option<&'a str>,
  pub(super) dst_res: &'a ResourceRecord,
  pub(super) dst_bucket: &'a str,
  pub(super) dst_key: &'a str,
  pub(super) dst_ver_state: BucketVersioningState,
  pub(super) dst_hdrs: &'a ExtractedHeaders,
  pub(super) dst_sse_dek: Option<[u8; 32]>,
  pub(super) eff_dst_kms_id: &'a str,
  pub(super) dst_if_match: Option<&'a str>,
  pub(super) dst_if_none: Option<&'a str>,
  pub(super) replace_meta: bool,
  pub(super) replaced_tags: Option<&'a [(String, String)]>,
  pub(super) needs_reencrypt: bool,
  pub(super) now: u64,
}

pub(super) struct CopyCommitState<'a, L: S3QuotaLeaseSpi + 'static> {
  pub(super) src_cur: &'a mut ObjectCurrentRecord,
  pub(super) src_ex_opt: &'a mut Option<ObjectExtraMeta>,
  pub(super) quota_guard: &'a mut Option<QuotaReservation<L>>,
  pub(super) new_ok_cleanup: &'a mut Option<ObjKey>,
  pub(super) commit_undetermined: &'a mut bool,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Publishes prepared copy records in a locked KV transaction with conflict retries.
  pub(super) async fn commit_copy_records(
    &self,
    spec: CopyCommitSpec<'_>,
    payload: CopyPayload,
    state: CopyCommitState<'_, L>,
  ) -> S3Result<(WriteObjectOutcome, KeyVersion)> {
    let _intent_guard = payload.intent_guard;
    let kv = self.plane.store();
    let dst_cur_key = object_current_key(spec.dst_res.resource_id, spec.dst_key);
    let lock_key = bucket_lifecycle_lock_key(spec.dst_res.resource_id);
    let mut out_commit = None;
    let mut reload_src = false;

    for attempt in 0..32_usize {
      if reload_src && !spec.needs_reencrypt {
        let src_ver_seq = state.src_cur.version_seq;
        let (cur, ex) = retry_s3_kv(8, || async {
          self
            .reload_copy_source(spec.src_res_id, spec.src_key, spec.src_ver, src_ver_seq)
            .await
        })
        .await?;
        *state.src_cur = cur;
        *state.src_ex_opt = ex;
        reload_src = false;
      }
      let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice()], &[]).await {
        Ok(t) => t,
        Err(err) if err.is_retryable() && attempt < 31 => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Err(err) = self
        .check_publication(spec.session, spec.dst_res, state.quota_guard.as_ref())
        .await
      {
        should_retry_after_rollback(txn, err, attempt, 32).await?;
        continue;
      }
      let mut fence_li = Vec::new();
      if let Some(coord) = payload.coord {
        match self
          .consume_write_intent_in_txn(&mut txn, &mut fence_li, coord)
          .await
        {
          Ok(true) => {}
          Ok(false) => {
            let _ = txn.rollback().await;
            *state.new_ok_cleanup = None;
            return Err(Self::write_intent_blocked_error());
          }
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        }
      }
      let prev_dst = match txn.get(&dst_cur_key, None).await {
        Ok(Some(raw)) => Some(decode_row_exact::<ObjectCurrentRecord>(&raw).map_err(|_| {
          S3Error::new(S3ErrCode::InternalError, "corrupt dest ObjectCurrentRecord")
        })?),
        Ok(None) => None,
        Err(err) => {
          should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
          continue;
        }
      };
      if let Err(err) =
        check_current_write_preconditions(prev_dst.as_ref(), spec.dst_if_match, spec.dst_if_none)
      {
        let _ = txn.rollback().await;
        return Err(err);
      }

      let mut copy_dedup_bytes = 0_u64;
      if !spec.needs_reencrypt
        && let Some(manifest) = state.src_ex_opt.as_ref().and_then(|e| e.part_manifest())
      {
        match self
          .ref_copy_manifest_in_txn(&mut txn, &mut fence_li, manifest)
          .await
        {
          Ok(Some(blob_bytes)) => copy_dedup_bytes = blob_bytes,
          Ok(None) => {
            if let Err(err) = txn.rollback().await {
              log::warn!("copy manifest missing blob rollback failed: {err}");
            }
            if attempt < 31 {
              reload_src = true;
              continue;
            }
            return Err(S3Error::new(
              S3ErrCode::NoSuchKey,
              "source multipart blob missing",
            ));
          }
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        }
      } else if !spec.needs_reencrypt
        && let Some(bref) = &state.src_cur.blob_ref
      {
        match self
          .ref_copy_blob_in_txn(&mut txn, &mut fence_li, bref)
          .await
        {
          Ok(Some(blob_bytes)) => copy_dedup_bytes = blob_bytes,
          Ok(None) => {
            if let Err(err) = txn.rollback().await {
              log::warn!("copy manifest missing blob rollback failed: {err}");
            }
            if attempt < 31 {
              reload_src = true;
              continue;
            }
            return Err(S3Error::new(
              S3ErrCode::NoSuchKey,
              "source pack volume missing",
            ));
          }
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        }
      }

      let mut dst_extra = if spec.replace_meta {
        let mut ex = ObjectExtraMeta {
          content_type: spec.dst_hdrs.content_type.clone(),
          opt: ObjectExtraMeta::build_opt(
            ObjectUserAttrs {
              user_meta: spec.dst_hdrs.user_meta.clone(),
              tags: Vec::new(),
            },
            HttpStdHeaders {
              cache_control: spec.dst_hdrs.cache_control.clone(),
              content_disposition: spec.dst_hdrs.content_disposition.clone(),
              content_encoding: spec.dst_hdrs.content_encoding.clone(),
              content_language: spec.dst_hdrs.content_language.clone(),
              expires: spec.dst_hdrs.expires.clone(),
            },
            ObjectLockMeta::default(),
          ),
          ..ObjectExtraMeta::default()
        };
        if !spec.needs_reencrypt
          && let Some(manifest) = state.src_ex_opt.as_ref().and_then(|e| e.part_manifest())
        {
          ex.set_part_manifest(Some(manifest.clone()));
        }
        ex
      } else if let Some(ex) = state.src_ex_opt.as_ref() {
        let mut cloned = ex.clone();
        if spec.needs_reencrypt {
          cloned.set_part_manifest(None);
        }
        cloned
      } else {
        ObjectExtraMeta {
          content_type: String::from("application/octet-stream"),
          ..ObjectExtraMeta::default()
        }
      };
      let final_parts = if spec.needs_reencrypt {
        0
      } else {
        state.src_cur.multipart_parts
      };
      dst_extra.crc32c = payload.crc;
      dst_extra.blob_coord = if spec.needs_reencrypt {
        payload.blob_entry.as_ref().map(|e| e.blob_coord)
      } else {
        state.src_ex_opt.as_ref().and_then(|e| e.blob_coord)
      };
      dst_extra.sse = SseMeta::from_parts_with_env(
        spec.dst_hdrs.sse_alg,
        spec.eff_dst_kms_id.to_owned(),
        Vec::new(),
        payload.sse_c_alg,
        payload.sse_c_key_md5,
      );
      dst_extra.set_lock(ObjectLockMeta {
        retention_mode: spec.dst_hdrs.retention_mode,
        retain_until_ms: spec.dst_hdrs.retain_until_ms,
        legal_hold: spec.dst_hdrs.legal_hold,
      });
      if let Some(new_tags) = spec.replaced_tags {
        dst_extra.set_tags(new_tags.to_vec());
      }

      let final_etag_str = format_etag_bytes(&payload.etag, final_parts);
      let (blob_ref, new_blob_for_write) = if spec.needs_reencrypt {
        let br = payload.packed_blob_ref.clone().or_else(|| {
          payload.blob_entry.as_ref().map(|entry| BlobRef {
            blob_id: entry.blob_id,
            pack_id: 0,
            offset: 0,
            len: entry.size_byte,
            packed: false,
            pool_id: 0,
          })
        });
        (br, payload.blob_entry.clone())
      } else {
        (state.src_cur.blob_ref.clone(), None)
      };
      let mut out = match self
        .write_object_records_in_txn(
          &mut txn,
          &mut fence_li,
          WriteObjectSpec {
            versioning: spec.dst_ver_state,
            bucket_id: spec.dst_res.resource_id,
            bucket: spec.dst_bucket,
            key: spec.dst_key,
            now: spec.now,
            size_byte: payload.size,
            etag: payload.etag,
            multipart_parts: final_parts,
            placement: payload.placement,
            inline_data: payload.inline.clone(),
            blob_ref,
            new_blob_entry: new_blob_for_write,
            extra_rec: dst_extra,
            preferred_kek_id: spec.dst_res.default_kek_id,
            sse_dek: spec.dst_sse_dek,
            prev_cur: prev_dst.as_ref(),
            write_cur_cond: WriteCond::None,
            session: spec.session,
            event_kind: "copy",
            etag_str: &final_etag_str,
          },
        )
        .await
      {
        Ok(out) => out,
        Err(err) => {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }
      };
      if copy_dedup_bytes > 0 {
        let add = i64::try_from(copy_dedup_bytes).unwrap_or(i64::MAX);
        out.stat_delta.dedup_logical_delta = out.stat_delta.dedup_logical_delta.saturating_add(add);
      }
      match QuotaReservation::publish(state.quota_guard, txn, &fence_li, out.delta).await? {
        Ok(commit) => {
          out_commit = Some((out, KeyVersion::new(commit.commit_ts)));
          break;
        }
        Err(err) if is_retryable_kv_err(&err) && attempt < 31 => {
          if err == KvErr::Conflict && !spec.needs_reencrypt {
            reload_src = true;
          }
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => {
          let undetermined = err == KvErr::Undetermined;
          *state.commit_undetermined = undetermined;
          let s3err = publication_error(err, state.new_ok_cleanup);
          if undetermined {
            self
              .note_undetermined_publication(
                payload.coord,
                self.retired_object_intents(&out.orphan_blobs),
              )
              .await;
          }
          return Err(s3err);
        }
      }
    }

    out_commit.ok_or_else(|| {
      S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "concurrent copy destination conflict",
      )
    })
  }

  /// Consumes `coord`'s `Armed` intent inside a publication transaction.
  ///
  /// Returns `false` when the intent is missing or already revoked, which forbids publication.
  pub(crate) async fn consume_write_intent_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    coord: ScopedBlobCoord,
  ) -> S3Result<bool> {
    let key = write_intent_key(&coord);
    let Some(raw) = txn.get(&key, None).await? else {
      return Ok(false);
    };
    let Ok(rec) = decode_cfg_exact::<WriteIntentRecord>(&raw) else {
      return Ok(false);
    };
    if rec.state != WriteIntentState::Armed || rec.coord != coord {
      return Ok(false);
    }
    push_unique_fence(self.plane.store(), fence_li, &key)?;
    txn.delete_cond(key, WriteCond::IfPresent)?;
    Ok(true)
  }

  /// Deletes a blob whose publication definitely failed, then its intent once gone.
  pub(crate) async fn reclaim_aborted_blob(
    &self,
    coord: Option<ScopedBlobCoord>,
    ok: Option<ObjKey>,
  ) {
    let (Some(coord), Some(ok)) = (coord, ok) else {
      return;
    };
    match self.obj.delete(&ok, DeleteCond::any()).await {
      Ok(_) | Err(ObjErr::NotFound) => {
        if let Err(err) = self.delete_write_intent_row(&coord).await {
          log::warn!("s3 aborted write intent delete failed: {}", err.message());
        }
      }
      Err(err) => {
        log::warn!("s3 aborted blob delete failed ({}): {err}", ok.as_str());
      }
    }
  }

  /// Keeps a possibly published blob and hands every replaced blob to reclamation.
  pub(crate) async fn note_undetermined_publication(
    &self,
    new_coord: Option<ScopedBlobCoord>,
    replaced_li: Vec<ReplacedBlobIntent>,
  ) {
    let paired_key = new_coord.as_ref().map_or_else(Vec::new, write_intent_key);
    if let Some(coord) = new_coord
      && let Err(err) = self.mark_write_intent_uncertain(&coord).await
    {
      log::warn!("s3 write intent uncertain mark failed: {}", err.message());
    }
    for intent in replaced_li {
      if let Err(err) = self.register_replaced_intent(&intent, &paired_key).await {
        log::warn!("s3 replaced blob intent failed: {}", err.message());
      }
    }
  }

  async fn mark_write_intent_uncertain(&self, coord: &ScopedBlobCoord) -> S3Result<()> {
    let kv = self.plane.store();
    let key = write_intent_key(coord);
    let Some(cur) = kv.get_versioned(&key, None, None).await? else {
      return Ok(());
    };
    let Ok(mut rec) = decode_cfg_exact::<WriteIntentRecord>(&cur.val) else {
      return Ok(());
    };
    if rec.state != WriteIntentState::Armed || rec.coord != *coord {
      return Ok(());
    }
    rec.state = WriteIntentState::Uncertain;
    put_intent_version(kv, &key, &rec, cur.version).await?;
    Ok(())
  }

  async fn register_replaced_intent(
    &self,
    intent: &ReplacedBlobIntent,
    paired_key: &[u8],
  ) -> S3Result<()> {
    let rec = WriteIntentRecord {
      coord: intent.coord,
      state: WriteIntentState::Uncertain,
      target: intent.target,
      writer_id: self.writer_id,
      paired_key: paired_key.to_vec(),
      ref_key: intent.ref_key.clone(),
      created_ms: now_ms(),
    };
    let key = write_intent_key(&intent.coord);
    let kv = self.plane.store();
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::IfAbsent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) | Err(KvErr::AlreadyExists) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }
}
