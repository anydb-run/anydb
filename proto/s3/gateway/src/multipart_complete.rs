//! S3 multipart completion (`CompleteMultipartUpload`) and streaming part assembly.

mod assemble;

use anydb_base::crypto::Md5;
use anydb_obj_s3::{
  BlobRef, INLINE_MAX_BYTE, ObjectCurrentRecord, Placement,
  key::{cleanup_upload_key, object_current_key},
  placement_for,
};
use anydb_spi_kv::{CdcSource, KeyVersion, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use chunk_aead::{PartSpan, encode_mp_header, encode_mp_index_trailer};
use crc32c_simd::{crc32c, crc32c_combine};
use hio::srv::{Response, StatusCode};
use hio_exec::join_wave;

use self::assemble::MultipartStreamSpec;
use crate::{
  auth::{CAP_S3_WRITE, now_ms},
  bucket_cfg::BucketVersioningState,
  checksum::{SseEnvScope, map_chunk_err},
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, ManifestPartEntry, ObjectExtraMeta, PartManifest, S3Store,
    ScopedBlobCoord, WriteIntentTarget, blob_entry_key, bucket_lifecycle_lock_key,
    clamp_u64_to_neg_i64, decode_row_exact, format_etag_bytes, format_upload_id,
    mp_upload_index_key, mp_upload_key, parse_upload_id, publication_error, push_unique_fence,
  },
  multipart::apply_sse_headers,
  object::validate_object_key,
  object_version::{WriteObjectOutcome, WriteObjectSpec},
  usage_ops::{
    WriteQuotaReq, WriteUsageCommit, adjust_pending_mp_bytes_in_txn, sum_upload_parts,
    sum_upload_parts_in_txn,
  },
  usage_quota::{QuotaReservation, QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink},
  xml::{parse_complete_multipart_xml, render_complete_multipart},
};

const PART_HEAD_CONCURRENCY: usize = 16;

pub(crate) struct CompleteMultipartMaxBytesReq<'a> {
  pub(crate) bucket: &'a str,
  pub(crate) key: &'a str,
  pub(crate) upload_id_raw: &'a str,
  pub(crate) body: &'a [u8],
  pub(crate) max_object_bytes: u64,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// `POST /{bucket}/{key}?uploadId={id}` — verifies parts, assembles final object, and stages event.
  pub async fn complete_multipart_upload(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    upload_id_raw: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let upload_id = parse_upload_id(upload_id_raw)?;
    let res = retry_s3_kv(8, || async {
      self
        .authorize_object(
          session,
          bucket,
          key,
          "s3:PutObject",
          CapMask::from_raw(CAP_S3_WRITE),
        )
        .await
    })
    .await?;
    let bucket_id = res.resource_id;
    let (upload, upload_version) = retry_s3_kv(8, || async {
      self.load_upload(bucket_id, upload_id, key).await
    })
    .await?;
    let req_parts = parse_complete_multipart_xml(body)?;

    let selected_parts = retry_s3_kv(8, || async {
      self
        .scan_and_verify_parts(bucket_id, upload_id, &req_parts)
        .await
    })
    .await?;

    let mut total_size = 0u64;
    let mut etag_hasher = Md5::new();
    for (rec, _) in &selected_parts {
      etag_hasher.update(&rec.etag);
      total_size = total_size.saturating_add(rec.size_byte);
    }

    let etag = etag_hasher.finalize();
    let part_cnt = u32::try_from(selected_parts.len()).map_err(|_| {
      S3Error::new(
        S3ErrCode::InvalidRequest,
        "multipart part count exceeds u32",
      )
    })?;
    let etag_str = format_etag_bytes(&etag, part_cnt);

    let now = now_ms();
    let versioning =
      retry_s3_kv(8, || async { self.load_versioning_state(bucket_id).await }).await?;
    let known_prev_cur = if versioning != BucketVersioningState::Enabled {
      self.load_current_object(bucket_id, key).await?
    } else {
      None
    };
    let upload_parts_total = retry_s3_kv(8, || async {
      sum_upload_parts(self.plane.store(), bucket_id, upload_id).await
    })
    .await?;
    let mut quota_guard = retry_s3_kv(8, || async {
      self
        .reserve_object_write_quota_with_mp(
          WriteQuotaReq {
            session,
            res: &res,
            versioning,
            key,
            known_prev: Some(known_prev_cur.as_ref().map(|(c, _)| c)),
            new_size: total_size,
            prefetched_quota: None,
          },
          upload_parts_total,
        )
        .await
    })
    .await?;

    let is_encrypted = !upload.sse.sse_c_alg().is_none() || !upload.sse.sse_alg().is_none();
    let has_out_of_line = selected_parts.iter().any(|(p, _)| p.blob_coord.is_some());
    let inline_sum: u64 = selected_parts
      .iter()
      .filter(|(p, _)| p.blob_coord.is_none())
      .map(|(_, slen)| *slen)
      .sum();
    let stored_total: u64 = selected_parts.iter().map(|(_, slen)| *slen).sum();
    let use_manifest =
      stored_total > INLINE_MAX_BYTE && has_out_of_line && inline_sum <= INLINE_MAX_BYTE;

    let (global_hdr, trailer_bytes, expected_stored_len) = if is_encrypted && !use_manifest {
      let uid_str = format_upload_id(upload_id);
      let hdr = encode_mp_header(uid_str.as_bytes()).map_err(map_chunk_err)?;
      let mut data_off = hdr.len() as u64;
      let mut plain_off = 0u64;
      let mut entries = Vec::with_capacity(selected_parts.len());
      let mut out_of_line_hdrs = Vec::new();
      for (p, stored_len) in &selected_parts {
        if p.blob_coord.is_some() {
          out_of_line_hdrs.push((p, *stored_len));
        } else {
          self.verify_encrypted_part_header(p, *stored_len).await?;
        }
        entries.push(PartSpan {
          part_num: p.part_number,
          data_off,
          stored_len: *stored_len,
          plain_off,
          plain_len: p.size_byte,
        });
        data_off = data_off.saturating_add(*stored_len);
        plain_off = plain_off.saturating_add(p.size_byte);
      }
      if out_of_line_hdrs.len() == 1 {
        let (p, slen) = out_of_line_hdrs[0];
        self.verify_encrypted_part_header(p, slen).await?;
      } else if out_of_line_hdrs.len() > 1 {
        let hdr_results = join_wave(
          out_of_line_hdrs
            .into_iter()
            .map(|(p, slen)| self.verify_encrypted_part_header(p, slen)),
          PART_HEAD_CONCURRENCY,
        )
        .await;
        for res in hdr_results {
          res?;
        }
      }
      let trailer = encode_mp_index_trailer(&hdr, &entries, data_off).map_err(map_chunk_err)?;
      let total_stored = data_off.saturating_add(trailer.len() as u64);
      (hdr, trailer, total_stored)
    } else {
      if is_encrypted {
        let mut out_of_line_hdrs = Vec::new();
        for (p, stored_len) in &selected_parts {
          if p.blob_coord.is_some() {
            out_of_line_hdrs.push((p, *stored_len));
          } else {
            self.verify_encrypted_part_header(p, *stored_len).await?;
          }
        }
        if out_of_line_hdrs.len() == 1 {
          let (p, slen) = out_of_line_hdrs[0];
          self.verify_encrypted_part_header(p, slen).await?;
        } else if out_of_line_hdrs.len() > 1 {
          let hdr_results = join_wave(
            out_of_line_hdrs
              .into_iter()
              .map(|(p, slen)| self.verify_encrypted_part_header(p, slen)),
            PART_HEAD_CONCURRENCY,
          )
          .await;
          for res in hdr_results {
            res?;
          }
        }
      }
      (Vec::new(), Vec::new(), total_size)
    };

    let sse_dek = if !upload.sse.sse_alg().is_none() {
      let dek = self.sse_provider.borrow().unwrap_dek_for_tenant(
        res.tenant_id,
        bucket_id,
        upload.sse.sse_alg(),
        upload.sse.kms_key_id(),
        SseEnvScope::MultipartUpload { key, upload_id },
        upload.sse.envelope_bytes().unwrap_or(&[]),
      )?;
      Some(*dek.as_bytes())
    } else {
      None
    };

    let mut new_obj_key: Option<ObjKey> = None;
    let mut new_coord: Option<ScopedBlobCoord> = None;
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let ukey = mp_upload_key(bucket_id, upload_id);
    let idx_key = mp_upload_index_key(bucket_id, key, upload_id);
    let cleanup_key = cleanup_upload_key(bucket_id, upload_id);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);

    let commit_res: S3Result<(WriteObjectOutcome, KeyVersion, u64)> = async {
      let (placement, inline_data, blob_entry, crc, _intent_guard, manifest_opt) = if use_manifest {
        let mut combined_crc = 0_u32;
        let mut plain_off = 0_u64;
        let mut entries = Vec::with_capacity(selected_parts.len());
        for (p, stored_len) in &selected_parts {
          let pcrc = if p.crc32c == 0 && p.size_byte > 0 && p.blob_coord.is_none() {
            crc32c(&p.inline_data)
          } else {
            p.crc32c
          };
          if !is_encrypted {
            combined_crc = crc32c_combine(combined_crc, pcrc, p.size_byte);
          }
          entries.push(ManifestPartEntry {
            part_number: p.part_number,
            plain_off,
            plain_len: p.size_byte,
            stored_len: *stored_len,
            crc32c: pcrc,
            blob_coord: p.blob_coord,
            inline_data: if p.blob_coord.is_some() {
              Vec::new()
            } else {
              p.inline_data.clone()
            },
          });
          plain_off = plain_off.saturating_add(p.size_byte);
        }
        (
          Placement::Strip,
          Vec::new(),
          None,
          if is_encrypted { 0 } else { combined_crc },
          None,
          Some(PartManifest {
            upload_id,
            parts: entries,
          }),
        )
      } else if expected_stored_len <= INLINE_MAX_BYTE {
        let mut assembled = Vec::with_capacity(expected_stored_len as usize);
        assembled.extend_from_slice(&global_hdr);
        for (p, stored_len) in &selected_parts {
          self
            .read_inline_assembled_part(p, *stored_len, &mut assembled)
            .await?;
        }
        assembled.extend_from_slice(&trailer_bytes);
        let c = crc32c(&assembled);
        (Placement::Inline, assembled, None, c, None, None)
      } else {
        let blob_id = self.alloc_blob_id().await?;
        let coord =
          ScopedBlobCoord::new(session.tenant_id, bucket_id, BLOB_KIND_OBJECT, key, blob_id);
        let final_ok = coord.to_obj_key()?;
        new_obj_key = Some(final_ok.clone());
        new_coord = Some(coord);
        let guard = retry_s3_kv(8, || async {
          self
            .arm_write_intent(coord, WriteIntentTarget::NewBlob, blob_entry_key(blob_id))
            .await
        })
        .await?;
        let vcrc = self
          .assemble_multipart_stream(MultipartStreamSpec {
            final_ok: &final_ok,
            is_encrypted,
            content_type: &upload.content_type,
            global_hdr,
            parts: &selected_parts,
            trailer_bytes,
            expected_len: expected_stored_len,
          })
          .await?;
        let entry = BlobEntry {
          blob_id,
          blob_coord: coord,
          ref_cnt: 1,
          crc32c: vcrc,
          size_byte: expected_stored_len,
        };
        (
          placement_for(expected_stored_len, true),
          Vec::new(),
          Some(entry),
          vcrc,
          Some(guard),
          None,
        )
      };

      let blob_ref = blob_entry.as_ref().map(|entry| BlobRef {
        blob_id: entry.blob_id,
        pack_id: 0,
        offset: 0,
        len: entry.size_byte,
        packed: false,
        pool_id: 0,
      });
      let mut extra_rec = ObjectExtraMeta {
        crc32c: crc,
        blob_coord: blob_entry.as_ref().map(|e| e.blob_coord),
        content_type: upload.content_type.clone(),
        opt: upload.opt.clone(),
        checksum: None,
        sse: upload.sse.clone(),
        ext_flags: 0,
        hlc_logical: 0,
      };
      if let Some(manifest) = &manifest_opt {
        extra_rec.set_part_manifest(Some(manifest.clone()));
      }

      for attempt in 0..32_usize {
        let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice()], &[ukey.as_slice()]).await {
          Ok(t) => t,
          Err(err) if err.is_retryable() && attempt < 31 => {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          Err(err) => return Err(err),
        };
        if let Err(err) = self
          .check_publication(session, &res, quota_guard.as_ref())
          .await
        {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }
        // The txn snapshot may predate an abort or part write that completed
        // while this call waited for the exclusive upload lock, so verify the
        // live row instead of trusting the txn snapshot.
        let live = match kv.get_versioned(&ukey, None, None).await {
          Ok(val) => val,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
            continue;
          }
        };
        let Some(live) = live else {
          let _ = txn.rollback().await;
          return Err(S3Error::new(
            S3ErrCode::NoSuchUpload,
            "multipart upload does not exist",
          ));
        };
        if live.version != upload_version {
          let _ = txn.rollback().await;
          return Err(S3Error::new(
            S3ErrCode::PreconditionFailed,
            "key version mismatch",
          ));
        }

        let mut fence_li = Vec::new();
        if let Some(coord) = new_coord {
          match self
            .consume_write_intent_in_txn(&mut txn, &mut fence_li, coord)
            .await
          {
            Ok(true) => {}
            Ok(false) => {
              let _ = txn.rollback().await;
              new_obj_key = None;
              return Err(Self::write_intent_blocked_error());
            }
            Err(err) => {
              should_retry_after_rollback(txn, err, attempt, 32).await?;
              continue;
            }
          }
        }
        let prev_cur = match txn.get(&cur_key, None).await {
          Ok(Some(raw)) => Some(
            decode_row_exact::<ObjectCurrentRecord>(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?,
          ),
          Ok(None) => None,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
            continue;
          }
        };

        if let Some(manifest) = &manifest_opt
          && let Err(err) = self
            .adopt_manifest_blobs_in_txn(&mut txn, &mut fence_li, manifest)
            .await
        {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }

        let outcome = match self
          .write_object_records_in_txn(
            &mut txn,
            &mut fence_li,
            WriteObjectSpec {
              versioning,
              bucket_id,
              bucket,
              key,
              now,
              size_byte: total_size,
              etag,
              multipart_parts: part_cnt,
              placement,
              inline_data: inline_data.clone(),
              blob_ref: blob_ref.clone(),
              new_blob_entry: blob_entry.clone(),
              extra_rec: extra_rec.clone(),
              preferred_kek_id: res.default_kek_id,
              sse_dek,
              prev_cur: prev_cur.as_ref(),
              write_cur_cond: WriteCond::None,
              session,
              event_kind: "complete_multipart",
              etag_str: &etag_str,
            },
          )
          .await
        {
          Ok(outcome) => outcome,
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        };

        let tx_upload_parts = match sum_upload_parts_in_txn(&mut txn, bucket_id, upload_id).await {
          Ok(bytes) => bytes,
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        };
        if tx_upload_parts > 0 {
          let pending_delta = -(i64::try_from(tx_upload_parts)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "pending bytes exceed i64"))?);
          if let Err(err) =
            adjust_pending_mp_bytes_in_txn(kv, &mut txn, &mut fence_li, bucket_id, pending_delta)
              .await
          {
            should_retry_after_rollback(txn, err, attempt, 32).await?;
            continue;
          }
        }
        push_unique_fence(kv, &mut fence_li, &ukey)?;
        push_unique_fence(kv, &mut fence_li, &idx_key)?;
        push_unique_fence(kv, &mut fence_li, &cleanup_key)?;
        // Every part publication rewrites this header. Fence the original
        // selection even if a commit conflict forced us to retry.
        txn.delete_cond(ukey.clone(), WriteCond::IfVersion(upload_version))?;
        txn.delete(idx_key.clone())?;
        txn.put(cleanup_key.clone(), Vec::new())?;

        match QuotaReservation::publish(&mut quota_guard, txn, &fence_li, outcome.delta).await? {
          Ok(commit) => {
            return Ok((outcome, KeyVersion::new(commit.commit_ts), tx_upload_parts));
          }
          Err(err) if is_retryable_kv_err(&err) && attempt < 31 => {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          Err(err) => {
            // A definite upload-row rejection on a row that is already gone means
            // a concurrent abort won; keep the new blob armed for reclaim.
            if matches!(err, KvErr::VersionMismatch | KvErr::KeyNotFound)
              && kv.get(&ukey, None, None).await?.is_none()
            {
              return Err(S3Error::new(
                S3ErrCode::NoSuchUpload,
                "multipart upload does not exist",
              ));
            }
            let undetermined = err == KvErr::Undetermined;
            let s3err = publication_error(err, &mut new_obj_key);
            if undetermined {
              self
                .note_undetermined_publication(
                  new_coord,
                  self.retired_object_intents(&outcome.orphan_blobs),
                )
                .await;
            }
            return Err(s3err);
          }
        }
      }
      Err(S3Error::new(
        S3ErrCode::InternalError,
        "complete_multipart_upload exceeded conflict retries",
      ))
    }
    .await;

    match commit_res {
      Ok((outcome, commit_ts, committed_parts_bytes)) => {
        let had_quota_guard = quota_guard.is_some();
        drop(quota_guard);
        if !had_quota_guard && committed_parts_bytes > 0 {
          let pending_delta = clamp_u64_to_neg_i64(committed_parts_bytes);
          self.quota.apply_mp_pending_commit(
            QuotaScopeKey {
              tenant_id: session.tenant_id,
              bucket_id,
              incarnation: res.incarnation,
            },
            Some(commit_ts),
            pending_delta,
            now,
            false,
          );
        }
        self.record_write_usage(WriteUsageCommit {
          tenant_id: session.tenant_id,
          res: &res,
          commit_ts,
          delta: outcome.delta,
          ingress_bytes: 0,
          now_ms: now,
          had_quota_guard,
        });
        self.apply_obj_stat_delta(outcome.stat_delta).await;

        match self
          .drain_multipart_parts_in_batches(bucket_id, upload_id)
          .await
        {
          Ok(()) => {
            if let Err(err) = self.delete_cleanup_marker(&cleanup_key).await {
              log::warn!(
                "deferred cleanup marker deletion for upload {upload_id}: {}",
                err.message()
              );
            }
          }
          Err(err) => {
            log::warn!(
              "post-commit part drain failed for upload {upload_id}, marker retained: {}",
              err.message()
            );
          }
        }
        if !outcome.orphan_blobs.is_empty() {
          self.delete_orphan_blobs(outcome.orphan_blobs).await;
        }
        let xml = render_complete_multipart(bucket, key, &etag_str);
        let mut resp = Response::new(StatusCode::OK)
          .header("content-type", "application/xml")
          .header("etag", format!("\"{etag_str}\""))
          .body(xml.into_bytes());
        if let Some(vid) = outcome.version_id {
          resp = resp.header("x-amz-version-id", vid);
        }
        Ok(apply_sse_headers(
          resp,
          upload.sse.sse_alg(),
          upload.sse.kms_key_id(),
          upload.sse.sse_c_alg(),
          upload.sse.sse_c_key_md5(),
        ))
      }
      Err(err) => {
        self.reclaim_aborted_blob(new_coord, new_obj_key).await;
        Err(err)
      }
    }
  }
}
