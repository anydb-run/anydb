//! S3 server-side `CopyObject` operation with versionId, SSE-C, tagging directive, and conditionals.

use anydb_obj_s3::{BlobRef, Placement, placement_for};
use anydb_spi_kv::{CdcSource, KeyVersion, KvStore};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use crc32c_simd::crc32c;
use hio::srv::{Ctx, Response, StatusCode};
use hio_exec::try_join;

mod commit;

use commit::{CopyCommitSpec, CopyCommitState, CopyPayload};

use crate::{
  auth::{CAP_S3_READ, CAP_S3_WRITE, QueryParams, denied, now_ms, percent_decode},
  bucket_cfg::BucketVersioningState,
  checksum::{
    SSEC_CHUNK_BYTE, chunked_sealed_total_len, parse_sse_c_headers, seal_sse_c_chunked,
    verify_ssec_object_headers,
  },
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, S3Store, ScopedBlobCoord, SseCAlg, WriteIntentTarget,
    blob_entry_key, compute_etag_bytes, etag_bytes_from_halves, format_etag_bytes,
  },
  multipart::apply_sse_headers,
  object::{check_read_preconditions, validate_object_key},
  object_version::{WriteObjectOutcome, extract_put_headers},
  pack_ops::PackedCopyReq,
  usage_ops::{WriteQuotaReq, WriteUsageCommit},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::render_copy_object,
  xml_config::parse_tagging_header,
};

/// Request inputs of one `CopyObject` operation with optional size cap.
pub(crate) struct CopyObjectReq<'a> {
  pub(crate) dst_bucket: &'a str,
  pub(crate) dst_key: &'a str,
  pub(crate) copy_source: &'a str,
  pub(crate) max_object_bytes: Option<u64>,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Copy variant rejecting sources above an optional scoped `max_object_bytes` limit.
  pub(crate) async fn copy_object_with_limit<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    req: CopyObjectReq<'_>,
  ) -> S3Result<Response> {
    let CopyObjectReq {
      dst_bucket,
      dst_key,
      copy_source,
      max_object_bytes,
    } = req;
    validate_object_key(dst_key)?;
    let (src_bucket, src_key, src_ver) = parse_copy_source(copy_source)?;
    validate_object_key(&src_key)?;
    let src_action = if src_ver.is_some() {
      "s3:GetObjectVersion"
    } else {
      "s3:GetObject"
    };
    let src_res = retry_s3_kv(8, || async {
      self
        .authorize_object(
          session,
          &src_bucket,
          &src_key,
          src_action,
          CapMask::from_raw(CAP_S3_READ),
        )
        .await
    })
    .await?;
    let dst_res = retry_s3_kv(8, || async {
      self
        .authorize_object(
          session,
          dst_bucket,
          dst_key,
          "s3:PutObject",
          CapMask::from_raw(CAP_S3_WRITE),
        )
        .await
    })
    .await?;
    let Some((mut src_cur, mut src_ex_opt, src_is_dm)) = retry_s3_kv(8, || async {
      self
        .load_object_by_version(src_res.resource_id, &src_key, src_ver.as_deref())
        .await
    })
    .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchKey,
        "copy source object does not exist",
      ));
    };
    if src_is_dm {
      return Err(S3Error::new(
        S3ErrCode::InvalidRequest,
        "cannot copy from a delete marker",
      ));
    }
    if max_object_bytes.is_some_and(|limit| src_cur.size_byte > limit) {
      return Err(denied("copy source exceeds scoped max_object_bytes"));
    }

    let src_ssec = parse_sse_c_headers(ctx, true)?;
    verify_ssec_object_headers(
      src_ssec.as_ref(),
      src_ex_opt
        .as_ref()
        .map_or(SseCAlg::None, |e| e.sse.sse_c_alg()),
      src_ex_opt.as_ref().and_then(|e| e.sse.sse_c_key_md5()),
      true,
    )?;

    let src_etag = format_etag_bytes(&src_cur.etag, src_cur.multipart_parts);
    if let Some(resp) = check_read_preconditions(ctx, &src_etag, src_cur.updated_ms, true)? {
      return Ok(resp);
    }

    let dst_if_match = ctx.header("if-match");
    let dst_if_none = ctx.header("if-none-match");
    let replace_meta = ctx
      .header("x-amz-metadata-directive")
      .is_some_and(|v| v.eq_ignore_ascii_case("REPLACE"));
    let replace_tags = ctx
      .header("x-amz-tagging-directive")
      .is_some_and(|v| v.eq_ignore_ascii_case("REPLACE"));

    let ((dst_ver_state, dst_lock_cfg, dst_enc_cfg), prefetched_quota) = try_join(
      retry_s3_kv(8, || async {
        self.load_bucket_write_cfgs(dst_res.resource_id).await
      }),
      retry_s3_kv(8, || async {
        self
          .load_quota_cfg_versioned(dst_res.resource_id, dst_res.incarnation)
          .await
      }),
    )
    .await?;
    let now = now_ms();
    let dst_hdrs = extract_put_headers(ctx, dst_lock_cfg.as_ref(), dst_enc_cfg.as_ref(), now)?;
    let replaced_tags = if replace_tags {
      let tags = match ctx.header("x-amz-tagging") {
        Some(raw) => parse_tagging_header(raw)?,
        None => Vec::new(),
      };
      Some(tags)
    } else {
      None
    };

    let dst_existing = if dst_ver_state != BucketVersioningState::Enabled
      || dst_if_match.is_some()
      || dst_if_none.is_some()
    {
      self
        .load_current_object(dst_res.resource_id, dst_key)
        .await?
    } else {
      None
    };

    let mut quota_guard = self
      .reserve_object_write_quota(WriteQuotaReq {
        session,
        res: &dst_res,
        versioning: dst_ver_state,
        key: dst_key,
        known_prev: Some(dst_existing.as_ref().map(|(c, _)| c)),
        new_size: src_cur.size_byte,
        prefetched_quota: Some(prefetched_quota),
      })
      .await?;

    let src_cipher = self.resolve_read_cipher(
      src_res.tenant_id,
      src_res.resource_id,
      &src_key,
      &src_cur,
      src_ex_opt.as_ref(),
      src_ssec.as_ref(),
    )?;
    let (dst_cipher, eff_dst_kms_id) = self.prepare_write_sse(
      dst_res.tenant_id,
      dst_res.resource_id,
      dst_key,
      dst_hdrs.sse_c.as_ref(),
      dst_hdrs.sse_alg,
      &dst_hdrs.sse_kms_key_id,
    )?;
    let dst_sse_dek = (!dst_hdrs.sse_alg.is_none())
      .then(|| dst_cipher.as_ref().map(|(k, _)| *k))
      .flatten();

    let needs_reencrypt = src_cipher.is_some() || dst_cipher.is_some();
    let (dst_sse_c_alg, dst_sse_c_md5) = match &dst_hdrs.sse_c {
      Some(dk) => (SseCAlg::Aes256, Some(dk.key_md5_raw)),
      None => (SseCAlg::None, None),
    };
    let mut new_ok_cleanup: Option<ObjKey> = None;
    let mut new_coord: Option<ScopedBlobCoord> = None;
    let mut final_etag = src_cur.etag;
    let mut packed_blob_ref: Option<BlobRef> = None;
    let mut packed_release: Option<(u64, u64)> = None;
    let mut commit_undetermined = false;

    let commit_res: S3Result<(WriteObjectOutcome, KeyVersion)> = async {
      let (
        new_inline,
        new_blob_entry,
        final_size,
        final_crc,
        final_placement,
        sse_c_alg,
        sse_c_key_md5,
        intent_guard,
      ) = if needs_reencrypt {
        let src_ver_id = src_ver.as_deref().map(str::to_owned).or_else(|| {
          src_ex_opt.as_ref().and_then(|e| {
            e.stored_version(src_cur.updated_ms, src_cur.version_seq)
              .format_http()
          })
        });
        let mut source = self
          .prepare_reencrypt_source(
            src_res.resource_id,
            &src_key,
            src_ver_id.as_deref(),
            &src_cur,
            src_ex_opt.as_ref(),
            src_cipher,
          )
          .await?;
        let p_size = src_cur.size_byte;
        let dst_stored_len = if dst_cipher.is_some() {
          chunked_sealed_total_len(p_size, SSEC_CHUNK_BYTE as u32)?
        } else {
          p_size
        };
        let plc = placement_for(dst_stored_len, false);
        let (alg, md5_raw) = if let Some(dk) = &dst_hdrs.sse_c {
          (SseCAlg::Aes256, Some(dk.key_md5_raw))
        } else {
          (SseCAlg::None, None)
        };
        if plc == Placement::Inline {
          let mut plain = Vec::with_capacity(usize::try_from(p_size).unwrap_or(0));
          while let Some(chunk) = source.next_plain_chunk(self).await? {
            plain.extend_from_slice(&chunk);
          }
          final_etag = compute_etag_bytes(&plain);
          let stored = if let Some((enc_key, aad)) = &dst_cipher {
            seal_sse_c_chunked(enc_key, aad, &plain)?
          } else {
            plain
          };
          let scrc = crc32c(&stored);
          (stored, None, p_size, scrc, plc, alg, md5_raw, None)
        } else if plc == Placement::Pack {
          let packed = self
            .write_packed_copy_reencrypted(PackedCopyReq {
              session,
              dst_bucket_id: dst_res.resource_id,
              dst_key,
              dst_cipher: dst_cipher.as_ref(),
              dst_content_type: &dst_hdrs.content_type,
              plain_size: p_size,
              source,
            })
            .await?;
          new_coord = packed.coord;
          new_ok_cleanup = packed.obj_cleanup;
          packed_release = packed.release_len.map(|len| (packed.blob_ref.pack_id, len));
          packed_blob_ref = Some(packed.blob_ref);
          final_etag = packed.etag;
          (
            Vec::new(),
            Some(packed.blob_entry),
            p_size,
            packed.crc32c,
            plc,
            alg,
            md5_raw,
            packed.intent_guard,
          )
        } else {
          let bid = self.alloc_blob_id().await?;
          let coord = ScopedBlobCoord::new(
            session.tenant_id,
            dst_res.resource_id,
            BLOB_KIND_OBJECT,
            dst_key,
            bid,
          );
          let ok = coord.to_obj_key()?;
          new_ok_cleanup = Some(ok.clone());
          new_coord = Some(coord);
          let guard = self
            .arm_write_intent(coord, WriteIntentTarget::NewBlob, blob_entry_key(bid))
            .await?;
          let dst_cipher_ref = dst_cipher.as_ref().map(|(k, a)| (k, a.as_slice()));
          let ((ehi, elo), vcrc, stored_len) = self
            .stream_reencrypt_to_obj(source, &ok, dst_cipher_ref, p_size)
            .await?;
          final_etag = etag_bytes_from_halves(ehi, elo);
          let entry = BlobEntry {
            blob_id: bid,
            blob_coord: coord,
            ref_cnt: 1,
            crc32c: vcrc,
            size_byte: stored_len,
          };
          (
            Vec::new(),
            Some(entry),
            p_size,
            vcrc,
            plc,
            alg,
            md5_raw,
            Some(guard),
          )
        }
      } else {
        (
          src_cur.inline_data.clone(),
          None,
          src_cur.size_byte,
          src_ex_opt.as_ref().map_or(0, |e| e.crc32c),
          src_cur.placement,
          SseCAlg::None,
          None,
          None,
        )
      };

      let payload = CopyPayload {
        inline: new_inline,
        blob_entry: new_blob_entry,
        size: final_size,
        crc: final_crc,
        placement: final_placement,
        sse_c_alg,
        sse_c_key_md5,
        etag: final_etag,
        coord: new_coord,
        packed_blob_ref,
        intent_guard,
      };
      self
        .commit_copy_records(
          CopyCommitSpec {
            session,
            src_res_id: src_res.resource_id,
            src_key: &src_key,
            src_ver: src_ver.as_deref(),
            dst_res: &dst_res,
            dst_bucket,
            dst_key,
            dst_ver_state,
            dst_hdrs: &dst_hdrs,
            dst_sse_dek,
            eff_dst_kms_id: &eff_dst_kms_id,
            dst_if_match,
            dst_if_none,
            replace_meta,
            replaced_tags: replaced_tags.as_deref(),
            needs_reencrypt,
            now,
          },
          payload,
          CopyCommitState {
            src_cur: &mut src_cur,
            src_ex_opt: &mut src_ex_opt,
            quota_guard: &mut quota_guard,
            new_ok_cleanup: &mut new_ok_cleanup,
            commit_undetermined: &mut commit_undetermined,
          },
        )
        .await
    }
    .await;

    match commit_res {
      Ok((outcome, commit_ts)) => {
        let had_quota_guard = quota_guard.is_some();
        drop(quota_guard);
        self.record_write_usage(WriteUsageCommit {
          tenant_id: session.tenant_id,
          res: &dst_res,
          commit_ts,
          delta: outcome.delta,
          ingress_bytes: 0,
          now_ms: now,
          had_quota_guard,
        });
        self.apply_obj_stat_delta(outcome.stat_delta).await;
        if !outcome.orphan_blobs.is_empty() {
          self.delete_orphan_blobs(outcome.orphan_blobs).await;
        }
        let etag_out = format_etag_bytes(
          &final_etag,
          if needs_reencrypt {
            0
          } else {
            src_cur.multipart_parts
          },
        );
        let xml = render_copy_object(now, &etag_out);
        let mut resp = Response::new(StatusCode::OK)
          .header("content-type", "application/xml")
          .header("etag", format!("\"{etag_out}\""))
          .body(xml.into_bytes());
        if let Some(vid) = outcome.version_id {
          resp = resp.header("x-amz-version-id", vid);
        }
        if let Some(sv) = src_ex_opt.as_ref().and_then(|e| {
          e.stored_version(src_cur.updated_ms, src_cur.version_seq)
            .format_http()
        }) {
          resp = resp.header("x-amz-copy-source-version-id", sv);
        }
        let resp = apply_sse_headers(
          resp,
          dst_hdrs.sse_alg,
          &eff_dst_kms_id,
          dst_sse_c_alg,
          dst_sse_c_md5,
        );
        Ok(resp)
      }
      Err(err) => {
        self.reclaim_aborted_blob(new_coord, new_ok_cleanup).await;
        if !commit_undetermined {
          self
            .reclaim_aborted_packed_publication(new_coord, packed_release)
            .await;
        }
        Err(err)
      }
    }
  }
}

pub(crate) fn parse_copy_source(raw: &str) -> S3Result<(String, String, Option<String>)> {
  let (no_query, query_part) = match raw.split_once('?') {
    Some((p, q)) => (p, Some(q)),
    None => (raw, None),
  };
  let version_id = if let Some(q) = query_part {
    QueryParams::parse(q)?.get("versionId").map(str::to_owned)
  } else {
    None
  };
  let trimmed = no_query.strip_prefix('/').unwrap_or(no_query);
  let Some((b_raw, k_raw)) = trimmed.split_once('/') else {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "x-amz-copy-source must be /{bucket}/{key}",
    ));
  };
  if b_raw.is_empty() || k_raw.is_empty() {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "invalid x-amz-copy-source",
    ));
  }
  Ok((percent_decode(b_raw)?, percent_decode(k_raw)?, version_id))
}
