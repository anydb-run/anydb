//! S3 multipart completion (`CompleteMultipartUpload`) and streaming part assembly.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::crypto::Md5;
use anydb_obj_s3::{
  BlobRef, INLINE_MAX_BYTE, ObjectCurrentRecord, Placement,
  key::{cleanup_upload_key, object_current_key},
  placement_for,
};
use anydb_spi_kv::{CdcSource, KeyRange, KeyVersion, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, ObjErr, ObjKey, ObjReadSession, ObjStore,
  ObjStreamStore, StreamPutInit,
};
use anydb_spi_tenant::{AuthSession, CapMask};
use chunk_aead::{CHUNK_HDR_LEN, CHUNK_MAGIC, PartSpan, encode_mp_header, encode_mp_index_trailer};
use crc32c_simd::{Crc32cHasher, crc32c};
use hio::srv::{Response, StatusCode};
use hio_exec::join_wave;

use crate::{
  auth::{CAP_S3_WRITE, now_ms},
  bucket_cfg::BucketVersioningState,
  checksum::{SseEnvScope, decode_and_check_chunk_header, map_chunk_err},
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, MultipartPartRecord, ObjectExtraMeta, S3Store, ScopedBlobCoord,
    WriteIntentTarget, blob_entry_key, bucket_lifecycle_lock_key, format_etag_bytes,
    format_upload_id, mp_part_key, mp_part_range, mp_upload_index_key, mp_upload_key,
    parse_upload_id, publication_error, push_unique_fence,
  },
  multipart::{MAX_PART_NUMBER, apply_sse_headers, etag_matches_str},
  object::validate_object_key,
  object_stream::put_cond_for_payload,
  object_version::{WriteObjectOutcome, WriteObjectSpec},
  ssec_mp::{read_range_checked_with, read_range_checked_with_session},
  staged_stream::StagedChunkStream,
  usage_ops::{WriteQuotaReq, WriteUsageCommit},
  usage_quota::{QuotaReservation, S3QuotaLeaseSpi, S3UsageSink},
  xml::{CompletePartReq, parse_complete_multipart_xml, render_complete_multipart},
};

const PART_SCAN_BATCH: usize = 256;
const PART_HEAD_CONCURRENCY: usize = 16;
const STAGED_WAVE_CHUNKS: usize = 16;

enum WaveStageItem {
  Inline(usize),
  ReadChunk,
}

struct ChunkReadTask {
  ok: ObjKey,
  session: Option<Rc<ObjReadSession>>,
  off: u64,
  len: u32,
}

pub(crate) struct CompleteMultipartMaxBytesReq<'a> {
  pub(crate) bucket: &'a str,
  pub(crate) key: &'a str,
  pub(crate) upload_id_raw: &'a str,
  pub(crate) body: &'a [u8],
  pub(crate) max_object_bytes: u64,
}

struct MultipartStreamSpec<'a> {
  final_ok: &'a ObjKey,
  is_encrypted: bool,
  content_type: &'a str,
  global_hdr: Vec<u8>,
  parts: &'a [(MultipartPartRecord, u64)],
  trailer_bytes: Vec<u8>,
  expected_len: u64,
}

struct AssemblyWave<'a> {
  parts: &'a [(MultipartPartRecord, u64)],
  items: Vec<WaveStageItem>,
  reads: Vec<ChunkReadTask>,
  hasher: Crc32cHasher,
  staged: StagedChunkStream,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  async fn verify_encrypted_part_header(
    &self,
    p: &MultipartPartRecord,
    stored_len: u64,
  ) -> S3Result<()> {
    let hdr_raw = if let Some(coord) = p.blob_coord {
      let peek_len = u32::try_from(stored_len.min(CHUNK_HDR_LEN as u64))
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "peek len overflow"))?;
      let ok = coord.to_obj_key()?;
      read_range_checked_with(
        &self.obj,
        &ok,
        0,
        peek_len,
        "short read probing multipart part CHKAEAD1 header",
      )
      .await?
    } else {
      if !p.inline_data.starts_with(CHUNK_MAGIC) {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "inline encrypted multipart part missing CHKAEAD1 header",
        ));
      }
      p.inline_data.clone()
    };
    let hdr = decode_and_check_chunk_header(&hdr_raw, p.size_byte)?;
    let exp_stored = hdr.total_sealed_len().map_err(map_chunk_err)?;
    if stored_len != exp_stored {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "multipart part CHKAEAD1 stored length mismatch against MultipartPartRecord",
      ));
    }
    Ok(())
  }

  async fn scan_and_verify_parts(
    &self,
    bucket_id: u64,
    upload_id: u64,
    req_parts: &[CompletePartReq],
  ) -> S3Result<Vec<(MultipartPartRecord, u64)>> {
    let mut prev_num = 0u32;
    for req_p in req_parts {
      if req_p.part_number == 0 || req_p.part_number > MAX_PART_NUMBER {
        return Err(S3Error::new(S3ErrCode::InvalidPart, "invalid part number"));
      }
      if req_p.part_number <= prev_num {
        return Err(S3Error::new(
          S3ErrCode::InvalidPartOrder,
          "parts must be ordered in strictly ascending partNumber",
        ));
      }
      prev_num = req_p.part_number;
    }

    let kv = self.plane.store();
    let (_, pe) = mp_part_range(bucket_id, upload_id);
    let mut lower = mp_part_key(bucket_id, upload_id, req_parts[0].part_number);
    let mut req_idx = 0usize;
    let mut selected = Vec::with_capacity(req_parts.len());
    let mut head_targets: Vec<(usize, ObjKey)> = Vec::new();

    while req_idx < req_parts.len() {
      let pairs = kv
        .scan(
          &KeyRange::forward(lower.clone(), pe.clone(), PART_SCAN_BATCH),
          None,
          None,
        )
        .await?;
      if pairs.is_empty() {
        return Err(S3Error::new(
          S3ErrCode::InvalidPart,
          format!("part {} does not exist", req_parts[req_idx].part_number),
        ));
      }
      let batch_len = pairs.len();
      let mut last_key = Vec::new();
      for pair in pairs {
        last_key = pair.key;
        if req_idx >= req_parts.len() {
          break;
        }
        let rec: MultipartPartRecord = icode::decode(&pair.val)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartPartRecord"))?;
        let target = &req_parts[req_idx];
        if rec.part_number < target.part_number {
          continue;
        }
        if rec.part_number > target.part_number {
          return Err(S3Error::new(
            S3ErrCode::InvalidPart,
            format!("part {} does not exist", target.part_number),
          ));
        }
        rec.check_scope(bucket_id, Some((upload_id, &last_key)))?;
        if !etag_matches_str(&rec.etag, &target.etag) {
          return Err(S3Error::new(
            S3ErrCode::InvalidPart,
            format!("part {} ETag mismatch", target.part_number),
          ));
        }
        if rec.stored_byte > 0 {
          let stored_len = rec.stored_byte;
          selected.push((rec, stored_len));
        } else if let Some(coord) = rec.blob_coord {
          let ok = coord.to_obj_key()?;
          let idx = selected.len();
          selected.push((rec, 0));
          head_targets.push((idx, ok));
        } else {
          let inline_len = rec.inline_data.len() as u64;
          selected.push((rec, inline_len));
        }
        req_idx += 1;
      }
      if req_idx >= req_parts.len() {
        break;
      }
      if batch_len < PART_SCAN_BATCH {
        return Err(S3Error::new(
          S3ErrCode::InvalidPart,
          format!("part {} does not exist", req_parts[req_idx].part_number),
        ));
      }
      last_key.push(0);
      lower = last_key;
    }

    if head_targets.len() == 1 {
      if let Some((idx, ok)) = head_targets.pop() {
        selected[idx].1 = self.obj.head(&ok).await?.size_byte;
      }
    } else if head_targets.len() > 1 {
      let head_results = join_wave(
        head_targets.into_iter().map(|(idx, ok)| async move {
          let meta = self.obj.head(&ok).await?;
          Ok::<_, S3Error>((idx, meta.size_byte))
        }),
        PART_HEAD_CONCURRENCY,
      )
      .await;
      for res in head_results {
        let (idx, size_byte) = res?;
        selected[idx].1 = size_byte;
      }
    }
    Ok(selected)
  }

  async fn read_inline_assembled_part(
    &self,
    p: &MultipartPartRecord,
    stored_len: u64,
    out: &mut Vec<u8>,
  ) -> S3Result<()> {
    let Some(coord) = p.blob_coord else {
      out.extend_from_slice(&p.inline_data);
      return Ok(());
    };
    let ok = coord.to_obj_key()?;
    if stored_len <= DEFAULT_CHUNK_BYTE as u64 {
      let len = u32::try_from(stored_len)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk read length overflow"))?;
      if len > 0 {
        let chunk = read_range_checked_with(
          &self.obj,
          &ok,
          0,
          len,
          "short read assembling inline multipart object",
        )
        .await?;
        out.extend_from_slice(&chunk);
      }
      return Ok(());
    }
    let session = self.obj.open_read_session(&ok).await?;
    let mut off = 0u64;
    while off < stored_len {
      let rem = (stored_len - off).min(DEFAULT_CHUNK_BYTE as u64);
      let len = u32::try_from(rem)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk read length overflow"))?;
      let chunk = read_range_checked_with_session(
        &self.obj,
        &session,
        off,
        len,
        "short read assembling inline multipart object",
      )
      .await?;
      off = off.saturating_add(chunk.len() as u64);
      out.extend_from_slice(&chunk);
    }
    Ok(())
  }

  async fn flush_assembly_wave(&self, wave: &mut AssemblyWave<'_>) -> S3Result<()> {
    if wave.items.is_empty() {
      return Ok(());
    }
    let reads = core::mem::take(&mut wave.reads);
    let read_results = if reads.is_empty() {
      Vec::new()
    } else if reads.len() == 1 {
      let task = &reads[0];
      let res = match &task.session {
        Some(session) => {
          read_range_checked_with_session(
            &self.obj,
            session,
            task.off,
            task.len,
            "short read assembling multipart stream",
          )
          .await
        }
        None => {
          read_range_checked_with(
            &self.obj,
            &task.ok,
            task.off,
            task.len,
            "short read assembling multipart stream",
          )
          .await
        }
      };
      vec![res]
    } else {
      join_wave(
        reads.into_iter().map(|task| async move {
          match task.session {
            Some(session) => {
              read_range_checked_with_session(
                &self.obj,
                &session,
                task.off,
                task.len,
                "short read assembling multipart stream",
              )
              .await
            }
            None => {
              read_range_checked_with(
                &self.obj,
                &task.ok,
                task.off,
                task.len,
                "short read assembling multipart stream",
              )
              .await
            }
          }
        }),
        MAX_INFLIGHT_CHUNKS,
      )
      .await
    };
    let mut read_iter = read_results.into_iter();
    for item in wave.items.drain(..) {
      match item {
        WaveStageItem::Inline(idx) => {
          let data = &wave.parts[idx].0.inline_data;
          wave.hasher.update(data);
          wave.staged.push_slice(data)?;
        }
        WaveStageItem::ReadChunk => {
          let chunk = read_iter
            .next()
            .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing staged wave chunk"))??;
          wave.hasher.update(&chunk);
          wave.staged.push_chunk(chunk)?;
        }
      }
    }
    Ok(())
  }

  async fn assemble_multipart_stream(&self, spec: MultipartStreamSpec<'_>) -> S3Result<u32> {
    let MultipartStreamSpec {
      final_ok,
      is_encrypted,
      content_type,
      global_hdr,
      parts,
      trailer_bytes,
      expected_len,
    } = spec;
    // Stage part reads into a bounded memory/spill queue BEFORE opening `put_stream`
    // so backends that hold a single-writer catalog gate across `put_stream` never deadlock on `range_read`.
    let mut wave = AssemblyWave {
      parts,
      items: Vec::with_capacity(STAGED_WAVE_CHUNKS),
      reads: Vec::with_capacity(STAGED_WAVE_CHUNKS),
      hasher: Crc32cHasher::new(),
      staged: StagedChunkStream::new(),
    };
    if !global_hdr.is_empty() {
      wave.hasher.update(&global_hdr);
      wave.staged.push_slice(&global_hdr)?;
    }

    for (part_idx, (p, stored_len)) in parts.iter().enumerate() {
      if let Some(coord) = p.blob_coord {
        let ok = coord.to_obj_key()?;
        let session = if *stored_len > DEFAULT_CHUNK_BYTE as u64 {
          Some(Rc::new(self.obj.open_read_session(&ok).await?))
        } else {
          None
        };
        let mut off = 0_u64;
        while off < *stored_len {
          let rem = (*stored_len - off).min(DEFAULT_CHUNK_BYTE as u64);
          let len = u32::try_from(rem)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "multipart chunk len overflow"))?;
          wave.items.push(WaveStageItem::ReadChunk);
          wave.reads.push(ChunkReadTask {
            ok: ok.clone(),
            session: session.clone(),
            off,
            len,
          });
          off = off.saturating_add(u64::from(len));
          if wave.reads.len() >= STAGED_WAVE_CHUNKS {
            self.flush_assembly_wave(&mut wave).await?;
          }
        }
      } else if !p.inline_data.is_empty() {
        wave.items.push(WaveStageItem::Inline(part_idx));
      }
    }
    self.flush_assembly_wave(&mut wave).await?;

    if !trailer_bytes.is_empty() {
      wave.hasher.update(&trailer_bytes);
      wave.staged.push_slice(&trailer_bytes)?;
    }

    let crc = wave.hasher.finalize();
    let cond = put_cond_for_payload(is_encrypted, content_type);
    let init = StreamPutInit::new(final_ok.clone(), cond).with_checksum_alg(ChecksumAlg::Crc32c);
    let staged_cell = RefCell::new(wave.staged);
    let stage_err: RefCell<Option<S3Error>> = RefCell::new(None);
    let meta = match self
      .obj
      .put_stream(init, || async {
        match staged_cell.borrow_mut().next_chunk() {
          Ok(chunk) => Ok(chunk),
          Err(err) => {
            let msg = err.message().to_owned();
            *stage_err.borrow_mut() = Some(err);
            Err(ObjErr::Backend(msg.into()))
          }
        }
      })
      .await
    {
      Ok(meta) => meta,
      Err(err) => {
        if let Some(saved) = stage_err.into_inner() {
          return Err(saved);
        }
        return Err(err.into());
      }
    };

    if meta.size_byte != expected_len {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "assembled multipart object size mismatch",
      ));
    }
    if meta.checksum.alg == ChecksumAlg::Crc32c && meta.checksum.value != crc {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "assembled multipart object CRC32C mismatch",
      ));
    }
    Ok(crc)
  }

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
    let mut quota_guard = retry_s3_kv(8, || async {
      self
        .reserve_object_write_quota(WriteQuotaReq {
          session,
          res: &res,
          versioning,
          key,
          known_prev: Some(known_prev_cur.as_ref().map(|(c, _)| c)),
          new_size: total_size,
        })
        .await
    })
    .await?;

    let is_encrypted = !upload.sse.sse_c_alg().is_none() || !upload.sse.sse_alg().is_none();
    let (global_hdr, trailer_bytes, expected_stored_len) = if is_encrypted {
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
      (Vec::new(), Vec::new(), total_size)
    };

    let sse_dek = if !upload.sse.sse_alg().is_none() {
      let dek = self.sse_provider.borrow().unwrap_dek(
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

    let commit_res: S3Result<(WriteObjectOutcome, KeyVersion)> = async {
      let (placement, inline_data, blob_entry, crc, _intent_guard) =
        if expected_stored_len <= INLINE_MAX_BYTE {
          let cap = usize::try_from(expected_stored_len).unwrap_or(0);
          let mut assembled = Vec::with_capacity(cap);
          assembled.extend_from_slice(&global_hdr);
          for (p, stored_len) in &selected_parts {
            self
              .read_inline_assembled_part(p, *stored_len, &mut assembled)
              .await?;
          }
          assembled.extend_from_slice(&trailer_bytes);
          let c = crc32c(&assembled);
          (Placement::Inline, assembled, None, c, None)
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
      let extra_rec = ObjectExtraMeta {
        crc32c: crc,
        blob_coord: blob_entry.as_ref().map(|e| e.blob_coord),
        content_type: upload.content_type.clone(),
        opt: upload.opt.clone(),
        checksum: None,
        sse: upload.sse.clone(),
        ext_flags: 0,
        hlc_logical: 0,
      };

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
            icode::decode::<ObjectCurrentRecord>(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?,
          ),
          Ok(None) => None,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
            continue;
          }
        };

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

        push_unique_fence(kv, &mut fence_li, &ukey)?;
        push_unique_fence(kv, &mut fence_li, &idx_key)?;
        push_unique_fence(kv, &mut fence_li, &cleanup_key)?;
        // Every part publication rewrites this header. Fence the original
        // selection even if a commit conflict forced us to retry.
        txn.delete_cond(ukey.clone(), WriteCond::IfVersion(upload_version))?;
        txn.delete(idx_key.clone())?;
        txn.put(cleanup_key.clone(), Vec::new())?;

        match QuotaReservation::publish(&mut quota_guard, txn, &fence_li, outcome.delta).await? {
          Ok(commit) => return Ok((outcome, KeyVersion::new(commit.commit_ts))),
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
      Ok((outcome, commit_ts)) => {
        let had_quota_guard = quota_guard.is_some();
        drop(quota_guard);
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
