//! Multipart upload part verification and bounded-wave streaming assembly.

use core::{cell::RefCell, mem};
use std::rc::Rc;

use anydb_spi_kv::{CdcSource, KeyRange, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, ObjErr, ObjKey, ObjReadSession, ObjStore,
  ObjStreamStore, StreamPutInit,
};
use chunk_aead::{CHUNK_HDR_LEN, CHUNK_MAGIC};
use crc32c_simd::Crc32cHasher;
use hio_exec::join_wave;

use crate::{
  checksum::{decode_and_check_chunk_header, map_chunk_err},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{MultipartPartRecord, S3Store, decode_cfg_exact, mp_part_key, mp_part_range},
  multipart::{MAX_PART_NUMBER, etag_matches_str},
  object_stream::put_cond_for_payload,
  ssec_mp::{read_range_checked_with, read_range_checked_with_session},
  staged_stream::StagedChunkStream,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::CompletePartReq,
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

pub(super) struct MultipartStreamSpec<'a> {
  pub(super) final_ok: &'a ObjKey,
  pub(super) is_encrypted: bool,
  pub(super) content_type: &'a str,
  pub(super) global_hdr: Vec<u8>,
  pub(super) parts: &'a [(MultipartPartRecord, u64)],
  pub(super) trailer_bytes: Vec<u8>,
  pub(super) expected_len: u64,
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
  pub(super) async fn verify_encrypted_part_header(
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

  /// Validates part ordering/ETags across range-scanned `MultipartPartRecord` rows and invokes `on_part`.
  pub(crate) async fn scan_complete_parts_checked<F>(
    &self,
    bucket_id: u64,
    upload_id: u64,
    req_parts: &[CompletePartReq],
    mut on_part: F,
  ) -> S3Result<()>
  where
    F: FnMut(MultipartPartRecord) -> S3Result<()>,
  {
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
    if req_parts.is_empty() {
      return Ok(());
    }

    let kv = self.plane.store();
    let (_, pe) = mp_part_range(bucket_id, upload_id);
    let mut lower = mp_part_key(bucket_id, upload_id, req_parts[0].part_number);
    let mut req_idx = 0usize;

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
        let rec: MultipartPartRecord = decode_cfg_exact(&pair.val)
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
        on_part(rec)?;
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
    Ok(())
  }

  pub(super) async fn scan_and_verify_parts(
    &self,
    bucket_id: u64,
    upload_id: u64,
    req_parts: &[CompletePartReq],
  ) -> S3Result<Vec<(MultipartPartRecord, u64)>> {
    let mut selected = Vec::with_capacity(req_parts.len());
    let mut head_targets: Vec<(usize, ObjKey)> = Vec::new();
    self
      .scan_complete_parts_checked(bucket_id, upload_id, req_parts, |rec| {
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
        Ok(())
      })
      .await?;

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

  pub(super) async fn read_inline_assembled_part(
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
    let reads = mem::take(&mut wave.reads);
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

  pub(super) async fn assemble_multipart_stream(
    &self,
    spec: MultipartStreamSpec<'_>,
  ) -> S3Result<u32> {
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
}
