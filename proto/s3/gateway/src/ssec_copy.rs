//! Streaming chunked-AEAD copy source reader and bounded-memory re-encryption writer.

mod source;

use core::cell::RefCell;

use anydb_base::crypto::Md5;
use anydb_obj_s3::{ObjectCurrentRecord, Placement};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, ObjErr, ObjKey, ObjResult, ObjStore, ObjStreamStore, StreamPutInit,
};
use chunk_aead::{ChunkCfg, ChunkCoalescer};
use crc32c_simd::{Crc32cHasher, crc32c};

pub(crate) use self::source::CopyPlainSource;
use crate::{
  checksum::{ChunkedOpenReq, map_chunk_err, open_chunked_stored_checked},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{ObjectExtraMeta, S3Store, SseAlg, etag_halves_from_bytes, format_upload_id},
  object_stream::put_cond_for_payload,
  ssec_mp::SsecObjLayout,
  staged_stream::StagedChunkStream,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

pub(crate) struct ReencryptSourceReq<'a> {
  pub(crate) src_bucket_id: u64,
  pub(crate) src_key: &'a str,
  pub(crate) src_version_id: Option<&'a str>,
  pub(crate) src_cur: &'a ObjectCurrentRecord,
  pub(crate) src_ex: Option<&'a ObjectExtraMeta>,
  pub(crate) src_cipher: Option<([u8; 32], Vec<u8>)>,
  pub(crate) range_bounds: Option<(u64, u64)>,
}

async fn poll_copy_chunk<B, O, S, L>(
  store: &S3Store<B, O, S, L>,
  src_cell: &RefCell<Option<CopyPlainSource>>,
  src_err: &RefCell<Option<S3Error>>,
) -> ObjResult<Option<Vec<u8>>>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  let mut src = src_cell
    .borrow_mut()
    .take()
    .ok_or_else(|| ObjErr::Backend("copy source stream re-entered".into()))?;
  let next_res = src.next_plain_chunk(store).await;
  *src_cell.borrow_mut() = Some(src);
  match next_res {
    Ok(opt) => Ok(opt),
    Err(err) => {
      let msg = err.message().to_owned();
      *src_err.borrow_mut() = Some(err);
      Err(ObjErr::Backend(msg.into()))
    }
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn prepare_reencrypt_source(
    &self,
    src_bucket_id: u64,
    src_key: &str,
    src_version_id: Option<&str>,
    src_cur: &ObjectCurrentRecord,
    src_ex: Option<&ObjectExtraMeta>,
    src_cipher: Option<([u8; 32], Vec<u8>)>,
  ) -> S3Result<CopyPlainSource> {
    self
      .prepare_reencrypt_source_range(ReencryptSourceReq {
        src_bucket_id,
        src_key,
        src_version_id,
        src_cur,
        src_ex,
        src_cipher,
        range_bounds: None,
      })
      .await
  }

  pub(crate) async fn prepare_reencrypt_source_range(
    &self,
    req: ReencryptSourceReq<'_>,
  ) -> S3Result<CopyPlainSource> {
    let ReencryptSourceReq {
      src_bucket_id,
      src_key,
      src_version_id,
      src_cur,
      src_ex,
      src_cipher,
      range_bounds,
    } = req;
    let slice_plain = |plain: Vec<u8>| -> S3Result<CopyPlainSource> {
      let sliced = match range_bounds {
        Some((start, end)) => {
          let s = usize::try_from(start)
            .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "copy source range invalid"))?;
          let e = usize::try_from(end)
            .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "copy source range invalid"))?;
          plain
            .get(s..=e)
            .ok_or_else(|| S3Error::new(S3ErrCode::InvalidArgument, "copy source range invalid"))?
            .to_vec()
        }
        None => plain,
      };
      Ok(CopyPlainSource::Inline(sliced))
    };
    if src_cur.blob_ref.as_ref().is_some_and(|b| b.packed) {
      let plain = self
        .read_packed_plain_for_copy(
          src_cur,
          src_ex,
          src_bucket_id,
          src_key,
          src_version_id,
          src_cipher.as_ref(),
        )
        .await?;
      return slice_plain(plain);
    }
    let sse_alg = src_ex.map_or(SseAlg::None, |e| e.sse.sse_alg());
    let kms_key_id = src_ex.map_or("", |e| e.sse.kms_key_id()).to_owned();
    if src_cur.placement == Placement::Inline {
      let plain = if let Some((dec_key, base_aad)) = src_cipher {
        open_chunked_stored_checked(
          &ChunkedOpenReq {
            key: &dec_key,
            bucket_id: src_bucket_id,
            obj_key: src_key,
            sse_alg,
            kms_key_id: &kms_key_id,
            aad: &base_aad,
            multipart_parts: src_cur.multipart_parts,
            expected_plain_len: Some(src_cur.size_byte),
          },
          &src_cur.inline_data,
        )?
      } else {
        if let Some(exp) = src_ex.map(|e| e.crc32c).filter(|&c| c != 0)
          && crc32c(&src_cur.inline_data) != exp
        {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            "copy source payload failed CRC32C integrity check",
          ));
        }
        src_cur.inline_data.clone()
      };
      return slice_plain(plain);
    }
    let extra = src_ex.ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "missing source ObjectExtraMeta for out-of-line copy",
      )
    })?;
    if let Some(manifest) = extra.part_manifest() {
      if src_cur.size_byte == 0 {
        return Ok(CopyPlainSource::Inline(Vec::new()));
      }
      let (range_start, range_end) = match range_bounds {
        Some((start, end)) => {
          if start > end || end >= src_cur.size_byte {
            return Err(S3Error::new(
              S3ErrCode::InvalidArgument,
              "copy source range out of object bounds",
            ));
          }
          (start, end)
        }
        None => (0, src_cur.size_byte - 1),
      };
      let first_idx = manifest
        .parts
        .partition_point(|p| p.plain_off.saturating_add(p.plain_len) <= range_start);
      let mut matching = Vec::new();
      for entry in manifest.parts.iter().skip(first_idx) {
        if entry.plain_off > range_end {
          break;
        }
        if entry.plain_len > 0 {
          matching.push(entry.clone());
        }
      }
      let expected_crc = (range_bounds.is_none() && src_cipher.is_none() && extra.crc32c != 0)
        .then_some(extra.crc32c);
      return Ok(CopyPlainSource::Manifest {
        entries: matching,
        bucket_id: src_bucket_id,
        key: src_key.to_owned(),
        sse_alg,
        kms_key_id,
        upload_id: format_upload_id(manifest.upload_id),
        enc_key: src_cipher.map(|(k, _)| k),
        range_start,
        range_end,
        idx: 0,
        off_in_part: 0,
        part_hdr: None,
        chunk_idx: 0,
        expected_crc,
        crc_acc: Crc32cHasher::new(),
      });
    }
    let coord = extra.blob_coord.ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "missing source ScopedBlobCoord for out-of-line copy",
      )
    })?;
    let obj_key = coord.to_obj_key()?;
    let Some((enc_key, base_aad)) = src_cipher else {
      let (off, end_excl, expected_crc) = match range_bounds {
        Some((start, end)) => {
          if start > end || end >= src_cur.size_byte {
            return Err(S3Error::new(
              S3ErrCode::InvalidArgument,
              "copy source range out of object bounds",
            ));
          }
          (start, end + 1, None)
        }
        None => {
          let exp = if extra.crc32c != 0 {
            let obj_meta = self.obj.head(&obj_key).await?;
            if obj_meta.size_byte != src_cur.size_byte
              || (obj_meta.checksum.alg == ChecksumAlg::Crc32c
                && obj_meta.checksum.value != extra.crc32c)
            {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "copy source failed pre-stream integrity check",
              ));
            }
            if src_cur.size_byte == 0 {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "copy source payload failed CRC32C integrity check",
              ));
            }
            Some(extra.crc32c)
          } else {
            None
          };
          (0, src_cur.size_byte, exp)
        }
      };
      return Ok(CopyPlainSource::PlainObj {
        obj_key,
        end_excl,
        off,
        expected_crc,
        crc_acc: Crc32cHasher::new(),
      });
    };
    match self
      .probe_ssec_layout(&obj_key, src_cur.multipart_parts, src_cur.size_byte)
      .await?
    {
      SsecObjLayout::Chunked { hdr } => {
        let (range_start, range_end, next_idx, end_idx_excl) = match range_bounds {
          Some((start, end)) => {
            if hdr.plain_len == 0 || start > end || end >= hdr.plain_len {
              return Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "copy source range out of CHKAEAD1 bounds",
              ));
            }
            let c = u64::from(hdr.chunk_plain_len);
            (start, end, start / c, (end / c).saturating_add(1))
          }
          None if hdr.plain_len == 0 => (0, 0, 0, 0),
          None => (
            0,
            hdr.plain_len - 1,
            0,
            hdr.plain_len.div_ceil(u64::from(hdr.chunk_plain_len)),
          ),
        };
        Ok(CopyPlainSource::EncryptedChunked {
          obj_key,
          enc_key,
          base_aad,
          hdr,
          range_start,
          range_end,
          next_idx,
          end_idx_excl,
        })
      }
      SsecObjLayout::Multipart { upload_id, spans } => {
        let total_plain = spans
          .last()
          .map_or(0, |s| s.plain_off.saturating_add(s.plain_len));
        let (range_start, range_end, span_idx) = match range_bounds {
          Some((start, end)) => {
            if total_plain == 0 || start > end || end >= total_plain {
              return Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "copy source range out of CHKMP001 bounds",
              ));
            }
            let idx = spans.partition_point(|s| s.plain_off.saturating_add(s.plain_len) <= start);
            (start, end, idx)
          }
          None if total_plain == 0 => (0, 0, spans.len()),
          None => (0, total_plain - 1, 0),
        };
        Ok(CopyPlainSource::EncryptedMultipart {
          obj_key,
          enc_key,
          bucket_id: src_bucket_id,
          key: src_key.to_owned(),
          sse_alg,
          kms_key_id,
          upload_id,
          spans,
          range_start,
          range_end,
          span_idx,
          part_hdr: None,
          chunk_idx: 0,
        })
      }
    }
  }

  pub(crate) async fn stream_reencrypt_to_obj(
    &self,
    source: CopyPlainSource,
    dst_obj_key: &ObjKey,
    dst_cipher: Option<(&[u8; 32], &[u8])>,
    expected_plain_len: u64,
  ) -> S3Result<((u64, u64), u32, u64)> {
    let mut coalescer = ChunkCoalescer::new(ChunkCfg::default(), dst_cipher, expected_plain_len)
      .map_err(map_chunk_err)?;
    let src_cell = RefCell::new(Some(source));
    let src_err: RefCell<Option<S3Error>> = RefCell::new(None);
    let mut etag_hasher = Md5::new();
    let mut staged = StagedChunkStream::new();

    loop {
      if let Some(out) = coalescer.pop_ready_chunk() {
        staged.push_chunk(out)?;
        continue;
      }
      if coalescer.is_eof() {
        break;
      }
      if coalescer.pump_pending().map_err(map_chunk_err)? {
        continue;
      }
      let next_chunk = match poll_copy_chunk(self, &src_cell, &src_err).await {
        Ok(chunk) => chunk,
        Err(err) => {
          if let Some(saved) = src_err.into_inner() {
            return Err(saved);
          }
          return Err(err.into());
        }
      };
      match next_chunk {
        Some(chunk) => {
          if !chunk.is_empty() {
            etag_hasher.update(&chunk);
          }
          coalescer.push_owned_chunk(chunk).map_err(map_chunk_err)?;
        }
        None => coalescer.finish().map_err(map_chunk_err)?,
      }
    }

    let cond = put_cond_for_payload(dst_cipher.is_some(), "");
    let init = StreamPutInit::new(dst_obj_key.clone(), cond).with_checksum_alg(ChecksumAlg::Crc32c);
    let staged_cell = RefCell::new(staged);
    let stage_err: RefCell<Option<S3Error>> = RefCell::new(None);
    let put_res = self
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
      .await;

    let meta = match put_res {
      Ok(meta) => meta,
      Err(err) => {
        if let Some(saved) = stage_err.into_inner() {
          return Err(saved);
        }
        return Err(err.into());
      }
    };
    let stats = coalescer.into_stats();
    if stats.plain_total != expected_plain_len {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "copy source plaintext length mismatch during re-encryption",
      ));
    }
    if meta.size_byte != stats.stored_total {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "copy streamed object size mismatch after write",
      ));
    }
    if meta.checksum.alg == ChecksumAlg::Crc32c && meta.checksum.value != stats.crc32c {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "copy streamed object CRC32C mismatch after write",
      ));
    }
    let digest = etag_hasher.finalize();
    Ok((
      etag_halves_from_bytes(&digest),
      stats.crc32c,
      stats.stored_total,
    ))
  }
}
