//! Streaming plain-chunk source variants for SSE / manifest / packed re-encrypt copy.

use core::mem;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{DEFAULT_CHUNK_BYTE, ObjKey, ObjStore, ObjStreamStore};
use chunk_aead::{ChunkHeader, PartSpan};
use crc32c_simd::Crc32cHasher;

use crate::{
  checksum::{ChunkedOpenReq, open_chunked_stored_checked, sse_part_aad},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{ManifestPartEntry, S3Store, SseAlg},
  ssec_mp::{SsecChunkSpanReq, read_range_checked_with, read_ssec_chunk_span},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

pub(crate) enum CopyPlainSource {
  Inline(Vec<u8>),
  PlainObj {
    obj_key: ObjKey,
    end_excl: u64,
    off: u64,
    expected_crc: Option<u32>,
    crc_acc: Crc32cHasher,
  },
  EncryptedChunked {
    obj_key: ObjKey,
    enc_key: [u8; 32],
    base_aad: Vec<u8>,
    hdr: ChunkHeader,
    range_start: u64,
    range_end: u64,
    next_idx: u64,
    end_idx_excl: u64,
  },
  EncryptedMultipart {
    obj_key: ObjKey,
    enc_key: [u8; 32],
    bucket_id: u64,
    key: String,
    sse_alg: SseAlg,
    kms_key_id: String,
    upload_id: String,
    spans: Vec<PartSpan>,
    range_start: u64,
    range_end: u64,
    span_idx: usize,
    part_hdr: Option<ChunkHeader>,
    chunk_idx: u64,
  },
  Manifest {
    entries: Vec<ManifestPartEntry>,
    bucket_id: u64,
    key: String,
    sse_alg: SseAlg,
    kms_key_id: String,
    upload_id: String,
    enc_key: Option<[u8; 32]>,
    range_start: u64,
    range_end: u64,
    idx: usize,
    off_in_part: u64,
    part_hdr: Option<ChunkHeader>,
    chunk_idx: u64,
    expected_crc: Option<u32>,
    crc_acc: Crc32cHasher,
  },
}

impl CopyPlainSource {
  pub(crate) async fn next_plain_chunk<B, O, S, L>(
    &mut self,
    store: &S3Store<B, O, S, L>,
  ) -> S3Result<Option<Vec<u8>>>
  where
    B: KvStore + CdcSource + Clone + 'static,
    O: ObjStore + ObjStreamStore + Clone + 'static,
    S: S3UsageSink + 'static,
    L: S3QuotaLeaseSpi + 'static,
  {
    match self {
      Self::Inline(buf) => {
        if buf.is_empty() {
          Ok(None)
        } else {
          Ok(Some(mem::take(buf)))
        }
      }
      Self::PlainObj {
        obj_key,
        end_excl,
        off,
        expected_crc,
        crc_acc,
      } => {
        if *off >= *end_excl {
          return Ok(None);
        }
        let step = (*end_excl - *off).min(DEFAULT_CHUNK_BYTE as u64);
        let len = u32::try_from(step)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "copy source chunk overflow"))?;
        let chunk = read_range_checked_with(
          &store.obj,
          obj_key,
          *off,
          len,
          "short read on plaintext copy source",
        )
        .await?;
        *off = off.saturating_add(len as u64);
        if let Some(exp) = expected_crc {
          crc_acc.update(&chunk);
          if *off >= *end_excl && mem::replace(crc_acc, Crc32cHasher::new()).finalize() != *exp {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "copy source payload failed CRC32C integrity check",
            ));
          }
        }
        Ok(Some(chunk))
      }
      Self::EncryptedChunked {
        obj_key,
        enc_key,
        base_aad,
        hdr,
        range_start,
        range_end,
        next_idx,
        end_idx_excl,
      } => {
        if *next_idx >= *end_idx_excl {
          return Ok(None);
        }
        let idx = *next_idx;
        *next_idx += 1;
        let c = u64::from(hdr.chunk_plain_len);
        let chunk_start = idx.saturating_mul(c);
        let chunk_end = chunk_start
          .saturating_add(c)
          .min(hdr.plain_len)
          .saturating_sub(1);
        let p_start = chunk_start.max(*range_start);
        let p_end = chunk_end.min(*range_end);
        let mut plain_chunk = Vec::new();
        read_ssec_chunk_span(
          &store.obj,
          &SsecChunkSpanReq {
            obj_key,
            ssec_key: enc_key,
            aad: base_aad,
            data_off: 0,
            hdr: *hdr,
            p_start,
            p_end,
          },
          &mut plain_chunk,
        )
        .await?;
        Ok(Some(plain_chunk))
      }
      Self::EncryptedMultipart {
        obj_key,
        enc_key,
        bucket_id,
        key,
        sse_alg,
        kms_key_id,
        upload_id,
        spans,
        range_start,
        range_end,
        span_idx,
        part_hdr,
        chunk_idx,
      } => {
        while *span_idx < spans.len() {
          let span = spans[*span_idx];
          if span.plain_off > *range_end {
            *span_idx = spans.len();
            break;
          }
          if span.plain_len == 0 {
            *span_idx += 1;
            *part_hdr = None;
            *chunk_idx = 0;
            continue;
          }
          let span_rel_start = range_start.saturating_sub(span.plain_off);
          let span_rel_end = range_end
            .saturating_sub(span.plain_off)
            .min(span.plain_len - 1);
          let hdr = match *part_hdr {
            Some(h) => h,
            None => {
              let h = store.load_part_chunk_header(obj_key, &span).await?;
              let c = u64::from(h.chunk_plain_len);
              *chunk_idx = span_rel_start / c;
              *part_hdr = Some(h);
              h
            }
          };
          let c = u64::from(hdr.chunk_plain_len);
          let end_chunk_excl = (span_rel_end / c).saturating_add(1);
          if *chunk_idx >= end_chunk_excl {
            *span_idx += 1;
            *part_hdr = None;
            *chunk_idx = 0;
            continue;
          }
          let idx = *chunk_idx;
          *chunk_idx += 1;
          let chunk_start = idx.saturating_mul(c);
          let chunk_end = chunk_start
            .saturating_add(c)
            .min(span.plain_len)
            .saturating_sub(1);
          let p_start = chunk_start.max(span_rel_start);
          let p_end = chunk_end.min(span_rel_end);
          let part_aad = sse_part_aad(
            *bucket_id,
            key,
            *sse_alg,
            kms_key_id,
            upload_id,
            span.part_num,
          )?;
          let mut plain_chunk = Vec::new();
          read_ssec_chunk_span(
            &store.obj,
            &SsecChunkSpanReq {
              obj_key,
              ssec_key: enc_key,
              aad: &part_aad,
              data_off: span.data_off,
              hdr,
              p_start,
              p_end,
            },
            &mut plain_chunk,
          )
          .await?;
          return Ok(Some(plain_chunk));
        }
        Ok(None)
      }
      Self::Manifest {
        entries,
        bucket_id,
        key,
        sse_alg,
        kms_key_id,
        upload_id,
        enc_key,
        range_start,
        range_end,
        idx,
        off_in_part,
        part_hdr,
        chunk_idx,
        expected_crc,
        crc_acc,
      } => {
        while *idx < entries.len() {
          let entry = &entries[*idx];
          if entry.plain_off > *range_end {
            *idx = entries.len();
            break;
          }
          if entry.plain_len == 0 {
            *idx += 1;
            *off_in_part = 0;
            *part_hdr = None;
            *chunk_idx = 0;
            continue;
          }
          let p_rel_start = range_start.saturating_sub(entry.plain_off);
          let p_rel_end = range_end
            .saturating_sub(entry.plain_off)
            .min(entry.plain_len - 1);
          if let Some(ssec_key) = enc_key {
            let part_aad = sse_part_aad(
              *bucket_id,
              key,
              *sse_alg,
              kms_key_id,
              upload_id,
              entry.part_number,
            )?;
            let Some(coord) = entry.blob_coord else {
              let plain = open_chunked_stored_checked(
                &ChunkedOpenReq {
                  key: ssec_key,
                  bucket_id: *bucket_id,
                  obj_key: key,
                  sse_alg: *sse_alg,
                  kms_key_id,
                  aad: &part_aad,
                  multipart_parts: 0,
                  expected_plain_len: Some(entry.plain_len),
                },
                &entry.inline_data,
              )?;
              let s = usize::try_from(p_rel_start)
                .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "copy range overflow"))?;
              let e = usize::try_from(p_rel_end)
                .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "copy range overflow"))?;
              let out = plain
                .get(s..=e)
                .ok_or_else(|| S3Error::new(S3ErrCode::InvalidRange, "copy range out of bounds"))?
                .to_vec();
              *idx += 1;
              *off_in_part = 0;
              *part_hdr = None;
              *chunk_idx = 0;
              return Ok(Some(out));
            };
            let obj_key = coord.to_obj_key()?;
            let hdr = match *part_hdr {
              Some(h) => h,
              None => {
                let h = store
                  .load_part_chunk_header(
                    &obj_key,
                    &PartSpan {
                      part_num: entry.part_number,
                      data_off: 0,
                      stored_len: entry.stored_len,
                      plain_off: entry.plain_off,
                      plain_len: entry.plain_len,
                    },
                  )
                  .await?;
                let c = u64::from(h.chunk_plain_len);
                *chunk_idx = p_rel_start / c;
                *part_hdr = Some(h);
                h
              }
            };
            let c = u64::from(hdr.chunk_plain_len);
            let end_chunk_excl = (p_rel_end / c).saturating_add(1);
            if *chunk_idx >= end_chunk_excl {
              *idx += 1;
              *part_hdr = None;
              *chunk_idx = 0;
              continue;
            }
            let ci = *chunk_idx;
            *chunk_idx += 1;
            let chunk_start = ci.saturating_mul(c);
            let chunk_end = chunk_start
              .saturating_add(c)
              .min(entry.plain_len)
              .saturating_sub(1);
            let mut plain_chunk = Vec::new();
            read_ssec_chunk_span(
              &store.obj,
              &SsecChunkSpanReq {
                obj_key: &obj_key,
                ssec_key,
                aad: &part_aad,
                data_off: 0,
                hdr,
                p_start: chunk_start.max(p_rel_start),
                p_end: chunk_end.min(p_rel_end),
              },
              &mut plain_chunk,
            )
            .await?;
            return Ok(Some(plain_chunk));
          }

          let cur_off = p_rel_start.max(*off_in_part);
          let end_excl = p_rel_end + 1;
          if cur_off >= end_excl {
            *idx += 1;
            *off_in_part = 0;
            continue;
          }
          let chunk = if let Some(coord) = entry.blob_coord {
            let obj_key = coord.to_obj_key()?;
            let step = (end_excl - cur_off).min(DEFAULT_CHUNK_BYTE as u64);
            let len = u32::try_from(step)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "copy source chunk overflow"))?;
            let buf = read_range_checked_with(
              &store.obj,
              &obj_key,
              cur_off,
              len,
              "short read on manifest copy source",
            )
            .await?;
            *off_in_part = cur_off.saturating_add(u64::from(len));
            buf
          } else {
            let s = usize::try_from(cur_off)
              .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "copy range overflow"))?;
            let e = usize::try_from(p_rel_end)
              .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "copy range overflow"))?;
            *off_in_part = end_excl;
            entry
              .inline_data
              .get(s..=e)
              .ok_or_else(|| S3Error::new(S3ErrCode::InvalidRange, "copy range out of bounds"))?
              .to_vec()
          };
          if *off_in_part >= end_excl {
            *idx += 1;
            *off_in_part = 0;
          }
          if let Some(exp) = expected_crc {
            crc_acc.update(&chunk);
            if *idx >= entries.len()
              && mem::replace(crc_acc, Crc32cHasher::new()).finalize() != *exp
            {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "manifest copy source failed CRC32C integrity check",
              ));
            }
          }
          return Ok(Some(chunk));
        }
        Ok(None)
      }
    }
  }
}
