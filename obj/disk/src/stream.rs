//! Streaming `ObjStreamStore` implementation for [`DiskObjStore`].

use core::future::Future;
use std::path::PathBuf;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, VolKind, VolStore,
};
use crc32c_simd::crc32c;

use crate::{
  format::raw_expected_stored_len,
  read::{fetch_bitrot_crcs, verify_bitrot_block},
  seg_io::{FRAME_HEADER_LEN, read_vol_exact, seg_base_offset},
  seg_proto::{BITROT_BLOCK_BYTES, FrameHeader},
  store::DiskObjStore,
  vol::VolBackend,
};

/// Cumulative `get_stream` dispatch statistics distinguishing zero-decompress raw reads from transformed reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamReadStats {
  /// Number of `get_stream` calls dispatched on the raw zero-decompress path.
  pub raw_stream_cnt: u64,
  /// Payload bytes streamed via the raw zero-decompress path.
  pub raw_stream_bytes: u64,
  /// Number of `get_stream` calls dispatched on the decompress/transform path.
  pub transform_stream_cnt: u64,
  /// Uncompressed payload bytes streamed via the transform path.
  pub transform_stream_bytes: u64,
}

/// Reason a range cannot bypass userspace streaming via direct segment-file `sendfile`/splice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectBypassReason {
  /// Requested range is empty (`len == 0`).
  EmptyRange,
  /// Payload is stored compressed and requires codec decompression.
  CompressedCodec(CodecKind),
  /// Underlying volume backend has no per-segment filesystem path (e.g., raw block device).
  NonFileBackedVolume(VolKind),
  /// Payload span straddles two backing segment files.
  MultiSegmentSpan,
}

/// Resolution plan for serving an object byte range directly from a segment file vs transformed streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectTransferPlan {
  /// Contiguous uncompressed payload span inside a single segment file suitable for direct file transfer.
  Direct {
    /// Backing segment file path (`seg_XXXXXX.dat`).
    path: PathBuf,
    /// Exact byte offset within `path`.
    file_offset: u64,
    /// Byte length to transfer.
    len: u64,
    /// Expected whole-object payload checksum stored in the catalog.
    checksum: Checksum,
  },
  /// Direct file transfer bypassed; caller should fall back to `get_stream`.
  StreamTransform {
    /// Exact reason direct file transfer was bypassed.
    reason: DirectBypassReason,
    /// Logical byte length of the resolved range.
    len: u64,
    /// Expected whole-object payload checksum stored in the catalog.
    checksum: Checksum,
  },
}

impl DiskObjStore<VolBackend> {
  /// Plans whether `(key, range)` can be served via direct segment-file transfer or requires `get_stream`.
  pub async fn plan_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferPlan> {
    let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
    if entry.vol_id == 0 {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    let (req_start, req_end) = match range {
      Some(r) => r.resolve(entry.size_byte)?,
      None => (0, entry.size_byte),
    };
    let len = req_end.saturating_sub(req_start);
    if len == 0 {
      return Ok(DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::EmptyRange,
        len: 0,
        checksum: entry.checksum,
      });
    }
    if entry.codec != CodecKind::Raw {
      return Ok(DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(entry.codec),
        len,
        checksum: entry.checksum,
      });
    }
    let has_block_crc = u64::from(entry.stored_len) > entry.size_byte;
    if u64::from(entry.stored_len) != raw_expected_stored_len(entry.size_byte, has_block_crc) {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: entry.stored_len,
      });
    }
    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let frame_abs = seg_base_offset(seg_id, seg_bytes)?
      .checked_add(entry.offset)
      .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
    let payload_off = frame_abs
      .checked_add(FRAME_HEADER_LEN)
      .and_then(|v| v.checked_add(u64::from(entry.key_len)))
      .and_then(|v| v.checked_add(req_start))
      .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
    let VolBackend::Dir(ref dir_vol) = self.vol else {
      return Ok(DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::NonFileBackedVolume(self.vol.vol_kind()),
        len,
        checksum: entry.checksum,
      });
    };
    match dir_vol.resolve_file_span(payload_off, len) {
      Some((path, file_offset)) => Ok(DirectTransferPlan::Direct {
        path,
        file_offset,
        len,
        checksum: entry.checksum,
      }),
      None => Ok(DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::MultiSegmentSpan,
        len,
        checksum: entry.checksum,
      }),
    }
  }
}

impl<V: VolStore> DiskObjStore<V> {
  async fn check_stream_put_cond(&self, key: &ObjKey, cond: &PutCond) -> ObjResult<()> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let _ = self.check_put_cond_locked(key, cond).await?;
    Ok(())
  }
}

impl<V: VolStore> ObjStreamStore for DiskObjStore<V> {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Box::pin(async move {
      init.validate()?;
      self.check_stream_put_cond(&init.key, &init.cond).await?;
      let mut buf = Vec::new();
      let mut hasher = ChecksumHasher::new(init.checksum_alg);
      while let Some(chunk) = next_chunk().await? {
        if chunk.len() > init.chunk_byte {
          return Err(ObjErr::InvalidArg(
            format!(
              "chunk length {} exceeds chunk_byte {}",
              chunk.len(),
              init.chunk_byte
            )
            .into(),
          ));
        }
        let next_total = buf.len().saturating_add(chunk.len());
        if next_total > MAX_SMALL_OBJ_BYTE {
          return Err(ObjErr::PayloadTooLarge {
            limit: MAX_SMALL_OBJ_BYTE,
            actual: next_total,
          });
        }
        hasher.update(&chunk);
        buf.extend_from_slice(&chunk);
      }
      let digest = hasher.finalize();
      self.put_inner(&init.key, &buf, init.cond, digest).await
    })
    .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Box::pin(async move {
      req.validate()?;
      let entry = self
        .catalog_entry(&req.key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      if entry.vol_id == 0 {
        return Err(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        });
      }
      let (req_start, req_end) = match req.range {
        Some(range) => range.resolve(entry.size_byte)?,
        None => (0, entry.size_byte),
      };

      let seg_id = entry.vol_id - 1;
      let seg_bytes = self.vol_meta.borrow().seg_bytes;
      let base = seg_base_offset(seg_id, seg_bytes)?;
      let frame_abs = base
        .checked_add(entry.offset)
        .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
      let klen = usize::from(entry.key_len);
      let hdr_key_len = (FRAME_HEADER_LEN as usize)
        .checked_add(klen)
        .ok_or_else(|| ObjErr::Backend("frame header length overflow".into()))?;
      let hdr_and_key = read_vol_exact(&self.vol, frame_abs, hdr_key_len).await?;
      let hdr = FrameHeader::decode(&hdr_and_key[..FRAME_HEADER_LEN as usize]).map_err(|_| {
        ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        }
      })?;
      if hdr.key_len.get() != entry.key_len || hdr.stored_len.get() != entry.stored_len {
        return Err(ObjErr::Corrupt {
          expected: entry.stored_len,
          actual: hdr.stored_len.get(),
        });
      }
      let key_slice = &hdr_and_key[FRAME_HEADER_LEN as usize..];
      if key_slice != req.key.as_str().as_bytes() {
        return Err(ObjErr::Corrupt {
          expected: crc32c(req.key.as_str().as_bytes()),
          actual: crc32c(key_slice),
        });
      }
      let hdr_codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
        expected: u32::from(entry.codec.tag()),
        actual: u32::from(hdr.codec),
      })?;
      if hdr_codec != entry.codec || u64::from(hdr.raw_len.get()) != entry.size_byte {
        return Err(ObjErr::Corrupt {
          expected: entry.size_byte as u32,
          actual: hdr.raw_len.get(),
        });
      }

      if req_start == req_end {
        if req.range.is_none() {
          hdr
            .verify_record(key_slice, &[])
            .map_err(|_| ObjErr::Corrupt {
              expected: hdr.record_crc32c.get(),
              actual: 0,
            })?;
          entry.checksum.verify(&[])?;
        }
        return Ok(0);
      }

      if entry.codec == CodecKind::Raw {
        let want_stored = raw_expected_stored_len(entry.size_byte, hdr.has_block_crc32c());
        if u64::from(entry.stored_len) != want_stored {
          return Err(ObjErr::Corrupt {
            expected: want_stored as u32,
            actual: entry.stored_len,
          });
        }
        let payload_base = frame_abs
          .checked_add(hdr_key_len as u64)
          .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
        if req.range.is_some() && hdr.has_block_crc32c() {
          let raw_len = usize::try_from(entry.size_byte).map_err(|_| ObjErr::InvalidRange)?;
          let trailer_base = payload_base
            .checked_add(raw_len as u64)
            .ok_or_else(|| ObjErr::Backend("trailer offset overflow".into()))?;
          let start_usize = usize::try_from(req_start).map_err(|_| ObjErr::InvalidRange)?;
          let end_usize = usize::try_from(req_end).map_err(|_| ObjErr::InvalidRange)?;
          let first_blk = start_usize / BITROT_BLOCK_BYTES;
          let last_blk = (end_usize - 1) / BITROT_BLOCK_BYTES;
          let blk_cnt = last_blk - first_blk + 1;
          let crc_buf = fetch_bitrot_crcs(&self.vol, trailer_base, first_blk, blk_cnt).await?;

          let mut total = 0_u64;
          for (idx, blk_idx) in (first_blk..=last_blk).enumerate() {
            let blk_start = blk_idx * BITROT_BLOCK_BYTES;
            let blk_end = (blk_start + BITROT_BLOCK_BYTES).min(raw_len);
            let blk_data = read_vol_exact(
              &self.vol,
              payload_base + blk_start as u64,
              blk_end - blk_start,
            )
            .await?;
            let crc_off = idx * 4;
            verify_bitrot_block(&blk_data, &crc_buf[crc_off..crc_off + 4])?;

            let slice_start = start_usize.saturating_sub(blk_start);
            let slice_end = end_usize.min(blk_end) - blk_start;
            for chunk in blk_data[slice_start..slice_end].chunks(req.chunk_byte) {
              total = total.saturating_add(chunk.len() as u64);
              on_chunk(chunk.to_vec()).await?;
            }
          }
          let mut st = self.stream_stats.get();
          st.raw_stream_cnt = st.raw_stream_cnt.saturating_add(1);
          st.raw_stream_bytes = st.raw_stream_bytes.saturating_add(total);
          self.stream_stats.set(st);
          return Ok(total);
        }
        if req.range.is_some() {
          let start_usize = usize::try_from(req_start).map_err(|_| ObjErr::InvalidRange)?;
          let end_usize = usize::try_from(req_end).map_err(|_| ObjErr::InvalidRange)?;
          let bytes = self
            .read_entry_slice(&req.key, &entry, Some((start_usize, end_usize)))
            .await?;
          let mut total = 0_u64;
          for chunk in bytes.chunks(req.chunk_byte) {
            total = total.saturating_add(chunk.len() as u64);
            on_chunk(chunk.to_vec()).await?;
          }
          let mut st = self.stream_stats.get();
          st.raw_stream_cnt = st.raw_stream_cnt.saturating_add(1);
          st.raw_stream_bytes = st.raw_stream_bytes.saturating_add(total);
          self.stream_stats.set(st);
          return Ok(total);
        }
        let mut hasher = ChecksumHasher::new(entry.checksum.alg);
        let mut rec_hasher = {
          let mut rh = ChecksumHasher::new(ChecksumAlg::Crc32c);
          rh.update(&hdr_and_key[..28]);
          rh.update(key_slice);
          rh
        };
        let mut pos = req_start;
        let mut total = 0_u64;
        while pos < req_end {
          let take = ((req_end - pos).min(req.chunk_byte as u64)) as usize;
          let off = payload_base
            .checked_add(pos)
            .ok_or_else(|| ObjErr::Backend("chunk offset overflow".into()))?;
          let chunk = read_vol_exact(&self.vol, off, take).await?;
          hasher.update(&chunk);
          rec_hasher.update(&chunk);
          total = total.saturating_add(chunk.len() as u64);
          on_chunk(chunk).await?;
          pos = pos.saturating_add(take as u64);
        }
        let trailer_len = want_stored.saturating_sub(entry.size_byte) as usize;
        if trailer_len > 0 {
          let trailer =
            read_vol_exact(&self.vol, payload_base + entry.size_byte, trailer_len).await?;
          rec_hasher.update(&trailer);
        }
        let got_rec = rec_hasher.finalize().value;
        if got_rec != hdr.record_crc32c.get() {
          return Err(ObjErr::Corrupt {
            expected: hdr.record_crc32c.get(),
            actual: got_rec,
          });
        }
        let actual = hasher.finalize();
        if actual != entry.checksum {
          return Err(ObjErr::Corrupt {
            expected: entry.checksum.value,
            actual: actual.value,
          });
        }
        let mut st = self.stream_stats.get();
        st.raw_stream_cnt = st.raw_stream_cnt.saturating_add(1);
        st.raw_stream_bytes = st.raw_stream_bytes.saturating_add(total);
        self.stream_stats.set(st);
        return Ok(total);
      }

      let start_usize = usize::try_from(req_start).map_err(|_| ObjErr::InvalidRange)?;
      let end_usize = usize::try_from(req_end).map_err(|_| ObjErr::InvalidRange)?;
      let bytes = self
        .read_entry_slice(&req.key, &entry, Some((start_usize, end_usize)))
        .await?;
      let mut total = 0_u64;
      for chunk in bytes.chunks(req.chunk_byte) {
        total = total.saturating_add(chunk.len() as u64);
        on_chunk(chunk.to_vec()).await?;
      }
      let mut st = self.stream_stats.get();
      st.transform_stream_cnt = st.transform_stream_cnt.saturating_add(1);
      st.transform_stream_bytes = st.transform_stream_bytes.saturating_add(total);
      self.stream_stats.set(st);
      Ok(total)
    })
    .await
  }
}
