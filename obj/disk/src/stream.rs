//! Streaming `ObjStreamStore` implementation for [`DiskObjStore`].

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
};
use std::rc::Rc;

use anydb_spi_obj::{
  BitrotSpanMeta, Checksum, ChecksumAlg, ChecksumHasher, CodecKind, DirectBypassReason,
  DirectTransferProbe, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStreamStore, PinnedDirectFile,
  RangeSpec, StreamGetReq, StreamPutInit, VolKind, VolStore,
};
use crc32c_simd::crc32c;

use crate::{
  HioFile as File,
  format::raw_expected_stored_len,
  read::{fetch_bitrot_crcs, verify_bitrot_block},
  seg_io::{FRAME_HEADER_LEN, map_vol_err, read_vol_exact, seg_base_offset},
  seg_pin::SegPinGuard,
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

/// Resolution plan for serving an object byte range directly from a segment file vs transformed streaming.
#[derive(Clone)]
pub enum DirectTransferPlan {
  /// Contiguous uncompressed payload span pinned to an open segment file handle (`Rc<File>`).
  Direct {
    /// Pinned open segment file handle (`Rc<hio::fs::File>`).
    file: Rc<File>,
    /// Exact byte offset within `file`.
    file_offset: u64,
    /// Byte length to transfer.
    len: u64,
    /// Expected whole-object payload checksum stored in the catalog.
    checksum: Checksum,
    /// Optional block-level bitrot CRC32C trailer span (`None` when frame lacks block CRCs).
    bitrot: Option<BitrotSpanMeta>,
    /// Active segment reader pin kept alive until this plan is dropped.
    pin: SegPinGuard,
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

impl Debug for DirectTransferPlan {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Direct {
        file_offset,
        len,
        checksum,
        bitrot,
        ..
      } => f
        .debug_struct("Direct")
        .field("file", &"<pinned File>")
        .field("file_offset", file_offset)
        .field("len", len)
        .field("checksum", checksum)
        .field("bitrot", bitrot)
        .field("pin", &"<pinned SegPinGuard>")
        .finish(),
      Self::StreamTransform {
        reason,
        len,
        checksum,
      } => f
        .debug_struct("StreamTransform")
        .field("reason", reason)
        .field("len", len)
        .field("checksum", checksum)
        .finish(),
    }
  }
}

impl PartialEq for DirectTransferPlan {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (
        Self::Direct {
          file: f1,
          file_offset: o1,
          len: l1,
          checksum: c1,
          bitrot: b1,
          ..
        },
        Self::Direct {
          file: f2,
          file_offset: o2,
          len: l2,
          checksum: c2,
          bitrot: b2,
          ..
        },
      ) => Rc::ptr_eq(f1, f2) && o1 == o2 && l1 == l2 && c1 == c2 && b1 == b2,
      (
        Self::StreamTransform {
          reason: r1,
          len: l1,
          checksum: c1,
        },
        Self::StreamTransform {
          reason: r2,
          len: l2,
          checksum: c2,
        },
      ) => r1 == r2 && l1 == l2 && c1 == c2,
      _ => false,
    }
  }
}

impl Eq for DirectTransferPlan {}

enum DirectSpanPrep {
  Ready {
    payload_abs: u64,
    len: u64,
    checksum: Checksum,
    bitrot: Option<BitrotSpanMeta>,
    pin: SegPinGuard,
  },
  Bypass {
    reason: DirectBypassReason,
    len: u64,
    checksum: Checksum,
  },
}

impl<V: VolStore> DiskObjStore<V> {
  async fn prepare_direct_span(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectSpanPrep> {
    let (entry, pin) = self
      .catalog_entry_pinned(key)
      .await?
      .ok_or(ObjErr::NotFound)?;
    let (req_start, req_end) = match range {
      Some(r) => r.resolve(entry.size_byte)?,
      None => (0, entry.size_byte),
    };
    let len = req_end.saturating_sub(req_start);
    if len == 0 {
      return Ok(DirectSpanPrep::Bypass {
        reason: DirectBypassReason::EmptyRange,
        len: 0,
        checksum: entry.checksum,
      });
    }
    if entry.codec != CodecKind::Raw {
      return Ok(DirectSpanPrep::Bypass {
        reason: DirectBypassReason::CompressedCodec(entry.codec),
        len,
        checksum: entry.checksum,
      });
    }
    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let frame_abs = seg_base_offset(seg_id, seg_bytes)?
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
    if key_slice != key.as_str().as_bytes() {
      return Err(ObjErr::Corrupt {
        expected: crc32c(key.as_str().as_bytes()),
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
    let has_block_crc = hdr.has_block_crc32c();
    if u64::from(entry.stored_len) != raw_expected_stored_len(entry.size_byte, has_block_crc) {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: entry.stored_len,
      });
    }
    let payload_base = frame_abs
      .checked_add(hdr_key_len as u64)
      .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
    let payload_abs = payload_base
      .checked_add(req_start)
      .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
    let bitrot = if has_block_crc {
      let trailer_abs = payload_base
        .checked_add(entry.size_byte)
        .ok_or_else(|| ObjErr::Backend("trailer offset overflow".into()))?;
      let block_u64 = BITROT_BLOCK_BYTES as u64;
      Some(BitrotSpanMeta {
        trailer_file_off: trailer_abs % seg_bytes,
        payload_file_off: payload_base % seg_bytes,
        obj_size_byte: entry.size_byte,
        block_bytes: BITROT_BLOCK_BYTES as u32,
        first_blk: (req_start / block_u64) as u32,
        last_blk: ((req_end - 1) / block_u64) as u32,
      })
    } else {
      None
    };
    Ok(DirectSpanPrep::Ready {
      payload_abs,
      len,
      checksum: entry.checksum,
      bitrot,
      pin,
    })
  }
}

impl DiskObjStore<VolBackend> {
  /// Plans whether `(key, range)` can be served via pinned direct segment-file transfer or requires `get_stream`.
  pub async fn plan_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferPlan> {
    match self.prepare_direct_span(key, range).await? {
      DirectSpanPrep::Bypass {
        reason,
        len,
        checksum,
      } => Ok(DirectTransferPlan::StreamTransform {
        reason,
        len,
        checksum,
      }),
      DirectSpanPrep::Ready {
        payload_abs,
        len,
        checksum,
        bitrot,
        pin,
      } => {
        let VolBackend::Dir(ref dir_vol) = self.vol else {
          return Ok(DirectTransferPlan::StreamTransform {
            reason: DirectBypassReason::NonFileBackedVolume(self.vol.vol_kind()),
            len,
            checksum,
          });
        };
        match dir_vol
          .resolve_pinned_file_span(payload_abs, len)
          .await
          .map_err(map_vol_err)?
        {
          Some((file, file_offset)) => Ok(DirectTransferPlan::Direct {
            file,
            file_offset,
            len,
            checksum,
            bitrot,
            pin,
          }),
          None => Ok(DirectTransferPlan::StreamTransform {
            reason: DirectBypassReason::MultiSegmentSpan,
            len,
            checksum,
          }),
        }
      }
    }
  }
}

impl<V: VolStore> ObjStreamStore for DiskObjStore<V> {
  type PinnedFile = PinnedDirectFile<V::PinnedFile, Rc<SegPinGuard>>;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Box::pin(self.put_stream_inner(init, next_chunk)).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Box::pin(async move {
      req.validate()?;
      let (entry, pin) = self
        .catalog_entry_pinned(&req.key)
        .await?
        .ok_or(ObjErr::NotFound)?;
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

      if entry.codec == CodecKind::Raw && hdr.has_block_crc32c() {
        let want_stored = raw_expected_stored_len(entry.size_byte, true);
        if u64::from(entry.stored_len) != want_stored {
          return Err(ObjErr::Corrupt {
            expected: want_stored as u32,
            actual: entry.stored_len,
          });
        }
        let payload_base = frame_abs
          .checked_add(hdr_key_len as u64)
          .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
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

        let is_full = req.range.is_none();
        let mut hasher = is_full.then(|| ChecksumHasher::new(entry.checksum.alg));
        let mut rec_hasher = if is_full {
          let mut rh = ChecksumHasher::new(ChecksumAlg::Crc32c);
          rh.update(&hdr_and_key[..28]);
          rh.update(key_slice);
          Some(rh)
        } else {
          None
        };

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

          if let Some(h) = hasher.as_mut() {
            h.update(&blk_data);
          }
          if let Some(rh) = rec_hasher.as_mut() {
            rh.update(&blk_data);
          }

          let slice_start = start_usize.saturating_sub(blk_start);
          let slice_end = end_usize.min(blk_end) - blk_start;
          if slice_start == 0 && slice_end == blk_data.len() && blk_data.len() <= req.chunk_byte {
            total = total.saturating_add(blk_data.len() as u64);
            on_chunk(blk_data).await?;
          } else {
            for chunk in blk_data[slice_start..slice_end].chunks(req.chunk_byte) {
              total = total.saturating_add(chunk.len() as u64);
              on_chunk(chunk.to_vec()).await?;
            }
          }
        }
        if let Some(mut rh) = rec_hasher {
          rh.update(&crc_buf);
          let got_rec = rh.finalize().value;
          if got_rec != hdr.record_crc32c.get() {
            return Err(ObjErr::Corrupt {
              expected: hdr.record_crc32c.get(),
              actual: got_rec,
            });
          }
        }
        if let Some(h) = hasher {
          let actual = h.finalize();
          if actual != entry.checksum {
            return Err(ObjErr::Corrupt {
              expected: entry.checksum.value,
              actual: actual.value,
            });
          }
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
        .read_entry_slice(&req.key, &entry, Some((start_usize, end_usize)), &pin)
        .await?;
      let mut total = 0_u64;
      if bytes.len() <= req.chunk_byte {
        total = bytes.len() as u64;
        on_chunk(bytes).await?;
      } else {
        for chunk in bytes.chunks(req.chunk_byte) {
          total = total.saturating_add(chunk.len() as u64);
          on_chunk(chunk.to_vec()).await?;
        }
      }
      let mut st = self.stream_stats.get();
      if entry.codec == CodecKind::Raw {
        st.raw_stream_cnt = st.raw_stream_cnt.saturating_add(1);
        st.raw_stream_bytes = st.raw_stream_bytes.saturating_add(total);
      } else {
        st.transform_stream_cnt = st.transform_stream_cnt.saturating_add(1);
        st.transform_stream_bytes = st.transform_stream_bytes.saturating_add(total);
      }
      self.stream_stats.set(st);
      Ok(total)
    })
    .await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    match self.prepare_direct_span(key, range).await? {
      DirectSpanPrep::Bypass {
        reason,
        len,
        checksum,
      } => Ok(DirectTransferProbe::StreamTransform {
        reason,
        len,
        checksum,
      }),
      DirectSpanPrep::Ready {
        payload_abs,
        len,
        checksum,
        bitrot,
        pin,
      } => {
        if self.vol.vol_kind() != VolKind::DirSeg {
          return Ok(DirectTransferProbe::StreamTransform {
            reason: DirectBypassReason::NonFileBackedVolume(self.vol.vol_kind()),
            len,
            checksum,
          });
        }
        match self
          .vol
          .resolve_pinned_file_span(payload_abs, len)
          .await
          .map_err(map_vol_err)?
        {
          Some((file, file_offset)) => Ok(DirectTransferProbe::Direct {
            file: file.with_guard(pin),
            file_offset,
            len,
            checksum,
            bitrot,
          }),
          None => Ok(DirectTransferProbe::StreamTransform {
            reason: DirectBypassReason::MultiSegmentSpan,
            len,
            checksum,
          }),
        }
      }
    }
  }
}
