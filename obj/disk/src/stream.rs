//! Streaming `ObjStreamStore` implementation for [`DiskObjStore`].

use core::future::Future;

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStreamStore, PutCond, StreamGetReq, StreamPutInit, VolStore,
};
use crc32c_simd::crc32c;

use crate::{
  catalog::{CATALOG_DIR, CATALOG_LOCK_FILE},
  cfg::acquire_lock_file,
  seg_io::{FRAME_HEADER_LEN, read_vol_exact, seg_base_offset},
  seg_proto::FrameHeader,
  store::{DiskObjStore, map_io},
};

impl<V: VolStore> DiskObjStore<V> {
  async fn check_stream_put_cond(&self, key: &ObjKey, cond: &PutCond) -> ObjResult<()> {
    let _cat_gate = self.catalog_gate.lock().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;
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
      if hdr.codec_kind() != entry.codec || hdr.raw_len.get() != entry.size_byte {
        return Err(ObjErr::Corrupt {
          expected: entry.size_byte as u32,
          actual: hdr.raw_len.get() as u32,
        });
      }

      if req_start == req_end {
        if req.range.is_none() {
          entry.checksum.verify(&[])?;
        }
        return Ok(0);
      }

      if entry.codec == CodecKind::Raw {
        if u64::from(entry.stored_len) != entry.size_byte {
          return Err(ObjErr::Corrupt {
            expected: entry.size_byte as u32,
            actual: entry.stored_len,
          });
        }
        let payload_base = frame_abs
          .checked_add(hdr_key_len as u64)
          .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
        let is_full = req.range.is_none();
        let mut hasher = is_full.then(|| ChecksumHasher::new(entry.checksum.alg));
        let mut pos = req_start;
        let mut total = 0_u64;
        while pos < req_end {
          let take = ((req_end - pos).min(req.chunk_byte as u64)) as usize;
          let off = payload_base
            .checked_add(pos)
            .ok_or_else(|| ObjErr::Backend("chunk offset overflow".into()))?;
          let chunk = read_vol_exact(&self.vol, off, take).await?;
          if let Some(h) = hasher.as_mut() {
            h.update(&chunk);
          }
          total = total.saturating_add(chunk.len() as u64);
          on_chunk(chunk).await?;
          pos = pos.saturating_add(take as u64);
        }
        if let Some(h) = hasher {
          let actual = h.finalize();
          if actual != entry.checksum {
            return Err(ObjErr::Corrupt {
              expected: entry.checksum.value,
              actual: actual.value,
            });
          }
          if entry.checksum.alg == ChecksumAlg::Crc32c
            && hdr.payload_crc32c.get() != entry.checksum.value
          {
            return Err(ObjErr::Corrupt {
              expected: entry.checksum.value,
              actual: hdr.payload_crc32c.get(),
            });
          }
        }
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
      Ok(total)
    })
    .await
  }
}
