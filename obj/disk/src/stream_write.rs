//! Bounded-memory sequential segment streaming writer and single-frame publish helpers.

use core::future::Future;
use std::mem::take;

use anydb_spi_obj::{
  Checksum, ChecksumHasher, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, PutCond, StreamPutInit,
  VolStore,
};
use anydb_spi_type::Epoch;
use crc32c_simd::{Crc32cHasher, crc32c_combine};
use ihash::hash64;
use zerocopy::{
  IntoBytes,
  byteorder::little_endian::{U16, U32},
};

use crate::{
  format::raw_expected_stored_len,
  seal::SEAL_RESERVE_BYTES,
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, TailPageBuf, map_vol_err, read_vol_exact_into,
    seg_base_offset,
  },
  seg_proto::{
    BITROT_BLOCK_BYTES, FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_HIGH_ENTROPY, FRAME_MAGIC,
    FRAME_PROTO_VERSION, FrameHeader,
  },
  store::{DiskObjStore, PublishFrameReq, restore_scratch},
};

mod put;
mod stage;

use stage::StreamStage;
pub(crate) use stage::clean_stream_stage_leftovers;

/// Maximum buffered payload eligible for single-shot compression inside `put_stream` (1 MiB).
const STREAM_COMPRESS_CAP: usize = 1024 * 1024;
const STREAM_COPY_CHUNK: usize = 64 * 1024;
/// Replay read size when moving a staged upload into the active segment.
const STREAM_STAGE_REPLAY_CHUNK: usize = 256 * 1024;

fn combine_record_crc(
  hdr_prefix_28: &[u8],
  key_bytes: &[u8],
  stored_len: u64,
  body_crc: &Crc32cHasher,
) -> u32 {
  let mut hdr_h = Crc32cHasher::new();
  hdr_h.update(hdr_prefix_28);
  hdr_h.update(key_bytes);
  crc32c_combine(hdr_h.finalize(), body_crc.finalize(), stored_len)
}

struct StreamFrameWriter<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  key_bytes: &'a [u8],
  key_len: u16,
  hdr_key_len: u64,
  seg_id: u64,
  seg_bytes: u64,
  base: u64,
  frame_off: u64,
  align: u64,
  align_usize: usize,
  aligned_frame_off: u64,
  head_in_blk: usize,
  write_off: u64,
  page_buf: Vec<u8>,
  raw_len: u64,
  body_crc: Crc32cHasher,
  blk_crc: Crc32cHasher,
  blk_rem: usize,
  bitrot_trailer: Vec<u8>,
  reserve_after: u64,
}

impl<'a, V: VolStore> StreamFrameWriter<'a, V> {
  async fn open(
    store: &'a DiskObjStore<V>,
    key_bytes: &'a [u8],
    key_len: u16,
    raw_len: u64,
  ) -> ObjResult<Self> {
    let hdr_key_len = FRAME_HEADER_LEN + u64::from(key_len);
    let expected_stored = raw_expected_stored_len(raw_len, raw_len > BITROT_BLOCK_BYTES as u64);
    if u32::try_from(expected_stored).is_err() {
      return Err(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: usize::try_from(expected_stored).unwrap_or(usize::MAX),
      });
    }
    let total_need = hdr_key_len.saturating_add(expected_stored);
    let reserve_after = SEAL_RESERVE_BYTES as u64;
    {
      let vm = *store.vol_meta.borrow();
      if vm.active_seg_off > SEGMENT_HEADER_LEN
        && vm
          .active_seg_off
          .saturating_add(total_need)
          .saturating_add(reserve_after)
          > vm.seg_bytes
      {
        let _ = store.seal_and_rotate_locked().await?;
      }
    }
    let vm = *store.vol_meta.borrow();
    if vm
      .active_seg_off
      .saturating_add(total_need)
      .saturating_add(reserve_after)
      > vm.seg_bytes
    {
      return Err(ObjErr::PayloadTooLarge {
        limit: vm
          .seg_bytes
          .saturating_sub(vm.active_seg_off + hdr_key_len + reserve_after) as usize,
        actual: expected_stored as usize,
      });
    }
    let align = u64::from(store.vol.align_byte().max(1));
    let align_usize =
      usize::try_from(align).map_err(|_| ObjErr::Backend("align overflow".into()))?;
    let mut writer = Self {
      store,
      key_bytes,
      key_len,
      hdr_key_len,
      seg_id: vm.active_seg_id,
      seg_bytes: vm.seg_bytes,
      base: seg_base_offset(vm.active_seg_id, vm.seg_bytes)?,
      frame_off: vm.active_seg_off,
      align,
      align_usize,
      aligned_frame_off: 0,
      head_in_blk: 0,
      write_off: 0,
      page_buf: Vec::with_capacity(align_usize * 2),
      raw_len: 0,
      body_crc: Crc32cHasher::new(),
      blk_crc: Crc32cHasher::new(),
      blk_rem: BITROT_BLOCK_BYTES,
      bitrot_trailer: Vec::new(),
      reserve_after,
    };
    writer.init_segment_head().await?;
    Ok(writer)
  }

  async fn init_segment_head(&mut self) -> ObjResult<()> {
    self.aligned_frame_off = (self.frame_off / self.align) * self.align;
    self.head_in_blk = (self.frame_off - self.aligned_frame_off) as usize;
    self.write_off = self.aligned_frame_off;
    self.page_buf.clear();
    if self.head_in_blk > 0 {
      let mut leading = None;
      if let Some(tp) = self.store.tail_page.borrow().as_ref()
        && tp.seg_id == self.seg_id
        && tp.page_off == self.aligned_frame_off
        && tp.valid_end >= self.frame_off
        && tp.buf.len() >= self.head_in_blk
      {
        leading = Some(tp.buf[..self.head_in_blk].to_vec());
      }
      if let Some(lead) = leading {
        self.page_buf.extend_from_slice(&lead);
      } else {
        let mut scratch = take(&mut *self.store.read_scratch.borrow_mut());
        scratch.resize(self.align_usize, 0);
        let res = self
          .store
          .vol
          .read_at(
            self.base + self.aligned_frame_off,
            &mut scratch[..self.align_usize],
          )
          .await
          .map_err(map_vol_err);
        if res.is_ok() {
          self
            .page_buf
            .extend_from_slice(&scratch[..self.head_in_blk]);
        }
        restore_scratch(&self.store.read_scratch, scratch);
        res?;
      }
    }
    let zero_hdr = [0_u8; FRAME_HEADER_LEN as usize];
    self.write_vol_bytes(&zero_hdr).await?;
    self.write_vol_bytes(self.key_bytes).await?;
    Ok(())
  }

  async fn write_vol_bytes(&mut self, mut data: &[u8]) -> ObjResult<()> {
    if data.is_empty() {
      return Ok(());
    }
    if !self.page_buf.is_empty() {
      if self.page_buf.len() + data.len() < self.align_usize {
        self.page_buf.extend_from_slice(data);
        return Ok(());
      }
      let need = self.align_usize - self.page_buf.len();
      self.page_buf.extend_from_slice(&data[..need]);
      self
        .store
        .vol
        .write_at(
          self.base + self.write_off,
          &self.page_buf[..self.align_usize],
        )
        .await
        .map_err(map_vol_err)?;
      self.page_buf.clear();
      self.write_off += self.align;
      data = &data[need..];
    }
    let full_aligned = (data.len() / self.align_usize) * self.align_usize;
    if full_aligned > 0 {
      self
        .store
        .vol
        .write_at(self.base + self.write_off, &data[..full_aligned])
        .await
        .map_err(map_vol_err)?;
      self.write_off += full_aligned as u64;
      data = &data[full_aligned..];
    }
    if !data.is_empty() {
      self.page_buf.extend_from_slice(data);
    }
    Ok(())
  }

  async fn relocate_to_fresh_segment(&mut self, needed_payload_and_trailer: u64) -> ObjResult<()> {
    let old_base = self.base;
    let old_payload_start = self.frame_off + self.hdr_key_len;
    let old_disk_end = self.write_off;
    let skip_in_buf = usize::try_from(old_payload_start.saturating_sub(self.write_off))
      .map_err(|_| ObjErr::Backend("relocate buffer offset overflow".into()))?;
    let mut pending_tail = take(&mut self.page_buf);
    let _ = self.store.seal_and_rotate_locked().await?;

    let vm = *self.store.vol_meta.borrow();
    let reserve_after = SEAL_RESERVE_BYTES as u64;
    if vm
      .active_seg_off
      .saturating_add(self.hdr_key_len)
      .saturating_add(needed_payload_and_trailer)
      .saturating_add(reserve_after)
      > vm.seg_bytes
    {
      return Err(ObjErr::PayloadTooLarge {
        limit: vm
          .seg_bytes
          .saturating_sub(vm.active_seg_off + self.hdr_key_len + reserve_after)
          as usize,
        actual: needed_payload_and_trailer as usize,
      });
    }

    self.seg_id = vm.active_seg_id;
    self.seg_bytes = vm.seg_bytes;
    self.base = seg_base_offset(vm.active_seg_id, vm.seg_bytes)?;
    self.frame_off = vm.active_seg_off;
    self.reserve_after = reserve_after;
    self.init_segment_head().await?;

    if old_disk_end > old_payload_start {
      let mut scratch = take(&mut *self.store.read_scratch.borrow_mut());
      let mut pos = old_payload_start;
      while pos < old_disk_end {
        let take_len = ((old_disk_end - pos) as usize).min(STREAM_COPY_CHUNK);
        let res =
          read_vol_exact_into(&self.store.vol, old_base + pos, take_len, &mut scratch).await;
        match res {
          Ok(slice) => {
            if let Err(err) = self.write_vol_bytes(slice).await {
              restore_scratch(&self.store.read_scratch, scratch);
              return Err(err);
            }
          }
          Err(err) => {
            restore_scratch(&self.store.read_scratch, scratch);
            return Err(err);
          }
        }
        pos += take_len as u64;
      }
      restore_scratch(&self.store.read_scratch, scratch);
    }

    if skip_in_buf < pending_tail.len() {
      self.write_vol_bytes(&pending_tail[skip_in_buf..]).await?;
    }
    pending_tail.clear();
    Ok(())
  }

  async fn push_payload(&mut self, data: &[u8]) -> ObjResult<()> {
    if data.is_empty() {
      return Ok(());
    }
    let next_raw = self
      .raw_len
      .checked_add(data.len() as u64)
      .ok_or(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: usize::MAX,
      })?;
    let expected_stored = raw_expected_stored_len(next_raw, next_raw > BITROT_BLOCK_BYTES as u64);
    if u32::try_from(expected_stored).is_err() {
      return Err(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: usize::try_from(expected_stored).unwrap_or(usize::MAX),
      });
    }
    let needed_end = self
      .frame_off
      .saturating_add(self.hdr_key_len)
      .saturating_add(expected_stored)
      .saturating_add(self.reserve_after);
    if needed_end > self.seg_bytes {
      if self.frame_off > SEGMENT_HEADER_LEN {
        self.relocate_to_fresh_segment(expected_stored).await?;
      } else {
        return Err(ObjErr::PayloadTooLarge {
          limit: self
            .seg_bytes
            .saturating_sub(self.frame_off + self.hdr_key_len + self.reserve_after)
            as usize,
          actual: expected_stored as usize,
        });
      }
    }

    self.body_crc.update(data);
    let mut off = 0_usize;
    while off < data.len() {
      let take = (data.len() - off).min(self.blk_rem);
      self.blk_crc.update(&data[off..off + take]);
      off += take;
      self.blk_rem -= take;
      if self.blk_rem == 0 {
        self
          .bitrot_trailer
          .extend_from_slice(&self.blk_crc.finalize().to_le_bytes());
        self.blk_crc.reset();
        self.blk_rem = BITROT_BLOCK_BYTES;
      }
    }
    self.write_vol_bytes(data).await?;
    self.raw_len = next_raw;
    Ok(())
  }

  async fn finish(
    mut self,
    key: &ObjKey,
    cond: PutCond,
    payload_checksum: Checksum,
    epoch: Epoch,
  ) -> ObjResult<ObjMeta> {
    let has_bitrot = self.raw_len > BITROT_BLOCK_BYTES as u64;
    let trailer_len = if has_bitrot {
      if self.blk_rem < BITROT_BLOCK_BYTES {
        self
          .bitrot_trailer
          .extend_from_slice(&self.blk_crc.finalize().to_le_bytes());
      }
      let trailer = take(&mut self.bitrot_trailer);
      self.body_crc.update(&trailer);
      self.write_vol_bytes(&trailer).await?;
      trailer.len() as u64
    } else {
      self.bitrot_trailer.clear();
      0
    };

    let stored_u64 = self.raw_len + trailer_len;
    let stored_len = u32::try_from(stored_u64).map_err(|_| ObjErr::PayloadTooLarge {
      limit: u32::MAX as usize,
      actual: usize::try_from(stored_u64).unwrap_or(usize::MAX),
    })?;
    let raw_len_u32 = u32::try_from(self.raw_len).map_err(|_| ObjErr::PayloadTooLarge {
      limit: u32::MAX as usize,
      actual: usize::try_from(self.raw_len).unwrap_or(usize::MAX),
    })?;
    let mut flags = u32::from(cond.high_entropy_hint) * FRAME_FLAG_HIGH_ENTROPY;
    if has_bitrot {
      flags |= FRAME_FLAG_BLOCK_CRC32C;
    }
    let mut hdr = FrameHeader {
      magic: FRAME_MAGIC,
      version: U16::new(FRAME_PROTO_VERSION),
      key_len: U16::new(self.key_len),
      codec: CodecKind::Raw.tag(),
      stream_class: cond.stream_class.tag(),
      tier_id: U16::new(0),
      flags: U32::new(flags),
      raw_len: U32::new(raw_len_u32),
      stored_len: U32::new(stored_len),
      dict_id: U32::new(0),
      record_crc32c: U32::new(0),
    };
    let record_crc = combine_record_crc(
      &hdr.as_bytes()[..28],
      self.key_bytes,
      stored_u64,
      &self.body_crc,
    );
    hdr.record_crc32c = U32::new(record_crc);

    let end_off = self.frame_off + self.hdr_key_len + stored_u64;
    if self.write_off == self.aligned_frame_off {
      let hdr_end_in_blk = self.head_in_blk + FRAME_HEADER_LEN as usize;
      self.page_buf[self.head_in_blk..hdr_end_in_blk].copy_from_slice(hdr.as_bytes());
      self.page_buf.resize(self.align_usize, 0);
      self
        .store
        .vol
        .write_at(
          self.base + self.aligned_frame_off,
          &self.page_buf[..self.align_usize],
        )
        .await
        .map_err(map_vol_err)?;
    } else {
      if !self.page_buf.is_empty() {
        self.page_buf.resize(self.align_usize, 0);
        self
          .store
          .vol
          .write_at(
            self.base + self.write_off,
            &self.page_buf[..self.align_usize],
          )
          .await
          .map_err(map_vol_err)?;
      }
      let hdr_aligned_end = (self.frame_off + FRAME_HEADER_LEN).div_ceil(self.align) * self.align;
      let hdr_patch_len = hdr_aligned_end - self.aligned_frame_off;
      let patch_len = usize::try_from(hdr_patch_len)
        .map_err(|_| ObjErr::Backend("header patch overflow".into()))?;
      let mut scratch = take(&mut *self.store.read_scratch.borrow_mut());
      scratch.resize(patch_len, 0);
      let read_res = self
        .store
        .vol
        .read_at(
          self.base + self.aligned_frame_off,
          &mut scratch[..patch_len],
        )
        .await
        .map_err(map_vol_err);
      let res = match read_res {
        Ok(_) => {
          let hdr_end_in_blk = self.head_in_blk + FRAME_HEADER_LEN as usize;
          scratch[self.head_in_blk..hdr_end_in_blk].copy_from_slice(hdr.as_bytes());
          let write_res = self
            .store
            .vol
            .write_at(self.base + self.aligned_frame_off, &scratch[..patch_len])
            .await
            .map_err(map_vol_err);
          if write_res.is_ok() && !self.page_buf.is_empty() && self.write_off < hdr_aligned_end {
            let rel = (self.write_off - self.aligned_frame_off) as usize;
            self
              .page_buf
              .copy_from_slice(&scratch[rel..rel + self.align_usize]);
          }
          write_res
        }
        Err(err) => Err(err),
      };
      restore_scratch(&self.store.read_scratch, scratch);
      res?;
    }

    if self.page_buf.is_empty() {
      if let Some(tp) = self.store.tail_page.borrow_mut().as_mut() {
        tp.invalidate();
      }
    } else {
      let mut tail = self.store.tail_page.borrow_mut();
      match tail.as_mut() {
        Some(tp) => {
          tp.seg_id = self.seg_id;
          tp.page_off = self.write_off;
          tp.valid_end = end_off;
          tp.buf.resize(self.align_usize, 0);
          tp.buf.copy_from_slice(&self.page_buf[..self.align_usize]);
        }
        None => {
          *tail = Some(TailPageBuf {
            seg_id: self.seg_id,
            page_off: self.write_off,
            valid_end: end_off,
            buf: self.page_buf[..self.align_usize].to_vec(),
          });
        }
      }
    }

    let (next_lsn, next_gen, cur_wal_len) = {
      let state = self.store.catalog.borrow();
      (
        state.next_lsn.saturating_add(1),
        state.max_version.saturating_add(1),
        state.synced_wal_len,
      )
    };
    let mut etag_seed = [0_u8; 16];
    etag_seed[..8].copy_from_slice(&self.raw_len.to_le_bytes());
    etag_seed[8..12].copy_from_slice(&payload_checksum.value.to_le_bytes());
    etag_seed[12..16].copy_from_slice(&record_crc.to_le_bytes());
    let etag = hash64(&etag_seed) ^ next_gen;

    self
      .store
      .publish_frame_locked(PublishFrameReq {
        key,
        seg_id: self.seg_id,
        frame_off: self.frame_off,
        new_end: end_off,
        size_byte: self.raw_len,
        stored_len,
        etag,
        payload_checksum,
        epoch,
        stored_codec: CodecKind::Raw,
        stream_class: cond.stream_class,
        high_entropy: cond.high_entropy_hint,
        next_lsn,
        next_gen,
        cur_wal_len,
      })
      .await
  }
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn put_stream_inner<F, Fut>(
    &self,
    init: StreamPutInit,
    mut next_chunk: F,
  ) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let key_bytes = init.key.as_str().as_bytes();
    let key_len = u16::try_from(key_bytes.len())
      .map_err(|_| ObjErr::InvalidArg("key exceeds u16::MAX".into()))?;

    let mut hasher = ChecksumHasher::new(init.checksum_alg);
    if init.cond.codec == CodecKind::Raw {
      let mut stage = StreamStage::new(self);
      let collect = async {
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
          hasher.update(&chunk);
          stage.write_chunk(chunk).await?;
        }
        Ok::<(), ObjErr>(())
      }
      .await;
      let meta_res = match collect {
        Ok(()) => {
          let digest = hasher.finalize();
          self
            .commit_stream_stage(key_bytes, key_len, &init, digest, &stage)
            .await
        }
        Err(err) => Err(err),
      };
      stage.discard().await;
      return meta_res;
    }

    let mut pre_buf: Vec<u8> = Vec::with_capacity(init.chunk_byte.min(STREAM_COMPRESS_CAP));
    let mut stage: Option<StreamStage<'_, V>> = None;
    let collect = async {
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
        hasher.update(&chunk);
        if let Some(s) = stage.as_mut() {
          s.write_chunk(chunk).await?;
          continue;
        }
        let next_len = pre_buf.len().saturating_add(chunk.len());
        if next_len <= STREAM_COMPRESS_CAP {
          pre_buf.extend_from_slice(&chunk);
          continue;
        }
        let mut s = StreamStage::new(self);
        if !pre_buf.is_empty() {
          let buffered = take(&mut pre_buf);
          s.write_chunk(buffered).await?;
        }
        s.write_chunk(chunk).await?;
        stage = Some(s);
      }
      Ok::<(), ObjErr>(())
    }
    .await;

    let meta_res = match collect {
      Ok(()) => {
        let digest = hasher.finalize();
        match stage.as_ref() {
          Some(s) => {
            self
              .commit_stream_stage(key_bytes, key_len, &init, digest, s)
              .await
          }
          None => {
            let _guard = self.acquire_write_lock_and_refresh().await?;
            let cur_fence = self.check_put_cond_locked(&init.key, &init.cond).await?;
            self
              .put_inner_locked(&init.key, &pre_buf, &init.cond, digest, cur_fence)
              .await
          }
        }
      }
      Err(err) => Err(err),
    };
    if let Some(s) = stage.as_mut() {
      s.discard().await;
    }
    meta_res
  }

  async fn commit_stream_stage(
    &self,
    key_bytes: &[u8],
    key_len: u16,
    init: &StreamPutInit,
    digest: Checksum,
    stage: &StreamStage<'_, V>,
  ) -> ObjResult<ObjMeta> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let cur_fence = self.check_put_cond_locked(&init.key, &init.cond).await?;
    let mut writer = StreamFrameWriter::open(self, key_bytes, key_len, stage.len()).await?;
    let mut off = 0_u64;
    while off < stage.len() {
      let take = usize::try_from((stage.len() - off).min(STREAM_STAGE_REPLAY_CHUNK as u64))
        .map_err(|_| ObjErr::Backend("stream stage replay length overflow".into()))?;
      let chunk = stage.read_chunk(off, take).await?;
      writer.push_payload(&chunk).await?;
      off += take as u64;
    }
    writer
      .finish(&init.key, init.cond.clone(), digest, cur_fence)
      .await
  }
}
