//! Streaming writer building a 4 KiB-aligned immutable `CatalogIndex` segment.

use std::{cell::RefCell, mem::take, path::PathBuf, rc::Rc};

use anydb_spi_obj::{ChecksumAlg, ChecksumHasher, ObjErr, ObjResult};
use eliasfano::EliasFano;
use hio_fs::{AtomicWrite, OpenOpt};
use ihash::hash64;
use prefix_block::BlockBuilder;
use xor_filter::{Bf8, Ribbon};
use zerocopy::IntoBytes;

use super::{CatalogIndex, CheckpointMeta, SegmentFilter};
use crate::{
  HioFile as File,
  catalog::{
    block_cache::{BLOCK_CACHE_CAP, BlockCache},
    format::{
      AsyncSeqWriter, CatalogSlot, IdxFooter, LeafRow, encode_footer, map_cat_io as map_io,
    },
  },
  cfg::SyncPolicy,
  format::SECTOR_ALIGN,
};

const LEAF_MAX_ENTRIES: usize = 128;
const INTERNAL_MAX_ENTRIES: usize = 128;

enum WriterTarget {
  Atomic {
    dst_path: PathBuf,
    atomic: AtomicWrite<crate::PlatDriver>,
  },
  Staged,
}

struct FinishedSegment {
  target: WriterTarget,
  file: File,
  footer: IdxFooter,
  offsets: EliasFano,
  filter: Option<SegmentFilter>,
  bounds: Option<(Vec<u8>, Vec<u8>)>,
  tombstone_entries: u64,
}

async fn write_aligned_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  payload: &[u8],
) -> ObjResult<()> {
  let payload_len = u32::try_from(payload.len())
    .map_err(|_| ObjErr::Backend("catalog block payload exceeds u32".into()))?;
  let mut h = ChecksumHasher::new(ChecksumAlg::Crc32c);
  h.update(&payload_len.to_le_bytes());
  h.update(payload);
  let csum = h.finalize().value;

  writer.write_all(&csum.to_le_bytes()).await?;
  writer.write_all(&payload_len.to_le_bytes()).await?;
  writer.write_all(payload).await?;

  let raw_len = 8_usize
    .checked_add(payload.len())
    .ok_or(ObjErr::PayloadTooLarge {
      limit: u32::MAX as usize,
      actual: payload.len(),
    })?;
  let rem = raw_len % SECTOR_ALIGN;
  let pad = if rem == 0 { 0 } else { SECTOR_ALIGN - rem };
  if pad > 0 {
    writer.write_zeros(pad).await?;
  }
  *cur_off = cur_off
    .saturating_add(raw_len as u64)
    .saturating_add(pad as u64);
  offsets.push(*cur_off);
  Ok(())
}

async fn flush_leaf_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  key_builder: BlockBuilder,
  rows: &[LeafRow],
  scratch: &mut Vec<u8>,
) -> ObjResult<()> {
  let key_bytes = key_builder
    .finish()
    .map_err(|e| ObjErr::Backend(format!("prefix_block finish failed: {e}").into()))?;
  let key_len = u32::try_from(key_bytes.len())
    .map_err(|_| ObjErr::Backend("catalog leaf key block exceeds u32".into()))?;
  let row_bytes = rows.as_bytes();
  scratch.clear();
  scratch.reserve(4 + key_bytes.len() + row_bytes.len());
  scratch.extend_from_slice(&key_len.to_le_bytes());
  scratch.extend_from_slice(&key_bytes);
  scratch.extend_from_slice(row_bytes);
  write_aligned_block(writer, cur_off, offsets, scratch).await
}

async fn flush_internal_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  builder: BlockBuilder,
) -> ObjResult<()> {
  let body = builder
    .finish()
    .map_err(|e| ObjErr::Backend(format!("prefix_block finish failed: {e}").into()))?;
  write_aligned_block(writer, cur_off, offsets, &body).await
}

/// Streaming writer building a 4 KiB-aligned immutable `CatalogIndex` segment.
pub(crate) struct SortedSegmentWriter {
  target: WriterTarget,
  writer: AsyncSeqWriter,
  cur_off: u64,
  offsets: Vec<u64>,
  cur_level: Vec<(Vec<u8>, u32)>,
  leaf_builder: BlockBuilder,
  leaf_rows: Vec<LeafRow>,
  leaf_first_key: Option<Vec<u8>>,
  next_block_id: u32,
  total_entries: u64,
  tombstone_entries: u64,
  key_hashes: Vec<u64>,
  min_key: Option<Vec<u8>>,
  prev_key: Option<Vec<u8>>,
  scratch: Vec<u8>,
}

impl SortedSegmentWriter {
  fn new_with_target(target: WriterTarget, raw_file: File) -> Self {
    Self {
      target,
      writer: AsyncSeqWriter::new(raw_file),
      cur_off: 0,
      offsets: vec![0],
      cur_level: Vec::new(),
      leaf_builder: BlockBuilder::new(),
      leaf_rows: Vec::with_capacity(LEAF_MAX_ENTRIES),
      leaf_first_key: None,
      next_block_id: 0,
      total_entries: 0,
      tombstone_entries: 0,
      key_hashes: Vec::new(),
      min_key: None,
      prev_key: None,
      scratch: Vec::with_capacity(12 * 1024),
    }
  }

  pub(crate) async fn create(tmp_path: PathBuf, dst_path: PathBuf) -> ObjResult<Self> {
    let tmp_name = tmp_path
      .file_name()
      .and_then(|name| name.to_str())
      .ok_or_else(|| ObjErr::InvalidArg("catalog temporary file name must be utf-8".into()))?;
    let driver = crate::current_driver_obj()?;
    let (atomic, raw_file) = AtomicWrite::create(&driver, &dst_path, Some(tmp_name))
      .await
      .map_err(map_io)?;
    Ok(Self::new_with_target(
      WriterTarget::Atomic { dst_path, atomic },
      raw_file,
    ))
  }

  /// Creates an exclusively owned staged segment file that is not renamed until locked Phase 3.
  pub(crate) async fn create_staged(staged_path: PathBuf) -> ObjResult<Self> {
    let raw_file = OpenOpt::new(crate::current_driver_obj()?)
      .write(true)
      .create_new(true)
      .open(&staged_path)
      .await
      .map_err(map_io)?;
    Ok(Self::new_with_target(WriterTarget::Staged, raw_file))
  }

  pub(crate) async fn push(&mut self, key: &[u8], slot: &CatalogSlot) -> ObjResult<()> {
    if let Some(ref prev) = self.prev_key
      && key <= prev.as_slice()
    {
      return Err(ObjErr::InvalidArg(
        "checkpoint keys must be strictly ascending".into(),
      ));
    }
    if self.min_key.is_none() {
      self.min_key = Some(key.to_vec());
    }
    if self.leaf_first_key.is_none() {
      self.leaf_first_key = Some(key.to_vec());
    }
    self
      .leaf_builder
      .push(key, &[])
      .map_err(|e| ObjErr::Backend(format!("prefix_block push failed: {e:?}").into()))?;
    self.leaf_rows.push(LeafRow::from_slot(slot)?);
    self.key_hashes.push(hash64(key));
    self.total_entries = self.total_entries.saturating_add(1);
    if matches!(slot, CatalogSlot::Tombstone { .. }) {
      self.tombstone_entries = self.tombstone_entries.saturating_add(1);
    }
    self.prev_key = Some(key.to_vec());

    if self.leaf_rows.len() >= LEAF_MAX_ENTRIES {
      let builder = take(&mut self.leaf_builder);
      flush_leaf_block(
        &mut self.writer,
        &mut self.cur_off,
        &mut self.offsets,
        builder,
        &self.leaf_rows,
        &mut self.scratch,
      )
      .await?;
      self.leaf_rows.clear();
      if let Some(fk) = self.leaf_first_key.take() {
        self.cur_level.push((fk, self.next_block_id));
      }
      self.next_block_id = self.next_block_id.saturating_add(1);
    }
    Ok(())
  }

  #[inline]
  pub(crate) fn approx_bytes(&self) -> u64 {
    self
      .cur_off
      .saturating_add((self.leaf_rows.len() as u64).saturating_mul(64))
  }

  #[inline]
  pub(crate) const fn has_entries(&self) -> bool {
    self.total_entries > 0
  }

  pub(crate) async fn abort(self) {
    drop(self.writer);
    if let WriterTarget::Atomic { atomic, .. } = self.target {
      atomic.abort().await;
    }
  }

  async fn finish_to_file(
    mut self,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
  ) -> ObjResult<FinishedSegment> {
    if !self.leaf_rows.is_empty() {
      let builder = take(&mut self.leaf_builder);
      flush_leaf_block(
        &mut self.writer,
        &mut self.cur_off,
        &mut self.offsets,
        builder,
        &self.leaf_rows,
        &mut self.scratch,
      )
      .await?;
      self.leaf_rows.clear();
      if let Some(fk) = self.leaf_first_key.take() {
        self.cur_level.push((fk, self.next_block_id));
      }
      self.next_block_id = self.next_block_id.saturating_add(1);
    }

    let leaf_cnt = self.next_block_id;
    let mut tree_height: u16 = if leaf_cnt == 0 { 0 } else { 1 };
    let mut root_block_id = leaf_cnt.saturating_sub(1);

    while self.cur_level.len() > 1 {
      let mut next_level: Vec<(Vec<u8>, u32)> = Vec::new();
      for chunk in self.cur_level.chunks(INTERNAL_MAX_ENTRIES) {
        let mut builder = BlockBuilder::new();
        for (fk, child_id) in chunk {
          builder
            .push(fk, &child_id.to_le_bytes())
            .map_err(|e| ObjErr::Backend(format!("internal push failed: {e:?}").into()))?;
        }
        flush_internal_block(
          &mut self.writer,
          &mut self.cur_off,
          &mut self.offsets,
          builder,
        )
        .await?;
        next_level.push((chunk[0].0.clone(), self.next_block_id));
        self.next_block_id = self.next_block_id.saturating_add(1);
      }
      tree_height = tree_height.saturating_add(1);
      root_block_id = self.next_block_id.saturating_sub(1);
      self.cur_level = next_level;
    }

    let fence_bytes = if fences.is_empty() {
      Vec::new()
    } else {
      icode::encode(&fences)
    };
    let fence_len = u32::try_from(fence_bytes.len())
      .map_err(|_| ObjErr::Backend("catalog fence tail exceeds u32".into()))?;
    let fence_off = self.cur_off;
    self.writer.write_all(&fence_bytes).await?;

    let ef = EliasFano::from_sorted(&self.offsets)
      .map_err(|e| ObjErr::Backend(format!("eliasfano build failed: {e:?}").into()))?;
    let ef_bytes = ef.to_bytes();
    let ef_len = u32::try_from(ef_bytes.len())
      .map_err(|_| ObjErr::Backend("catalog offset index exceeds u32".into()))?;
    self.writer.write_all(&ef_bytes).await?;

    let (filter, filter_bytes) = if self.key_hashes.is_empty() {
      (None, Vec::new())
    } else {
      let seg_filter = match Ribbon::from_hashes(&self.key_hashes) {
        Ok(r) => SegmentFilter::Ribbon(r),
        Err(_) => {
          let bf = Bf8::try_from_hashes(&self.key_hashes)
            .map_err(|e| ObjErr::Backend(format!("segment filter build failed: {e}").into()))?;
          SegmentFilter::Bf8(bf)
        }
      };
      let encoded = seg_filter.encode();
      (Some(seg_filter), encoded)
    };
    let filter_len = u32::try_from(filter_bytes.len())
      .map_err(|_| ObjErr::Backend("catalog segment filter exceeds u32".into()))?;
    self.writer.write_all(&filter_bytes).await?;

    let mut tail_hasher = ChecksumHasher::new(ChecksumAlg::Crc32c);
    tail_hasher.update(&fence_bytes);
    tail_hasher.update(&ef_bytes);
    tail_hasher.update(&filter_bytes);
    let tail_crc32c = tail_hasher.finalize().value;

    let footer = IdxFooter {
      tree_height,
      root_block_id,
      leaf_cnt,
      total_entries: self.total_entries,
      checkpoint_lsn: meta.checkpoint_lsn,
      max_version: meta.max_version,
      idx_gen: meta.idx_gen,
      ef_len,
      fence_off,
      fence_len,
      filter_len,
      tail_crc32c,
    };
    self.writer.write_all(&encode_footer(&footer)).await?;
    let file = self.writer.flush_into_file().await?;
    let bounds = self.min_key.zip(self.prev_key);
    Ok(FinishedSegment {
      target: self.target,
      file,
      footer,
      offsets: ef,
      filter,
      bounds,
      tombstone_entries: self.tombstone_entries,
    })
  }

  pub(crate) async fn finish(
    self,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<(CatalogIndex, Option<(Vec<u8>, Vec<u8>)>)> {
    let finished = self.finish_to_file(fences, meta).await?;
    let WriterTarget::Atomic { dst_path, atomic } = finished.target else {
      let _ = finished.file.close().await;
      return Err(ObjErr::InvalidArg(
        "finish called on staged segment writer".into(),
      ));
    };
    atomic
      .commit(finished.file, sync_policy.atomic_sync_mode())
      .await
      .map_err(map_io)?;

    let file = OpenOpt::new(crate::current_driver_obj()?)
      .read(true)
      .open(&dst_path)
      .await
      .map_err(map_io)?;
    let file_bytes = file.stat().await.map_err(map_io)?.size;
    Ok((
      CatalogIndex {
        path: dst_path,
        file,
        footer: finished.footer,
        offsets: finished.offsets,
        filter: finished.filter,
        fences: Rc::new(fences.to_vec()),
        file_bytes,
        tombstone_cnt: finished.tombstone_entries,
        block_cache: RefCell::new(BlockCache::new(BLOCK_CACHE_CAP)),
      },
      finished.bounds,
    ))
  }

  /// Finalizes and syncs a staged segment in place without renaming to a final `lsm_<gen>.idx`.
  pub(crate) async fn finish_staged(
    self,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<(Option<(Vec<u8>, Vec<u8>)>, u64)> {
    let finished = self.finish_to_file(fences, meta).await?;
    let sync_res = match sync_policy {
      SyncPolicy::Buffered => Ok(()),
      SyncPolicy::SyncData => finished.file.sync_data().await,
      SyncPolicy::SyncAll => finished.file.sync_all().await,
    };
    if let Err(err) = sync_res {
      let _ = finished.file.close().await;
      return Err(map_io(err));
    }
    finished.file.close().await.map_err(map_io)?;
    Ok((finished.bounds, finished.tombstone_entries))
  }
}
