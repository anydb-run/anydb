//! Persistent multi-level `prefix_block` B+ tree (`catalog.idx` / LSM segment) with 4 KiB blocks.

use core::{cmp::Ordering, mem::size_of};
use std::{
  mem::take,
  path::{Path, PathBuf},
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjResult};
use eliasfano::EliasFano;
use hio::fs::{File, open_opt, remove_file, rename, sync_dir};
use prefix_block::{BlockBuilder, BlockRef};
use zerocopy::{FromBytes, IntoBytes};

use crate::{
  catalog::{
    CatalogCheckpointStats, CatalogEntry, CatalogScanStats,
    format::{
      AsyncSeqWriter, CatalogSlot, IDX_FOOTER_LEN, IdxFooter, LeafRow, decode_footer,
      encode_footer, map_cat_io as map_io,
    },
  },
  cfg::SyncPolicy,
  format::SECTOR_ALIGN,
};

/// Subdirectory holding catalog index, LSM segments, WAL, and advisory lock files.
pub const CATALOG_DIR: &str = "catalog";
/// Active checkpointed B+ tree index file name.
pub const CATALOG_IDX_FILE: &str = "catalog.idx";
/// Temporary file name used for atomic checkpoint replacement.
pub const CATALOG_IDX_TMP_FILE: &str = "catalog.idx.tmp";
/// Unified commit WAL file name.
pub const CATALOG_WAL_FILE: &str = "catalog.wal";
/// Advisory exclusive lock file synchronizing catalog mutations across instances.
pub const CATALOG_LOCK_FILE: &str = "catalog.lock";

const LEAF_MAX_ENTRIES: usize = 128;
const INTERNAL_MAX_ENTRIES: usize = 128;

/// Metadata persisted in the checksummed footer of a catalog B+ tree segment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointMeta {
  /// Highest unified WAL LSN reflected in the checkpoint.
  pub checkpoint_lsn: u64,
  /// Highest object version/generation allocated through this checkpoint.
  pub max_version: u64,
  /// Monotonic checkpoint generation counter detecting cross-instance replacement.
  pub idx_gen: u64,
}

/// Decoded leaf block holding a single owned 4 KiB-aligned byte buffer without redundant copies.
pub(crate) struct LoadedLeaf {
  raw: Box<[u8]>,
  key_start: usize,
  key_end: usize,
  row_start: usize,
  row_end: usize,
}

impl LoadedLeaf {
  pub(crate) fn block_ref(&self) -> ObjResult<BlockRef<'_>> {
    BlockRef::from_bytes(&self.raw[self.key_start..self.key_end]).map_err(|_| ObjErr::Corrupt {
      expected: (self.key_end - self.key_start) as u32,
      actual: 0,
    })
  }

  fn rows(&self) -> ObjResult<&[LeafRow]> {
    <[LeafRow]>::ref_from_bytes(&self.raw[self.row_start..self.row_end]).map_err(|_| {
      ObjErr::Corrupt {
        expected: (self.row_end - self.row_start) as u32,
        actual: 0,
      }
    })
  }

  pub(crate) fn slot_at(&self, row_idx: usize, key_len: usize) -> ObjResult<CatalogSlot> {
    let rows = self.rows()?;
    let row = rows.get(row_idx).ok_or(ObjErr::Corrupt {
      expected: rows.len() as u32,
      actual: row_idx.min(u32::MAX as usize) as u32,
    })?;
    row.to_slot(key_len)
  }
}

async fn read_index_tail(
  file: &File,
  footer: &IdxFooter,
) -> ObjResult<(EliasFano, Vec<(String, u64)>)> {
  let flen = footer.fence_len as usize;
  let elen = footer.ef_len as usize;
  let total = flen.checked_add(elen).ok_or(ObjErr::Corrupt {
    expected: u32::MAX,
    actual: 0,
  })?;
  let (res, raw) = file
    .read_exact_at(vec![0_u8; total], footer.fence_off)
    .await;
  res.map_err(map_io)?;
  Checksum::new(ChecksumAlg::Crc32c, footer.tail_crc32c).verify(&raw)?;
  let fences = if flen == 0 {
    Vec::new()
  } else {
    icode::decode(&raw[..flen]).map_err(|_| ObjErr::Corrupt {
      expected: footer.fence_len,
      actual: 0,
    })?
  };
  let offsets = EliasFano::from_bytes(&raw[flen..]).map_err(|_| ObjErr::Corrupt {
    expected: footer.ef_len,
    actual: 0,
  })?;
  let expected_len = match (footer.leaf_cnt, footer.tree_height) {
    (0, 0) => 1_usize,
    (0, _) => {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    (_, 0) => {
      return Err(ObjErr::Corrupt {
        expected: footer.root_block_id.saturating_add(2),
        actual: 0,
      });
    }
    (..) => (footer.root_block_id as usize) + 2,
  };
  if offsets.len() != expected_len {
    return Err(ObjErr::Corrupt {
      expected: expected_len as u32,
      actual: offsets.len() as u32,
    });
  }
  Ok((offsets, fences))
}

async fn write_aligned_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  payload: &[u8],
) -> ObjResult<()> {
  let payload_len = u32::try_from(payload.len())
    .map_err(|_| ObjErr::Backend("catalog block payload exceeds u32".into()))?;
  let mut h = anydb_spi_obj::ChecksumHasher::new(ChecksumAlg::Crc32c);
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
  let key_bytes = key_builder.finish();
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
  let body = builder.finish();
  write_aligned_block(writer, cur_off, offsets, &body).await
}

/// Streaming writer building a 4 KiB-aligned immutable `CatalogIndex` segment.
pub(crate) struct SortedSegmentWriter {
  tmp_path: PathBuf,
  dst_path: PathBuf,
  writer: AsyncSeqWriter,
  cur_off: u64,
  offsets: Vec<u64>,
  cur_level: Vec<(Vec<u8>, u32)>,
  leaf_builder: BlockBuilder,
  leaf_rows: Vec<LeafRow>,
  leaf_first_key: Option<Vec<u8>>,
  next_block_id: u32,
  total_entries: u64,
  prev_key: Option<Vec<u8>>,
  scratch: Vec<u8>,
}

impl SortedSegmentWriter {
  pub(crate) async fn create(tmp_path: PathBuf, dst_path: PathBuf) -> ObjResult<Self> {
    let raw_file = open_opt()
      .create(true)
      .write(true)
      .truncate(true)
      .open(&tmp_path)
      .await
      .map_err(map_io)?;
    Ok(Self {
      tmp_path,
      dst_path,
      writer: AsyncSeqWriter::new(raw_file),
      cur_off: 0,
      offsets: vec![0],
      cur_level: Vec::new(),
      leaf_builder: BlockBuilder::new(),
      leaf_rows: Vec::with_capacity(LEAF_MAX_ENTRIES),
      leaf_first_key: None,
      next_block_id: 0,
      total_entries: 0,
      prev_key: None,
      scratch: Vec::with_capacity(12 * 1024),
    })
  }

  pub(crate) async fn push(&mut self, key: &[u8], slot: &CatalogSlot) -> ObjResult<()> {
    if let Some(ref prev) = self.prev_key
      && key <= prev.as_slice()
    {
      return Err(ObjErr::InvalidArg(
        "checkpoint keys must be strictly ascending".into(),
      ));
    }
    if self.leaf_first_key.is_none() {
      self.leaf_first_key = Some(key.to_vec());
    }
    self
      .leaf_builder
      .push(key, &[])
      .map_err(|e| ObjErr::Backend(format!("prefix_block push failed: {e:?}").into()))?;
    self.leaf_rows.push(LeafRow::from_slot(slot)?);
    self.total_entries = self.total_entries.saturating_add(1);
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

  pub(crate) async fn abort(self) {
    drop(self.writer);
    let _ = remove_file(&self.tmp_path).await;
  }

  pub(crate) async fn finish(
    mut self,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<CatalogIndex> {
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

    let mut tail_hasher = anydb_spi_obj::ChecksumHasher::new(ChecksumAlg::Crc32c);
    tail_hasher.update(&fence_bytes);
    tail_hasher.update(&ef_bytes);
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
      tail_crc32c,
    };
    self.writer.write_all(&encode_footer(&footer)).await?;
    self.writer.finish(sync_policy).await?;

    rename(&self.tmp_path, &self.dst_path)
      .await
      .map_err(map_io)?;
    if sync_policy == SyncPolicy::SyncAll
      && let Some(parent) = self.dst_path.parent()
    {
      sync_dir(parent).await.map_err(map_io)?;
    }

    let file = open_opt()
      .read(true)
      .open(&self.dst_path)
      .await
      .map_err(map_io)?;
    let file_bytes = file.stat().await.map_err(map_io)?.size;
    Ok(CatalogIndex {
      path: self.dst_path,
      file,
      footer,
      offsets: ef,
      fences: fences.to_vec(),
      file_bytes,
    })
  }
}

/// On-disk persistent B+ tree index keeping footer, fence snapshot, `EliasFano` offsets, and an open read handle.
pub struct CatalogIndex {
  path: PathBuf,
  file: File,
  footer: IdxFooter,
  offsets: EliasFano,
  fences: Vec<(String, u64)>,
  file_bytes: u64,
}

impl CatalogIndex {
  /// Opens an existing catalog index file, validating its 64-byte footer, tail CRC32C, and `EliasFano` table.
  pub async fn open(path: PathBuf) -> ObjResult<Self> {
    let file = open_opt().read(true).open(&path).await.map_err(map_io)?;
    let stat = file.stat().await.map_err(map_io)?;
    if stat.size < IDX_FOOTER_LEN as u64 {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: IDX_FOOTER_LEN as u32,
        actual: stat.size as u32,
      });
    }
    let footer_off = stat.size - IDX_FOOTER_LEN as u64;
    let (res, raw_footer) = file
      .read_exact_at(vec![0_u8; IDX_FOOTER_LEN], footer_off)
      .await;
    if let Err(err) = res {
      let _ = file.close().await;
      return Err(map_io(err));
    }
    let footer = match decode_footer(&raw_footer, stat.size) {
      Ok(f) => f,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    let tail = read_index_tail(&file, &footer).await;
    let (offsets, fences) = match tail {
      Ok(v) => v,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    Ok(Self {
      path,
      file,
      footer,
      offsets,
      fences,
      file_bytes: stat.size,
    })
  }

  /// Reads only the 64-byte footer of `path` to check `idx_gen` without loading offsets.
  pub async fn peek_footer(path: &Path) -> ObjResult<Option<CheckpointMeta>> {
    let file = match open_opt().read(true).open(path).await {
      Ok(f) => f,
      Err(err) => match map_io(err) {
        ObjErr::NotFound => return Ok(None),
        other => return Err(other),
      },
    };
    let stat = file.stat().await.map_err(map_io)?;
    if stat.size < IDX_FOOTER_LEN as u64 {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: IDX_FOOTER_LEN as u32,
        actual: stat.size as u32,
      });
    }
    let footer_off = stat.size - IDX_FOOTER_LEN as u64;
    let (res, raw) = file
      .read_exact_at(vec![0_u8; IDX_FOOTER_LEN], footer_off)
      .await;
    res.map_err(map_io)?;
    file.close().await.map_err(map_io)?;
    let f = decode_footer(&raw, stat.size)?;
    Ok(Some(CheckpointMeta {
      checkpoint_lsn: f.checkpoint_lsn,
      max_version: f.max_version,
      idx_gen: f.idx_gen,
    }))
  }

  /// Streams strictly sorted `(key, CatalogEntry)` pairs and fence epochs into an atomic `catalog.idx`.
  pub async fn write_sorted_checkpoint<I>(
    catalog_dir: &Path,
    iter: I,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<Self>
  where
    I: IntoIterator<Item = (String, CatalogEntry)>,
  {
    let tmp_path = catalog_dir.join(CATALOG_IDX_TMP_FILE);
    let dst_path = catalog_dir.join(CATALOG_IDX_FILE);
    Self::write_sorted_slots(
      tmp_path,
      dst_path,
      iter.into_iter().map(|(k, e)| (k, CatalogSlot::Put(e))),
      fences,
      meta,
      sync_policy,
    )
    .await
  }

  pub(crate) async fn write_sorted_slots<I>(
    tmp_path: PathBuf,
    dst_path: PathBuf,
    iter: I,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<Self>
  where
    I: IntoIterator<Item = (String, CatalogSlot)>,
  {
    let mut writer = SortedSegmentWriter::create(tmp_path, dst_path).await?;
    for (key, slot) in iter {
      if let Err(err) = writer.push(key.as_bytes(), &slot).await {
        writer.abort().await;
        return Err(err);
      }
    }
    writer.finish(fences, meta, sync_policy).await
  }

  /// Returns checkpointed epoch fences keyed by scope name.
  pub fn fences(&self) -> &[(String, u64)] {
    &self.fences
  }

  /// Returns checkpoint summary metrics.
  pub const fn checkpoint_stats(&self) -> CatalogCheckpointStats {
    CatalogCheckpointStats {
      entry_cnt: self.footer.total_entries,
      leaf_cnt: self.footer.leaf_cnt,
      tree_height: self.footer.tree_height,
      checkpoint_lsn: self.footer.checkpoint_lsn,
    }
  }

  /// Returns persisted checkpoint metadata (`checkpoint_lsn`, `max_version`, `idx_gen`).
  pub const fn meta(&self) -> CheckpointMeta {
    CheckpointMeta {
      checkpoint_lsn: self.footer.checkpoint_lsn,
      max_version: self.footer.max_version,
      idx_gen: self.footer.idx_gen,
    }
  }

  /// Returns the number of leaf blocks in this index.
  pub const fn leaf_cnt(&self) -> u32 {
    self.footer.leaf_cnt
  }

  /// Returns the height of the B+ tree.
  pub const fn tree_height(&self) -> u16 {
    self.footer.tree_height
  }

  /// Returns the index file path.
  pub fn path(&self) -> &Path {
    &self.path
  }

  /// Returns the on-disk byte size of this index segment.
  pub const fn file_bytes(&self) -> u64 {
    self.file_bytes
  }

  async fn read_block_raw(&self, block_id: u32) -> ObjResult<(Box<[u8]>, usize)> {
    let idx = block_id as usize;
    let start = self.offsets.get(idx).ok_or(ObjErr::Corrupt {
      expected: self.offsets.len() as u32,
      actual: block_id,
    })?;
    let end = self.offsets.get(idx + 1).ok_or(ObjErr::Corrupt {
      expected: self.offsets.len() as u32,
      actual: block_id + 1,
    })?;
    if end < start + 8 {
      return Err(ObjErr::Corrupt {
        expected: 8,
        actual: (end.saturating_sub(start)) as u32,
      });
    }
    let len = (end - start) as usize;
    let (res, buf) = self.file.read_exact_at(vec![0_u8; len], start).await;
    res.map_err(map_io)?;

    let want_crc = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let payload_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    let payload_end = 8_usize.checked_add(payload_len).ok_or(ObjErr::Corrupt {
      expected: len as u32,
      actual: u32::MAX,
    })?;
    if payload_end > len {
      return Err(ObjErr::Corrupt {
        expected: payload_end.min(u32::MAX as usize) as u32,
        actual: len as u32,
      });
    }
    Checksum::new(ChecksumAlg::Crc32c, want_crc).verify(&buf[4..payload_end])?;
    Ok((buf.into_boxed_slice(), payload_end))
  }

  /// Loads and CRC-verifies a single leaf block without copying key/value buffers.
  pub(crate) async fn load_leaf(
    &self,
    leaf_id: u32,
    stats: &mut CatalogScanStats,
  ) -> ObjResult<LoadedLeaf> {
    let (raw, payload_end) = self.read_block_raw(leaf_id).await?;
    stats.tree_nodes_visited = stats.tree_nodes_visited.saturating_add(1);
    if payload_end < 12 {
      return Err(ObjErr::Corrupt {
        expected: 12,
        actual: payload_end as u32,
      });
    }
    let key_len = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
    let key_start = 12_usize;
    let row_start = key_start.checked_add(key_len).ok_or(ObjErr::Corrupt {
      expected: payload_end as u32,
      actual: u32::MAX,
    })?;
    if row_start > payload_end {
      return Err(ObjErr::Corrupt {
        expected: row_start as u32,
        actual: payload_end as u32,
      });
    }
    let row_bytes_len = payload_end - row_start;
    if !row_bytes_len.is_multiple_of(size_of::<LeafRow>()) {
      return Err(ObjErr::Corrupt {
        expected: size_of::<LeafRow>() as u32,
        actual: row_bytes_len as u32,
      });
    }
    let leaf = LoadedLeaf {
      raw,
      key_start,
      key_end: row_start,
      row_start,
      row_end: payload_end,
    };
    let _ = leaf.block_ref()?;
    let _ = leaf.rows()?;
    Ok(leaf)
  }

  /// Walks internal B+ tree levels to locate the leaf block that may contain `target`.
  pub(crate) async fn seek_leaf_id(
    &self,
    target: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<u32>> {
    if self.footer.leaf_cnt == 0 {
      return Ok(None);
    }
    let mut cur_id = self.footer.root_block_id;
    let levels = self.footer.tree_height.saturating_sub(1);
    for _ in 0..levels {
      let (raw, payload_end) = self.read_block_raw(cur_id).await?;
      stats.tree_nodes_visited = stats.tree_nodes_visited.saturating_add(1);
      let block = BlockRef::from_bytes(&raw[8..payload_end]).map_err(|_| ObjErr::Corrupt {
        expected: cur_id,
        actual: 0,
      })?;
      let mut cursor = block.seek(target);
      if cursor.key() != Some(target) {
        if cursor.valid() {
          if !cursor.prev() {
            cursor.seek_to_first();
          }
        } else {
          cursor.seek_to_last();
        }
      }
      let Some(val) = cursor.val() else {
        return Ok(None);
      };
      if val.len() != 4 {
        return Err(ObjErr::Corrupt {
          expected: 4,
          actual: val.len() as u32,
        });
      }
      cur_id = u32::from_le_bytes([val[0], val[1], val[2], val[3]]);
    }
    Ok(Some(cur_id))
  }

  /// Point-looks up `key` in this B+ tree segment, returning either `Put` or `Tombstone`.
  pub(crate) async fn get_slot(
    &self,
    key: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<CatalogSlot>> {
    let Some(leaf_id) = self.seek_leaf_id(key, stats).await? else {
      return Ok(None);
    };
    let leaf = self.load_leaf(leaf_id, stats).await?;
    let block = leaf.block_ref()?;
    if block.get(key).is_none() {
      return Ok(None);
    }
    let mut c = block.iter();
    let mut row_idx = 0_usize;
    while c.valid() {
      if let Some(k) = c.key() {
        match k.cmp(key) {
          Ordering::Equal => return Ok(Some(leaf.slot_at(row_idx, key.len())?)),
          Ordering::Greater => break,
          Ordering::Less => {}
        }
      }
      row_idx += 1;
      if !c.advance() {
        break;
      }
    }
    Ok(None)
  }

  /// Point-looks up `key` in the B+ tree, touching `tree_height` nodes.
  pub async fn get(
    &self,
    key: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<CatalogEntry>> {
    match self.get_slot(key, stats).await? {
      Some(CatalogSlot::Put(entry)) => Ok(Some(entry)),
      Some(CatalogSlot::Tombstone { .. }) | None => Ok(None),
    }
  }
}
