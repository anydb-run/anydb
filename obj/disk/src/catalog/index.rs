//! Persistent multi-level `prefix_block` B+ tree (`catalog.idx` / LSM segment) with 4 KiB blocks.

use core::{cmp::Ordering, mem::size_of};
use std::{
  cell::RefCell,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjResult};
use eliasfano::EliasFano;
use hio_fs::OpenOpt;
use prefix_block::BlockRef;
use xor_filter::{Bf8, Ribbon};
use zerocopy::FromBytes;

use crate::{
  HioFile as File,
  catalog::{
    CatalogCheckpointStats, CatalogEntry, CatalogScanStats,
    block_cache::{BLOCK_CACHE_CAP, BlockCache, CachedBlock},
    format::{
      CatalogSlot, IDX_FOOTER_LEN, IdxFooter, LeafRow, decode_footer, map_cat_io as map_io,
    },
  },
  cfg::SyncPolicy,
};

mod writer;

pub(crate) use writer::SortedSegmentWriter;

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

/// Decoded leaf block holding one shared 4 KiB-aligned byte buffer without redundant copies.
pub(crate) struct LoadedLeaf {
  raw: Rc<[u8]>,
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

const FILTER_KIND_RIBBON: u8 = 1;
const FILTER_KIND_BF8: u8 = 2;
const RIBBON_HDR_LEN: usize = 14;
const BF8_HDR_LEN: usize = 21;

pub(crate) enum SegmentFilter {
  Ribbon(Ribbon),
  Bf8(Bf8),
}

impl SegmentFilter {
  #[inline]
  pub(crate) fn contains_key(&self, key: &[u8]) -> bool {
    match self {
      Self::Ribbon(r) => r.contains_key(key),
      Self::Bf8(b) => b.contains_key(key),
    }
  }

  pub(crate) fn encode(&self) -> Vec<u8> {
    match self {
      Self::Ribbon(r) => {
        let data = r.as_bytes();
        let mut out = Vec::with_capacity(RIBBON_HDR_LEN + data.len());
        out.push(FILTER_KIND_RIBBON);
        out.extend_from_slice(&r.seed().to_le_bytes());
        out.extend_from_slice(&r.slot_n().to_le_bytes());
        out.push(r.bits());
        out.extend_from_slice(data);
        out
      }
      Self::Bf8(b) => {
        let desc = b.desc();
        let fps = b.fingerprint_li();
        let mut out = Vec::with_capacity(BF8_HDR_LEN + fps.len());
        out.push(FILTER_KIND_BF8);
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(&desc.seed.to_le_bytes());
        out.extend_from_slice(&desc.seg_len.to_le_bytes());
        out.extend_from_slice(&desc.seg_count_len.to_le_bytes());
        out.extend_from_slice(fps);
        out
      }
    }
  }

  fn decode(raw: &[u8], expected_len: u32) -> ObjResult<Self> {
    let Some(&kind) = raw.first() else {
      return Err(ObjErr::Corrupt {
        expected: expected_len,
        actual: 0,
      });
    };
    match kind {
      FILTER_KIND_RIBBON => {
        if raw.len() < RIBBON_HDR_LEN {
          return Err(ObjErr::Corrupt {
            expected: RIBBON_HDR_LEN as u32,
            actual: raw.len() as u32,
          });
        }
        let seed = u64::from_le_bytes([
          raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7], raw[8],
        ]);
        let slot_n = u32::from_le_bytes([raw[9], raw[10], raw[11], raw[12]]);
        if slot_n == 0 {
          return Err(ObjErr::Corrupt {
            expected: 1,
            actual: 0,
          });
        }
        let bits = raw[13];
        let data = Box::<[u8]>::from(&raw[RIBBON_HDR_LEN..]);
        Ribbon::from_parts(seed, slot_n, bits, data)
          .map(Self::Ribbon)
          .map_err(|_| ObjErr::Corrupt {
            expected: expected_len,
            actual: raw.len() as u32,
          })
      }
      FILTER_KIND_BF8 => {
        if raw.len() < BF8_HDR_LEN {
          return Err(ObjErr::Corrupt {
            expected: BF8_HDR_LEN as u32,
            actual: raw.len() as u32,
          });
        }
        let n = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
        if n == 0 {
          return Err(ObjErr::Corrupt {
            expected: 1,
            actual: 0,
          });
        }
        let seed = u64::from_le_bytes([
          raw[5], raw[6], raw[7], raw[8], raw[9], raw[10], raw[11], raw[12],
        ]);
        let seg_len = u32::from_le_bytes([raw[13], raw[14], raw[15], raw[16]]);
        let seg_count_len = u32::from_le_bytes([raw[17], raw[18], raw[19], raw[20]]);
        let fps = Box::<[u8]>::from(&raw[BF8_HDR_LEN..]);
        Bf8::from_parts(n, seed, seg_len, seg_count_len, fps)
          .map(Self::Bf8)
          .map_err(|_| ObjErr::Corrupt {
            expected: expected_len,
            actual: raw.len() as u32,
          })
      }
      _ => Err(ObjErr::Corrupt {
        expected: u32::from(FILTER_KIND_RIBBON),
        actual: u32::from(kind),
      }),
    }
  }
}

async fn read_index_tail(
  file: &File,
  footer: &IdxFooter,
) -> ObjResult<(EliasFano, Vec<(String, u64)>, Option<SegmentFilter>)> {
  let flen = footer.fence_len as usize;
  let elen = footer.ef_len as usize;
  let xlen = footer.filter_len as usize;
  let total = flen
    .checked_add(elen)
    .and_then(|v| v.checked_add(xlen))
    .ok_or(ObjErr::Corrupt {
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
    icode::decode_exact(&raw[..flen]).map_err(|_| ObjErr::Corrupt {
      expected: footer.fence_len,
      actual: 0,
    })?
  };
  let ef_end = flen + elen;
  let offsets = EliasFano::from_bytes(&raw[flen..ef_end]).map_err(|_| ObjErr::Corrupt {
    expected: footer.ef_len,
    actual: 0,
  })?;
  let filter = if xlen == 0 {
    if footer.total_entries != 0 {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    None
  } else {
    if footer.total_entries == 0 {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: footer.filter_len,
      });
    }
    Some(SegmentFilter::decode(&raw[ef_end..], footer.filter_len)?)
  };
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
  Ok((offsets, fences, filter))
}

/// On-disk persistent B+ tree index keeping footer, fence snapshot, `EliasFano` offsets, and an open read handle.
pub struct CatalogIndex {
  path: PathBuf,
  file: File,
  footer: IdxFooter,
  offsets: EliasFano,
  filter: Option<SegmentFilter>,
  fences: Rc<Vec<(String, u64)>>,
  file_bytes: u64,
  tombstone_cnt: u64,
  block_cache: RefCell<BlockCache>,
}

impl CatalogIndex {
  /// Opens an existing catalog index file, validating its 68-byte footer, tail CRC32C, filter, and `EliasFano` table.
  pub async fn open(path: PathBuf) -> ObjResult<Self> {
    let file = OpenOpt::new(crate::current_driver_obj()?)
      .read(true)
      .open(&path)
      .await
      .map_err(map_io)?;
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
    let (offsets, fences, filter) = match tail {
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
      filter,
      fences: Rc::new(fences),
      file_bytes: stat.size,
      tombstone_cnt: 0,
      block_cache: RefCell::new(BlockCache::new(BLOCK_CACHE_CAP)),
    })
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
    .map(|(idx, _)| idx)
  }

  pub(crate) async fn write_sorted_slots<I>(
    tmp_path: PathBuf,
    dst_path: PathBuf,
    iter: I,
    fences: &[(String, u64)],
    meta: CheckpointMeta,
    sync_policy: SyncPolicy,
  ) -> ObjResult<(Self, Option<(Vec<u8>, Vec<u8>)>)>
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

  /// Returns the index file path.
  pub fn path(&self) -> &Path {
    &self.path
  }

  /// Returns the on-disk byte size of this index segment.
  pub const fn file_bytes(&self) -> u64 {
    self.file_bytes
  }

  /// Returns the number of tombstone entries recorded when writing this index segment.
  pub(crate) const fn tombstone_cnt(&self) -> u64 {
    self.tombstone_cnt
  }

  async fn read_block_raw(&self, block_id: u32) -> ObjResult<(Rc<[u8]>, usize)> {
    let cached = self.block_cache.borrow().get(block_id);
    if let Some(cached) = cached {
      return Ok((cached.raw, cached.payload_end));
    }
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
    let raw: Rc<[u8]> = Rc::from(buf);
    self.block_cache.borrow_mut().insert(
      block_id,
      CachedBlock {
        raw: Rc::clone(&raw),
        payload_end,
      },
    );
    Ok((raw, payload_end))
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
    if let Some(ref filter) = self.filter
      && !filter.contains_key(key)
    {
      return Ok(None);
    }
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
