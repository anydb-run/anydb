//! Persistent multi-level `prefix_block` B+ tree (`catalog.idx`) with `EliasFano` block offsets.

use std::{
  io::{Error as StdIoError, ErrorKind},
  mem::take,
  path::{Path, PathBuf},
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjResult};
use anydb_spi_type::Epoch;
use eliasfano::EliasFano;
use hio::fs::{File, open_opt, remove_file, rename, sync_dir};
use icode::{Decode, Encode};
use prefix_block::{Block, BlockBuilder};

use crate::{
  catalog::{CatalogCheckpointStats, CatalogEntry, CatalogScanStats},
  cfg::SyncPolicy,
  format::{pack_meta_flags, unpack_meta_flags},
};

/// Subdirectory holding catalog index, WAL, and advisory lock files.
pub const CATALOG_DIR: &str = "catalog";
/// Active checkpointed B+ tree index file name.
pub const CATALOG_IDX_FILE: &str = "catalog.idx";
/// Temporary file name used for atomic checkpoint replacement.
pub const CATALOG_IDX_TMP_FILE: &str = "catalog.idx.tmp";
/// Unified commit WAL file name.
pub const CATALOG_WAL_FILE: &str = "catalog.wal";
/// Advisory exclusive lock file synchronizing catalog mutations across instances.
pub const CATALOG_LOCK_FILE: &str = "catalog.lock";

const IDX_MAGIC: [u8; 4] = *b"CATX";
const IDX_VERSION: u16 = 4;
const IDX_FOOTER_LEN: usize = 60;
const LEAF_MAX_ENTRIES: usize = 128;
const INTERNAL_MAX_ENTRIES: usize = 128;
const WRITE_BUF_CAP: usize = 1024 * 1024;

/// Metadata persisted in the checksummed footer of `catalog.idx`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointMeta {
  /// Highest unified WAL LSN reflected in the checkpoint.
  pub checkpoint_lsn: u64,
  /// Highest object version/generation allocated through this checkpoint.
  pub max_version: u64,
  /// Monotonic checkpoint generation counter detecting cross-instance replacement.
  pub idx_gen: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IdxFooter {
  pub(crate) tree_height: u16,
  pub(crate) root_block_id: u32,
  pub(crate) leaf_cnt: u32,
  pub(crate) total_entries: u64,
  pub(crate) checkpoint_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) idx_gen: u64,
  pub(crate) ef_len: u32,
  pub(crate) fence_off: u64,
  pub(crate) fence_len: u32,
}

/// Columnar `icode` value block paired with each leaf `prefix_block`.
#[derive(Debug, Default, Encode, Decode)]
pub(crate) struct LeafColValues {
  pub(crate) vol_id: Vec<u64>,
  pub(crate) offset: Vec<u64>,
  pub(crate) size_byte: Vec<u64>,
  pub(crate) stored_len: Vec<u32>,
  pub(crate) key_len: Vec<u16>,
  pub(crate) obj_gen: Vec<u64>,
  pub(crate) etag: Vec<u64>,
  pub(crate) checksum_alg: Vec<u8>,
  pub(crate) checksum_val: Vec<u32>,
  pub(crate) epoch: Vec<u64>,
  pub(crate) lsn: Vec<u64>,
  pub(crate) meta_flags: Vec<u8>,
}

impl LeafColValues {
  fn with_capacity(cap: usize) -> Self {
    Self {
      vol_id: Vec::with_capacity(cap),
      offset: Vec::with_capacity(cap),
      size_byte: Vec::with_capacity(cap),
      stored_len: Vec::with_capacity(cap),
      key_len: Vec::with_capacity(cap),
      obj_gen: Vec::with_capacity(cap),
      etag: Vec::with_capacity(cap),
      checksum_alg: Vec::with_capacity(cap),
      checksum_val: Vec::with_capacity(cap),
      epoch: Vec::with_capacity(cap),
      lsn: Vec::with_capacity(cap),
      meta_flags: Vec::with_capacity(cap),
    }
  }

  fn push(&mut self, entry: &CatalogEntry) {
    self.vol_id.push(entry.vol_id);
    self.offset.push(entry.offset);
    self.size_byte.push(entry.size_byte);
    self.stored_len.push(entry.stored_len);
    self.key_len.push(entry.key_len);
    self.obj_gen.push(entry.obj_gen);
    self.etag.push(entry.etag);
    self.checksum_alg.push(entry.checksum.alg.tag());
    self.checksum_val.push(entry.checksum.value);
    self.epoch.push(entry.epoch.0);
    self.lsn.push(entry.lsn);
    self.meta_flags.push(pack_meta_flags(
      entry.codec,
      entry.stream_class,
      entry.high_entropy_hint,
    ));
  }

  fn get_row(&self, idx: usize) -> ObjResult<CatalogEntry> {
    let missing = || ObjErr::Corrupt {
      expected: self.vol_id.len() as u32,
      actual: idx as u32,
    };
    let alg_tag = *self.checksum_alg.get(idx).ok_or_else(missing)?;
    let alg = ChecksumAlg::from_tag(alg_tag)?;
    let val = *self.checksum_val.get(idx).ok_or_else(missing)?;
    let flags = *self.meta_flags.get(idx).ok_or_else(missing)?;
    let (codec, stream_class, high_entropy_hint) = unpack_meta_flags(flags)?;
    Ok(CatalogEntry {
      vol_id: *self.vol_id.get(idx).ok_or_else(missing)?,
      offset: *self.offset.get(idx).ok_or_else(missing)?,
      size_byte: *self.size_byte.get(idx).ok_or_else(missing)?,
      stored_len: *self.stored_len.get(idx).ok_or_else(missing)?,
      key_len: *self.key_len.get(idx).ok_or_else(missing)?,
      obj_gen: *self.obj_gen.get(idx).ok_or_else(missing)?,
      etag: *self.etag.get(idx).ok_or_else(missing)?,
      checksum: Checksum::new(alg, val),
      epoch: Epoch(*self.epoch.get(idx).ok_or_else(missing)?),
      lsn: *self.lsn.get(idx).ok_or_else(missing)?,
      codec,
      high_entropy_hint,
      stream_class,
    })
  }
}

/// Decoded leaf block holding its `prefix_block` key view and columnar entry values.
pub(crate) struct LoadedLeaf {
  pub(crate) leaf_id: u32,
  pub(crate) keys: Block,
  pub(crate) cols: LeafColValues,
}

impl LoadedLeaf {
  pub(crate) fn entry_from_val(&self, val_bytes: &[u8]) -> ObjResult<CatalogEntry> {
    if val_bytes.len() != 2 {
      return Err(ObjErr::Corrupt {
        expected: 2,
        actual: val_bytes.len() as u32,
      });
    }
    let idx = u16::from_le_bytes([val_bytes[0], val_bytes[1]]) as usize;
    self.cols.get_row(idx)
  }
}

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

fn footer_checksum(buf: &[u8; IDX_FOOTER_LEN]) -> u32 {
  Checksum::crc32c(&buf[..56]).value
}

fn encode_footer(f: &IdxFooter) -> [u8; IDX_FOOTER_LEN] {
  let mut buf = [0_u8; IDX_FOOTER_LEN];
  buf[0..4].copy_from_slice(&IDX_MAGIC);
  buf[4..6].copy_from_slice(&IDX_VERSION.to_le_bytes());
  buf[6..8].copy_from_slice(&f.tree_height.to_le_bytes());
  buf[8..12].copy_from_slice(&f.root_block_id.to_le_bytes());
  buf[12..16].copy_from_slice(&f.leaf_cnt.to_le_bytes());
  buf[16..24].copy_from_slice(&f.total_entries.to_le_bytes());
  buf[24..32].copy_from_slice(&f.checkpoint_lsn.to_le_bytes());
  buf[32..40].copy_from_slice(&f.max_version.to_le_bytes());
  buf[40..48].copy_from_slice(&f.idx_gen.to_le_bytes());
  buf[48..52].copy_from_slice(&f.ef_len.to_le_bytes());
  buf[52..56].copy_from_slice(&f.fence_len.to_le_bytes());
  let crc = footer_checksum(&buf);
  buf[56..60].copy_from_slice(&crc.to_le_bytes());
  buf
}

fn decode_footer(raw: &[u8], file_len: u64) -> ObjResult<IdxFooter> {
  if raw.len() != IDX_FOOTER_LEN {
    return Err(ObjErr::Corrupt {
      expected: IDX_FOOTER_LEN as u32,
      actual: raw.len() as u32,
    });
  }
  let mut buf = [0_u8; IDX_FOOTER_LEN];
  buf.copy_from_slice(raw);
  if buf[0..4] != IDX_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(IDX_MAGIC),
      actual: u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
    });
  }
  let version = u16::from_le_bytes([buf[4], buf[5]]);
  if version != IDX_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(IDX_VERSION),
      actual: u32::from(version),
    });
  }
  let u32_le = |s: &[u8]| u32::from_le_bytes(s.try_into().unwrap_or([0; 4]));
  let u64_le = |s: &[u8]| u64::from_le_bytes(s.try_into().unwrap_or([0; 8]));
  let want_crc = u32_le(&buf[56..60]);
  let got_crc = footer_checksum(&buf);
  if got_crc != want_crc {
    return Err(ObjErr::Corrupt {
      expected: want_crc,
      actual: got_crc,
    });
  }
  let ef_len = u32_le(&buf[48..52]);
  let fence_len = u32_le(&buf[52..56]);
  let tail_bytes = u64::from(ef_len)
    .saturating_add(u64::from(fence_len))
    .saturating_add(IDX_FOOTER_LEN as u64);
  if file_len < tail_bytes {
    return Err(ObjErr::Corrupt {
      expected: tail_bytes as u32,
      actual: file_len as u32,
    });
  }
  let fence_off = file_len - tail_bytes;
  Ok(IdxFooter {
    tree_height: u16::from_le_bytes([buf[6], buf[7]]),
    root_block_id: u32_le(&buf[8..12]),
    leaf_cnt: u32_le(&buf[12..16]),
    total_entries: u64_le(&buf[16..24]),
    checkpoint_lsn: u64_le(&buf[24..32]),
    max_version: u64_le(&buf[32..40]),
    idx_gen: u64_le(&buf[40..48]),
    ef_len,
    fence_off,
    fence_len,
  })
}

async fn read_index_tail(
  file: &File,
  footer: &IdxFooter,
) -> ObjResult<(EliasFano, Vec<(String, u64)>)> {
  let flen = footer.fence_len as usize;
  let elen = footer.ef_len as usize;
  let (res, raw) = file
    .read_exact_at(vec![0_u8; flen + elen], footer.fence_off)
    .await;
  res.map_err(map_io)?;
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
    (0, _) => return Err(ObjErr::Corrupt { expected: 1, actual: 0 }),
    (_, 0) => return Err(ObjErr::Corrupt { expected: footer.root_block_id.saturating_add(2), actual: 0 }),
    (_, _) => (footer.root_block_id as usize) + 2,
  };
  if offsets.len() != expected_len {
    return Err(ObjErr::Corrupt { expected: expected_len as u32, actual: offsets.len() as u32 });
  }
  Ok((offsets, fences))
}

struct AsyncSeqWriter {
  file: File,
  buf: Vec<u8>,
  file_off: u64,
}

impl AsyncSeqWriter {
  fn new(file: File) -> Self {
    Self {
      file,
      buf: Vec::with_capacity(WRITE_BUF_CAP),
      file_off: 0,
    }
  }

  async fn write_all(&mut self, mut src: &[u8]) -> ObjResult<()> {
    while !src.is_empty() {
      let avail = WRITE_BUF_CAP.saturating_sub(self.buf.len());
      if avail == 0 {
        self.flush_buf().await?;
        continue;
      }
      let take_len = src.len().min(avail);
      self.buf.extend_from_slice(&src[..take_len]);
      src = &src[take_len..];
      if self.buf.len() >= WRITE_BUF_CAP {
        self.flush_buf().await?;
      }
    }
    Ok(())
  }

  async fn flush_buf(&mut self) -> ObjResult<()> {
    if self.buf.is_empty() {
      return Ok(());
    }
    let chunk = take(&mut self.buf);
    let len = chunk.len() as u64;
    let off = self.file_off;
    let (res, _) = self.file.write_all_at(chunk, off).await;
    res.map_err(map_io)?;
    self.file_off = off.saturating_add(len);
    Ok(())
  }

  async fn finish(mut self, sync_policy: SyncPolicy) -> ObjResult<()> {
    self.flush_buf().await?;
    match sync_policy {
      SyncPolicy::Buffered => {}
      SyncPolicy::SyncData => self.file.sync_data().await.map_err(map_io)?,
      SyncPolicy::SyncAll => self.file.sync_all().await.map_err(map_io)?,
    }
    self.file.close().await.map_err(map_io)?;
    Ok(())
  }
}

async fn flush_leaf_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  key_builder: BlockBuilder,
  cols: &LeafColValues,
) -> ObjResult<()> {
  let key_bytes = key_builder.finish();
  let val_bytes = icode::encode(cols);
  let key_len = key_bytes.len() as u32;
  let mut payload = Vec::with_capacity(4 + key_bytes.len() + val_bytes.len());
  payload.extend_from_slice(&key_len.to_le_bytes());
  payload.extend_from_slice(&key_bytes);
  payload.extend_from_slice(&val_bytes);
  let csum = Checksum::crc32c(&payload).value;
  writer.write_all(&csum.to_le_bytes()).await?;
  writer.write_all(&payload).await?;
  *cur_off = cur_off
    .saturating_add(4)
    .saturating_add(payload.len() as u64);
  offsets.push(*cur_off);
  Ok(())
}

async fn flush_internal_block(
  writer: &mut AsyncSeqWriter,
  cur_off: &mut u64,
  offsets: &mut Vec<u64>,
  builder: BlockBuilder,
) -> ObjResult<()> {
  let body = builder.finish();
  let csum = Checksum::crc32c(&body).value;
  writer.write_all(&csum.to_le_bytes()).await?;
  writer.write_all(&body).await?;
  *cur_off = cur_off.saturating_add(4).saturating_add(body.len() as u64);
  offsets.push(*cur_off);
  Ok(())
}

/// On-disk persistent B+ tree index keeping footer, fence snapshot, `EliasFano` offsets, and an open read handle.
pub struct CatalogIndex {
  path: PathBuf,
  file: File,
  footer: IdxFooter,
  offsets: EliasFano,
  fences: Vec<(String, u64)>,
}

impl CatalogIndex {
  /// Opens an existing `catalog.idx`, reading only the 60-byte footer, fence snapshot, and `EliasFano` table.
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
    })
  }

  /// Reads only the 60-byte footer of `path` to check `idx_gen` without loading offsets.
  pub async fn peek_footer(path: &Path) -> ObjResult<Option<CheckpointMeta>> {
    let file = match open_opt().read(true).open(path).await {
      Ok(f) => f,
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          return Ok(None);
        }
        return Err(ObjErr::Io(Box::new(io)));
      }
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
    let raw_file = open_opt()
      .create(true)
      .write(true)
      .truncate(true)
      .open(&tmp_path)
      .await
      .map_err(map_io)?;
    let mut writer = AsyncSeqWriter::new(raw_file);

    let mut cur_off = 0_u64;
    let mut offsets: Vec<u64> = vec![0];
    let mut cur_level: Vec<(Vec<u8>, u32)> = Vec::new();
    let mut leaf_builder = BlockBuilder::new();
    let mut leaf_cols = LeafColValues::with_capacity(LEAF_MAX_ENTRIES);
    let mut leaf_first_key: Option<Vec<u8>> = None;
    let mut next_block_id = 0_u32;
    let mut total_entries = 0_u64;
    let mut prev_key: Option<Vec<u8>> = None;

    for (key, entry) in iter {
      let kb = key.as_bytes();
      if let Some(ref prev) = prev_key
        && kb <= prev.as_slice()
      {
        drop(writer);
        let _ = remove_file(&tmp_path).await;
        return Err(ObjErr::InvalidArg(
          "checkpoint keys must be strictly ascending".into(),
        ));
      }
      if leaf_first_key.is_none() {
        leaf_first_key = Some(kb.to_vec());
      }
      let row_idx = leaf_cols.vol_id.len() as u16;
      leaf_builder
        .push(kb, &row_idx.to_le_bytes())
        .map_err(|e| ObjErr::Backend(format!("prefix_block push failed: {e:?}").into()))?;
      leaf_cols.push(&entry);
      total_entries = total_entries.saturating_add(1);
      prev_key = Some(kb.to_vec());

      if leaf_cols.vol_id.len() >= LEAF_MAX_ENTRIES {
        flush_leaf_block(
          &mut writer,
          &mut cur_off,
          &mut offsets,
          leaf_builder,
          &leaf_cols,
        )
        .await?;
        if let Some(fk) = leaf_first_key.take() {
          cur_level.push((fk, next_block_id));
        }
        next_block_id = next_block_id.saturating_add(1);
        leaf_builder = BlockBuilder::new();
        leaf_cols = LeafColValues::with_capacity(LEAF_MAX_ENTRIES);
      }
    }

    if !leaf_cols.vol_id.is_empty() {
      flush_leaf_block(
        &mut writer,
        &mut cur_off,
        &mut offsets,
        leaf_builder,
        &leaf_cols,
      )
      .await?;
      if let Some(fk) = leaf_first_key.take() {
        cur_level.push((fk, next_block_id));
      }
      next_block_id = next_block_id.saturating_add(1);
    }

    let leaf_cnt = next_block_id;
    let mut tree_height: u16 = if leaf_cnt == 0 { 0 } else { 1 };
    let mut root_block_id = leaf_cnt.saturating_sub(1);

    // Build internal B+ tree levels bottom-up until a single root node remains.
    while cur_level.len() > 1 {
      let mut next_level: Vec<(Vec<u8>, u32)> = Vec::new();
      for chunk in cur_level.chunks(INTERNAL_MAX_ENTRIES) {
        let mut builder = BlockBuilder::new();
        for (fk, child_id) in chunk {
          builder
            .push(fk, &child_id.to_le_bytes())
            .map_err(|e| ObjErr::Backend(format!("internal push failed: {e:?}").into()))?;
        }
        flush_internal_block(&mut writer, &mut cur_off, &mut offsets, builder).await?;
        next_level.push((chunk[0].0.clone(), next_block_id));
        next_block_id = next_block_id.saturating_add(1);
      }
      tree_height = tree_height.saturating_add(1);
      root_block_id = next_block_id.saturating_sub(1);
      cur_level = next_level;
    }

    let fence_bytes = icode::encode(&fences);
    let fence_off = cur_off;
    writer.write_all(&fence_bytes).await?;

    let ef = EliasFano::from_sorted(&offsets)
      .map_err(|e| ObjErr::Backend(format!("eliasfano build failed: {e:?}").into()))?;
    let ef_bytes = ef.to_bytes();
    writer.write_all(&ef_bytes).await?;

    let footer = IdxFooter {
      tree_height,
      root_block_id,
      leaf_cnt,
      total_entries,
      checkpoint_lsn: meta.checkpoint_lsn,
      max_version: meta.max_version,
      idx_gen: meta.idx_gen,
      ef_len: ef_bytes.len() as u32,
      fence_off,
      fence_len: fence_bytes.len() as u32,
    };
    writer.write_all(&encode_footer(&footer)).await?;
    writer.finish(sync_policy).await?;

    rename(&tmp_path, &dst_path).await.map_err(map_io)?;
    if sync_policy == SyncPolicy::SyncAll {
      sync_dir(catalog_dir).await.map_err(map_io)?;
    }

    let file = open_opt()
      .read(true)
      .open(&dst_path)
      .await
      .map_err(map_io)?;
    Ok(Self {
      path: dst_path,
      file,
      footer,
      offsets: ef,
      fences: fences.to_vec(),
    })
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

  async fn read_block_raw(&self, block_id: u32) -> ObjResult<Vec<u8>> {
    let idx = block_id as usize;
    let start = self.offsets.get(idx).ok_or(ObjErr::Corrupt {
      expected: self.offsets.len() as u32,
      actual: block_id,
    })?;
    let end = self.offsets.get(idx + 1).ok_or(ObjErr::Corrupt {
      expected: self.offsets.len() as u32,
      actual: block_id + 1,
    })?;
    if end < start + 4 {
      return Err(ObjErr::Corrupt {
        expected: 4,
        actual: (end.saturating_sub(start)) as u32,
      });
    }
    let len = (end - start) as usize;
    let (res, buf) = self.file.read_exact_at(vec![0_u8; len], start).await;
    res.map_err(map_io)?;

    let want_crc = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    Checksum::new(ChecksumAlg::Crc32c, want_crc).verify(&buf[4..])?;
    Ok(buf[4..].to_vec())
  }

  /// Loads and CRC-verifies a single leaf block, updating `stats.tree_nodes_visited`.
  pub(crate) async fn load_leaf(
    &self,
    leaf_id: u32,
    stats: &mut CatalogScanStats,
  ) -> ObjResult<LoadedLeaf> {
    let payload = self.read_block_raw(leaf_id).await?;
    stats.tree_nodes_visited = stats.tree_nodes_visited.saturating_add(1);
    if payload.len() < 4 {
      return Err(ObjErr::Corrupt {
        expected: 4,
        actual: payload.len() as u32,
      });
    }
    let key_len = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    let val_start = 4_usize.checked_add(key_len).ok_or(ObjErr::Corrupt {
      expected: payload.len() as u32,
      actual: u32::MAX,
    })?;
    if val_start > payload.len() {
      return Err(ObjErr::Corrupt {
        expected: val_start as u32,
        actual: payload.len() as u32,
      });
    }
    let keys =
      Block::from_bytes(payload[4..val_start].to_vec().into_boxed_slice()).map_err(|_| {
        ObjErr::Corrupt {
          expected: key_len as u32,
          actual: 0,
        }
      })?;
    let cols: LeafColValues =
      icode::decode(&payload[val_start..]).map_err(|_| ObjErr::Corrupt {
        expected: (payload.len() - val_start) as u32,
        actual: 0,
      })?;
    Ok(LoadedLeaf {
      leaf_id,
      keys,
      cols,
    })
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
      let body = self.read_block_raw(cur_id).await?;
      stats.tree_nodes_visited = stats.tree_nodes_visited.saturating_add(1);
      let block = Block::from_bytes(body.into_boxed_slice()).map_err(|_| ObjErr::Corrupt {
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

  /// Point-looks up `key` in the B+ tree, touching exactly `tree_height` nodes.
  pub async fn get(
    &self,
    key: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<CatalogEntry>> {
    let Some(leaf_id) = self.seek_leaf_id(key, stats).await? else {
      return Ok(None);
    };
    let leaf = self.load_leaf(leaf_id, stats).await?;
    let Some(val) = leaf.keys.get(key) else {
      return Ok(None);
    };
    Ok(Some(leaf.entry_from_val(val)?))
  }
}
