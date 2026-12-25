//! Tiered immutable LSM catalog segments (`catalog.man` + `L0..Ln` `CatalogIndex` compaction).

use std::{
  cmp::Ordering,
  collections::{BTreeMap, BinaryHeap, VecDeque},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjResult};
use hio::fs::{open_opt, read as hio_read, remove_file, rename, sync_dir};
use icode::{Decode, Encode};

use crate::{
  catalog::{
    CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CatalogCheckpointStats, CatalogEntry, CatalogIndex,
    CatalogScanStats, CheckpointMeta, DeltaOp, format::CatalogSlot, index::SortedSegmentWriter,
  },
  cfg::SyncPolicy,
};

pub(crate) const CATALOG_MAN_FILE: &str = "catalog.man";
pub(crate) const CATALOG_MAN_TMP_FILE: &str = "catalog.man.tmp";

const MAN_MAGIC: [u8; 4] = *b"CMAN";
const MAN_VERSION: u16 = 1;
const MAN_HEAD_LEN: usize = 20;
const L0_MAX_SEGMENTS: usize = 4;
const L1_TARGET_BYTES: u64 = 2 * 1024 * 1024;
const LEVEL_SIZE_RATIO: u64 = 10;

#[derive(Debug, Clone, Encode, Decode)]
struct ManifestSegMeta {
  level: u8,
  seg_gen: u64,
  is_root_idx: bool,
}

#[derive(Debug, Clone, Default, Encode, Decode)]
struct ManifestBody {
  manifest_gen: u64,
  next_seg_gen: u64,
  checkpoint_lsn: u64,
  max_version: u64,
  live_entries: u64,
  segments: Vec<ManifestSegMeta>,
  fences: Vec<(String, u64)>,
}

#[derive(Clone)]
pub(crate) struct LsmSegment {
  pub(crate) level: u8,
  pub(crate) seg_gen: u64,
  pub(crate) is_root_idx: bool,
  pub(crate) idx: Rc<CatalogIndex>,
}

/// Tiered immutable LSM directory over `L0..Ln` [`CatalogIndex`] segments.
#[derive(Clone, Default)]
pub(crate) struct CatalogLsm {
  manifest_gen: u64,
  next_seg_gen: u64,
  checkpoint_lsn: u64,
  max_version: u64,
  live_entries: u64,
  segments: Vec<LsmSegment>,
  fences: Vec<(String, u64)>,
}

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

fn lsm_seg_file_name(seg_gen: u64, is_root_idx: bool) -> String {
  if is_root_idx {
    CATALOG_IDX_FILE.to_owned()
  } else {
    format!("lsm_{seg_gen:06}.idx")
  }
}

fn lsm_tmp_file_name(seg_gen: u64, is_root_idx: bool) -> String {
  if is_root_idx {
    CATALOG_IDX_TMP_FILE.to_owned()
  } else {
    format!("lsm_{seg_gen:06}.idx.tmp")
  }
}

fn level_budget_bytes(level: u8) -> u64 {
  let mut limit = L1_TARGET_BYTES;
  for _ in 1..level {
    limit = limit.saturating_mul(LEVEL_SIZE_RATIO);
  }
  limit
}

fn encode_manifest(body: &ManifestBody) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(body);
  let payload_len = u32::try_from(payload.len())
    .map_err(|_| ObjErr::Backend("catalog manifest exceeds u32".into()))?;
  let mut out = Vec::with_capacity(MAN_HEAD_LEN + payload.len() + 4);
  out.extend_from_slice(&MAN_MAGIC);
  out.extend_from_slice(&MAN_VERSION.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&body.manifest_gen.to_le_bytes());
  out.extend_from_slice(&payload_len.to_le_bytes());
  out.extend_from_slice(&payload);
  let crc = Checksum::crc32c(&out).value;
  out.extend_from_slice(&crc.to_le_bytes());
  Ok(out)
}

fn decode_manifest(raw: &[u8]) -> ObjResult<ManifestBody> {
  if raw.len() < MAN_HEAD_LEN + 4 {
    return Err(ObjErr::Corrupt {
      expected: (MAN_HEAD_LEN + 4) as u32,
      actual: raw.len() as u32,
    });
  }
  if raw[0..4] != MAN_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(MAN_MAGIC),
      actual: u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
    });
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != MAN_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(MAN_VERSION),
      actual: u32::from(ver),
    });
  }
  let payload_len = u32::from_le_bytes([raw[16], raw[17], raw[18], raw[19]]) as usize;
  let expected_len = MAN_HEAD_LEN
    .checked_add(payload_len)
    .and_then(|v| v.checked_add(4))
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: raw.len() as u32,
    })?;
  if raw.len() != expected_len {
    return Err(ObjErr::Corrupt {
      expected: expected_len.min(u32::MAX as usize) as u32,
      actual: raw.len().min(u32::MAX as usize) as u32,
    });
  }
  let crc_off = MAN_HEAD_LEN + payload_len;
  let want_crc = u32::from_le_bytes([
    raw[crc_off],
    raw[crc_off + 1],
    raw[crc_off + 2],
    raw[crc_off + 3],
  ]);
  Checksum::new(ChecksumAlg::Crc32c, want_crc).verify(&raw[..crc_off])?;
  let body: ManifestBody =
    icode::decode(&raw[MAN_HEAD_LEN..crc_off]).map_err(|_| ObjErr::Corrupt {
      expected: want_crc,
      actual: 0,
    })?;
  Ok(body)
}

async fn write_manifest_atomic(
  catalog_dir: &Path,
  body: &ManifestBody,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let encoded = encode_manifest(body)?;
  let tmp_path = catalog_dir.join(CATALOG_MAN_TMP_FILE);
  let dst_path = catalog_dir.join(CATALOG_MAN_FILE);
  let file = open_opt()
    .create(true)
    .write(true)
    .truncate(true)
    .open(&tmp_path)
    .await
    .map_err(map_io)?;
  let (w_res, _) = file.write_all_at(encoded, 0).await;
  if let Err(err) = w_res {
    let _ = file.close().await;
    let _ = remove_file(&tmp_path).await;
    return Err(map_io(err));
  }
  let sync_res = match sync_policy {
    SyncPolicy::Buffered => Ok(()),
    SyncPolicy::SyncData => file.sync_data().await,
    SyncPolicy::SyncAll => file.sync_all().await,
  };
  if let Err(err) = sync_res {
    let _ = file.close().await;
    let _ = remove_file(&tmp_path).await;
    return Err(map_io(err));
  }
  file.close().await.map_err(map_io)?;
  rename(&tmp_path, &dst_path).await.map_err(map_io)?;
  if sync_policy == SyncPolicy::SyncAll {
    sync_dir(catalog_dir).await.map_err(map_io)?;
  }
  Ok(())
}

struct LeafStreamReader {
  idx: Rc<CatalogIndex>,
  next_leaf_id: u32,
  buf: VecDeque<(Vec<u8>, CatalogSlot)>,
}

impl LeafStreamReader {
  fn new(idx: Rc<CatalogIndex>) -> Self {
    Self {
      idx,
      next_leaf_id: 0,
      buf: VecDeque::new(),
    }
  }

  async fn pop_next(&mut self) -> ObjResult<Option<(Vec<u8>, CatalogSlot)>> {
    while self.buf.is_empty() {
      if self.next_leaf_id >= self.idx.leaf_cnt() {
        return Ok(None);
      }
      let mut stats = CatalogScanStats::default();
      let leaf = self.idx.load_leaf(self.next_leaf_id, &mut stats).await?;
      self.next_leaf_id = self.next_leaf_id.saturating_add(1);
      let block = leaf.block_ref()?;
      let mut c = block.iter();
      while c.valid() {
        if let (Some(k), Some(v)) = (c.key(), c.val()) {
          let slot = leaf.slot_from_val(v, k.len())?;
          self.buf.push_back((k.to_vec(), slot));
        }
        if !c.advance() {
          break;
        }
      }
    }
    Ok(self.buf.pop_front())
  }
}

struct HeapItem {
  key: Vec<u8>,
  rank: usize,
  slot: CatalogSlot,
}

impl PartialEq for HeapItem {
  fn eq(&self, other: &Self) -> bool {
    self.rank == other.rank && self.key == other.key
  }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for HeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    // Min-heap by key ascending, then rank ascending (newest segment first).
    other
      .key
      .cmp(&self.key)
      .then_with(|| other.rank.cmp(&self.rank))
  }
}

struct CompactJob<'a> {
  inputs: Vec<Rc<CatalogIndex>>,
  drop_tombstones: bool,
  tmp_path: PathBuf,
  dst_path: PathBuf,
  fences: &'a [(String, u64)],
  meta: CheckpointMeta,
  sync_policy: SyncPolicy,
}

async fn compact_segments(job: CompactJob<'_>) -> ObjResult<(CatalogIndex, u64)> {
  let mut readers: Vec<LeafStreamReader> =
    job.inputs.into_iter().map(LeafStreamReader::new).collect();
  let mut heap = BinaryHeap::new();
  for (rank, reader) in readers.iter_mut().enumerate() {
    if let Some((key, slot)) = reader.pop_next().await? {
      heap.push(HeapItem { key, rank, slot });
    }
  }

  let mut writer = SortedSegmentWriter::create(job.tmp_path, job.dst_path).await?;
  let mut live_cnt = 0_u64;

  while let Some(top) = heap.pop() {
    let cur_key = top.key;
    let winner_slot = top.slot;
    if let Some((k, s)) = match readers[top.rank].pop_next().await {
      Ok(v) => v,
      Err(err) => {
        writer.abort().await;
        return Err(err);
      }
    } {
      heap.push(HeapItem {
        key: k,
        rank: top.rank,
        slot: s,
      });
    }

    // Drain any older segment duplicates for the exact same key.
    while heap.peek().is_some_and(|item| item.key == cur_key) {
      if let Some(dup) = heap.pop()
        && let Some((k, s)) = match readers[dup.rank].pop_next().await {
          Ok(v) => v,
          Err(err) => {
            writer.abort().await;
            return Err(err);
          }
        }
      {
        heap.push(HeapItem {
          key: k,
          rank: dup.rank,
          slot: s,
        });
      }
    }

    if job.drop_tombstones && matches!(winner_slot, CatalogSlot::Tombstone { .. }) {
      continue;
    }
    if matches!(winner_slot, CatalogSlot::Put(_)) {
      live_cnt = live_cnt.saturating_add(1);
    }
    if let Err(err) = writer.push(&cur_key, &winner_slot).await {
      writer.abort().await;
      return Err(err);
    }
  }

  let idx = writer.finish(job.fences, job.meta, job.sync_policy).await?;
  Ok((idx, live_cnt))
}

pub(crate) struct FlushReq<'a> {
  pub(crate) catalog_dir: &'a Path,
  pub(crate) overlay: &'a BTreeMap<String, DeltaOp>,
  pub(crate) fences: &'a [(String, u64)],
  pub(crate) checkpoint_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) sync_policy: SyncPolicy,
}

impl CatalogLsm {
  pub(crate) async fn peek_gen(catalog_dir: &Path) -> ObjResult<(u64, u64)> {
    let man_path = catalog_dir.join(CATALOG_MAN_FILE);
    let man_gen = match open_opt().read(true).open(&man_path).await {
      Ok(file) => {
        let stat = file.stat().await.map_err(map_io)?;
        if stat.size < (MAN_HEAD_LEN + 4) as u64 {
          let _ = file.close().await;
          return Err(ObjErr::Corrupt {
            expected: (MAN_HEAD_LEN + 4) as u32,
            actual: stat.size as u32,
          });
        }
        let (res, head) = file.read_exact_at(vec![0_u8; MAN_HEAD_LEN], 0).await;
        let close_res = file.close().await;
        res.map_err(map_io)?;
        close_res.map_err(map_io)?;
        if head[0..4] != MAN_MAGIC {
          return Err(ObjErr::Corrupt {
            expected: u32::from_le_bytes(MAN_MAGIC),
            actual: u32::from_le_bytes([head[0], head[1], head[2], head[3]]),
          });
        }
        u64::from_le_bytes([
          head[8], head[9], head[10], head[11], head[12], head[13], head[14], head[15],
        ])
      }
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          0
        } else {
          return Err(ObjErr::Io(Box::new(io)));
        }
      }
    };
    let idx_gen = CatalogIndex::peek_footer(&catalog_dir.join(CATALOG_IDX_FILE))
      .await?
      .map_or(0, |m| m.idx_gen);
    Ok((man_gen, idx_gen))
  }

  pub(crate) async fn open(catalog_dir: &Path) -> ObjResult<Self> {
    let man_path = catalog_dir.join(CATALOG_MAN_FILE);
    let idx_path = catalog_dir.join(CATALOG_IDX_FILE);
    let man_bytes = match hio_read(&man_path).await {
      Ok(b) => Some(b),
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          None
        } else {
          return Err(ObjErr::Io(Box::new(io)));
        }
      }
    };

    if let Some(raw) = man_bytes {
      let body = decode_manifest(&raw)?;
      let idx_meta = CatalogIndex::peek_footer(&idx_path).await?;
      let root_listed_gen = body
        .segments
        .iter()
        .find(|s| s.is_root_idx)
        .map(|s| s.seg_gen);
      if let Some(meta) = idx_meta
        && root_listed_gen != Some(meta.idx_gen)
        && meta.idx_gen >= body.next_seg_gen
      {
        let idx = CatalogIndex::open(idx_path).await?;
        let idx_rc = Rc::new(idx);
        let m = idx_rc.meta();
        let live = idx_rc.checkpoint_stats().entry_cnt;
        let fences = idx_rc.fences().to_vec();
        return Ok(Self {
          manifest_gen: m.idx_gen,
          next_seg_gen: m.idx_gen.saturating_add(1),
          checkpoint_lsn: m.checkpoint_lsn,
          max_version: m.max_version,
          live_entries: live,
          segments: vec![LsmSegment {
            level: 1,
            seg_gen: m.idx_gen,
            is_root_idx: true,
            idx: idx_rc,
          }],
          fences,
        });
      }

      let mut segments = Vec::with_capacity(body.segments.len());
      for s in &body.segments {
        let seg_path = catalog_dir.join(lsm_seg_file_name(s.seg_gen, s.is_root_idx));
        let idx = CatalogIndex::open(seg_path).await?;
        segments.push(LsmSegment {
          level: s.level,
          seg_gen: s.seg_gen,
          is_root_idx: s.is_root_idx,
          idx: Rc::new(idx),
        });
      }
      return Ok(Self {
        manifest_gen: body.manifest_gen,
        next_seg_gen: body.next_seg_gen,
        checkpoint_lsn: body.checkpoint_lsn,
        max_version: body.max_version,
        live_entries: body.live_entries,
        segments,
        fences: body.fences,
      });
    }

    if CatalogIndex::peek_footer(&idx_path).await?.is_some() {
      let idx = CatalogIndex::open(idx_path).await?;
      let idx_rc = Rc::new(idx);
      let m = idx_rc.meta();
      let live = idx_rc.checkpoint_stats().entry_cnt;
      let fences = idx_rc.fences().to_vec();
      return Ok(Self {
        manifest_gen: m.idx_gen,
        next_seg_gen: m.idx_gen.saturating_add(1),
        checkpoint_lsn: m.checkpoint_lsn,
        max_version: m.max_version,
        live_entries: live,
        segments: vec![LsmSegment {
          level: 1,
          seg_gen: m.idx_gen,
          is_root_idx: true,
          idx: idx_rc,
        }],
        fences,
      });
    }

    Ok(Self::default())
  }

  #[inline]
  pub(crate) fn gen_pair(&self) -> (u64, u64) {
    let root_gen = self
      .segments
      .iter()
      .find(|s| s.is_root_idx)
      .map_or(0, |s| s.idx.meta().idx_gen);
    (self.manifest_gen, root_gen)
  }

  #[inline]
  pub(crate) const fn checkpoint_lsn(&self) -> u64 {
    self.checkpoint_lsn
  }

  #[inline]
  pub(crate) const fn max_version(&self) -> u64 {
    self.max_version
  }

  #[inline]
  pub(crate) fn fences(&self) -> &[(String, u64)] {
    &self.fences
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.segments.is_empty()
  }

  pub(crate) fn indexes_newest_first(&self) -> Vec<Rc<CatalogIndex>> {
    self.segments.iter().map(|s| Rc::clone(&s.idx)).collect()
  }

  pub(crate) async fn get(
    &self,
    key: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<CatalogEntry>> {
    for seg in &self.segments {
      match seg.idx.get_slot(key, stats).await? {
        Some(CatalogSlot::Put(entry)) => return Ok(Some(entry)),
        Some(CatalogSlot::Tombstone { .. }) => return Ok(None),
        None => {}
      }
    }
    Ok(None)
  }

  /// Flushes `overlay` to a new immutable L0 segment (bounded O(|overlay|)) and runs
  /// leveled 10x streaming compaction when levels exceed their budget.
  pub(crate) async fn flush_and_compact(
    &self,
    req: FlushReq<'_>,
  ) -> ObjResult<(Self, CatalogCheckpointStats)> {
    let FlushReq {
      catalog_dir,
      overlay,
      fences,
      checkpoint_lsn,
      max_version,
      sync_policy,
    } = req;
    let mut next_seg_gen = self.next_seg_gen.max(1);
    let mut segments = self.segments.clone();
    let mut obsolete_paths: Vec<PathBuf> = Vec::new();
    let mut live_entries = self.live_entries;

    if !overlay.is_empty() || segments.is_empty() {
      let has_older = !segments.is_empty();
      let seg_gen = next_seg_gen;
      next_seg_gen = next_seg_gen.saturating_add(1);
      let is_root_idx = !has_older;
      let tmp_path = catalog_dir.join(lsm_tmp_file_name(seg_gen, is_root_idx));
      let dst_path = catalog_dir.join(lsm_seg_file_name(seg_gen, is_root_idx));
      let meta = CheckpointMeta {
        checkpoint_lsn,
        max_version,
        idx_gen: seg_gen,
      };
      let slots = overlay.iter().filter_map(|(k, op)| match *op {
        DeltaOp::Put(entry) => Some((k.clone(), CatalogSlot::Put(entry))),
        DeltaOp::Tombstone { lsn, epoch } => {
          has_older.then_some((k.clone(), CatalogSlot::Tombstone { lsn, epoch }))
        }
      });
      let idx =
        CatalogIndex::write_sorted_slots(tmp_path, dst_path, slots, fences, meta, sync_policy)
          .await?;
      if !has_older {
        live_entries = idx.checkpoint_stats().entry_cnt;
      }
      let new_level = if has_older { 0 } else { 1 };
      segments.insert(
        0,
        LsmSegment {
          level: new_level,
          seg_gen,
          is_root_idx,
          idx: Rc::new(idx),
        },
      );
    }

    // Compact L0 -> L1 when L0 reaches threshold.
    let l0_cnt = segments.iter().filter(|s| s.level == 0).count();
    if l0_cnt >= L0_MAX_SEGMENTS {
      let merge_segs: Vec<LsmSegment> = segments
        .iter()
        .filter(|s| s.level == 0 || s.level == 1)
        .cloned()
        .collect();
      let remaining: Vec<LsmSegment> = segments.into_iter().filter(|s| s.level > 1).collect();
      let is_bottom = remaining.is_empty();
      let seg_gen = next_seg_gen;
      next_seg_gen = next_seg_gen.saturating_add(1);
      let is_root_idx = is_bottom;
      let tmp_path = catalog_dir.join(lsm_tmp_file_name(seg_gen, is_root_idx));
      let dst_path = catalog_dir.join(lsm_seg_file_name(seg_gen, is_root_idx));
      let meta = CheckpointMeta {
        checkpoint_lsn,
        max_version,
        idx_gen: seg_gen,
      };
      let inputs: Vec<Rc<CatalogIndex>> = merge_segs.iter().map(|s| Rc::clone(&s.idx)).collect();
      let (compacted, live_cnt) = compact_segments(CompactJob {
        inputs,
        drop_tombstones: is_bottom,
        tmp_path,
        dst_path,
        fences,
        meta,
        sync_policy,
      })
      .await?;
      if is_bottom {
        live_entries = live_cnt;
      }
      for old in merge_segs {
        if !(is_root_idx && old.is_root_idx) {
          obsolete_paths.push(old.idx.path().to_path_buf());
        }
      }
      let mut merged_list = Vec::with_capacity(1 + remaining.len());
      merged_list.push(LsmSegment {
        level: 1,
        seg_gen,
        is_root_idx,
        idx: Rc::new(compacted),
      });
      merged_list.extend(remaining);
      segments = merged_list;
    }

    // Cascade leveled 10x compaction from L1 upward whenever Lk exceeds budget.
    let mut level = 1_u8;
    loop {
      let level_bytes: u64 = segments
        .iter()
        .filter(|s| s.level == level)
        .map(|s| s.idx.file_bytes())
        .sum();
      if level_bytes <= level_budget_bytes(level) {
        break;
      }
      let next_level = level.saturating_add(1);
      let merge_segs: Vec<LsmSegment> = segments
        .iter()
        .filter(|s| s.level == level || s.level == next_level)
        .cloned()
        .collect();
      if merge_segs.is_empty() {
        break;
      }
      let below: Vec<LsmSegment> = segments
        .iter()
        .filter(|s| s.level < level)
        .cloned()
        .collect();
      let above: Vec<LsmSegment> = segments
        .into_iter()
        .filter(|s| s.level > next_level)
        .collect();
      let is_bottom = above.is_empty();
      let seg_gen = next_seg_gen;
      next_seg_gen = next_seg_gen.saturating_add(1);
      let is_root_idx = is_bottom;
      let tmp_path = catalog_dir.join(lsm_tmp_file_name(seg_gen, is_root_idx));
      let dst_path = catalog_dir.join(lsm_seg_file_name(seg_gen, is_root_idx));
      let meta = CheckpointMeta {
        checkpoint_lsn,
        max_version,
        idx_gen: seg_gen,
      };
      let inputs: Vec<Rc<CatalogIndex>> = merge_segs.iter().map(|s| Rc::clone(&s.idx)).collect();
      let (compacted, live_cnt) = compact_segments(CompactJob {
        inputs,
        drop_tombstones: is_bottom,
        tmp_path,
        dst_path,
        fences,
        meta,
        sync_policy,
      })
      .await?;
      if is_bottom {
        live_entries = live_cnt;
      }
      for old in merge_segs {
        if !(is_root_idx && old.is_root_idx) {
          obsolete_paths.push(old.idx.path().to_path_buf());
        }
      }
      let mut rebuilt = below;
      rebuilt.push(LsmSegment {
        level: next_level,
        seg_gen,
        is_root_idx,
        idx: Rc::new(compacted),
      });
      rebuilt.extend(above);
      segments = rebuilt;
      level = next_level;
    }

    let manifest_gen = self.manifest_gen.saturating_add(1);
    let man_body = ManifestBody {
      manifest_gen,
      next_seg_gen,
      checkpoint_lsn,
      max_version,
      live_entries,
      segments: segments
        .iter()
        .map(|s| ManifestSegMeta {
          level: s.level,
          seg_gen: s.seg_gen,
          is_root_idx: s.is_root_idx,
        })
        .collect(),
      fences: fences.to_vec(),
    };
    write_manifest_atomic(catalog_dir, &man_body, sync_policy).await?;

    for old_path in obsolete_paths {
      let _ = remove_file(&old_path).await;
    }

    let stats = if let Some(first) = segments.first() {
      let mut st = first.idx.checkpoint_stats();
      if segments.len() == 1 {
        return Ok((
          Self {
            manifest_gen,
            next_seg_gen,
            checkpoint_lsn,
            max_version,
            live_entries,
            segments,
            fences: fences.to_vec(),
          },
          st,
        ));
      }
      st.entry_cnt = live_entries;
      st
    } else {
      CatalogCheckpointStats {
        entry_cnt: live_entries,
        leaf_cnt: 0,
        tree_height: 0,
        checkpoint_lsn,
      }
    };

    Ok((
      Self {
        manifest_gen,
        next_seg_gen,
        checkpoint_lsn,
        max_version,
        live_entries,
        segments,
        fences: fences.to_vec(),
      },
      stats,
    ))
  }
}
