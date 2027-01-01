//! Tiered immutable LSM catalog segments (`catalog.man` + `L0..Ln` `CatalogIndex` metadata).

use std::{
  cell::Cell,
  cmp::Ordering,
  collections::BTreeMap,
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use hio_fs::{OpenOpt, read as hio_read, read_dir, remove_file, rename, sync_dir};
use icode::{Decode, Encode};
use ihash::{HashMap, HashSet};

use crate::{
  catalog::{
    ActiveSegBoundary, CATALOG_IDX_FILE, CatalogCheckpointStats, CatalogEntry, CatalogIndex,
    CatalogScanStats, CheckpointMeta, DeltaOp, SegMetaEntry, SegTableRef,
    compact::{L1_TARGET_BYTES, plan_compaction},
    format::{CatalogSlot, decode_frame, encode_frame},
    seg_log::{load_seg_table, parse_seg_table_gen},
  },
  cfg::SyncPolicy,
};

pub(crate) const CATALOG_MAN_FILE: &str = "catalog.man";
const CATALOG_MAN_TMP_FILE: &str = "catalog.man.tmp";

const MAN_MAGIC: [u8; 4] = *b"CMAN";
const MAN_VERSION: u16 = 3;

#[derive(Debug, Clone, Encode, Decode)]
struct ManifestSegMeta {
  level: u8,
  seg_gen: u64,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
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
  seg_snap_gen: u64,
  seg_log_len: u64,
  seg_log_crc: u32,
  #[icode(default)]
  pub active_boundary: Option<ActiveSegBoundary>,
  #[icode(default)]
  pub seg_tombstones: Vec<(u64, u64)>,
}

#[derive(Clone)]
pub(crate) struct LsmSegment {
  pub(crate) level: u8,
  pub(crate) seg_gen: u64,
  pub(crate) min_key: Vec<u8>,
  pub(crate) max_key: Vec<u8>,
  pub(crate) tombstone_cnt: u64,
  pub(crate) idx: Rc<CatalogIndex>,
}

impl LsmSegment {
  #[inline]
  pub(crate) fn live_entries(&self) -> u64 {
    self
      .idx
      .checkpoint_stats()
      .entry_cnt
      .saturating_sub(self.tombstone_cnt)
  }
  #[inline]
  pub(crate) fn has_unbounded_keys(&self) -> bool {
    self.min_key.is_empty() && self.max_key.is_empty()
  }

  #[inline]
  pub(crate) fn contains_key(&self, key: &[u8]) -> bool {
    if self.level == 0 {
      return true;
    }
    if self.idx.leaf_cnt() == 0 {
      return false;
    }
    self.has_unbounded_keys() || (key >= self.min_key.as_slice() && key <= self.max_key.as_slice())
  }

  #[inline]
  pub(crate) fn overlaps_range(&self, start: &[u8], upper_excl: Option<&[u8]>) -> bool {
    if self.level == 0 {
      return true;
    }
    if self.idx.leaf_cnt() == 0 {
      return false;
    }
    if self.has_unbounded_keys() {
      return true;
    }
    if self.max_key.as_slice() < start {
      return false;
    }
    if let Some(ub) = upper_excl
      && self.min_key.as_slice() >= ub
    {
      return false;
    }
    true
  }
}

/// Tiered immutable LSM directory over `L0..Ln` [`CatalogIndex`] segments.
#[derive(Clone, Default)]
pub(crate) struct CatalogLsm {
  manifest_gen: u64,
  next_seg_gen: u64,
  checkpoint_lsn: u64,
  max_version: u64,
  live_entries: u64,
  segments: Rc<Vec<LsmSegment>>,
  fences: Rc<Vec<(String, u64)>>,
  active_boundary: Option<ActiveSegBoundary>,
  seg_snap_gen: u64,
  seg_log_len: u64,
  seg_log_crc: u32,
}

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

#[inline]
pub(crate) fn seg_file_name(seg_gen: u64) -> String {
  format!("lsm_{seg_gen:06}.idx")
}

#[inline]
fn parse_lsm_seg_name(name: &str) -> Option<u64> {
  name
    .strip_prefix("lsm_")?
    .strip_suffix(".idx")?
    .parse::<u64>()
    .ok()
}

#[inline]
fn parse_lsm_tmp_name(name: &str) -> Option<u64> {
  let inner = name.strip_prefix("lsm_")?.strip_suffix(".idx.tmp")?;
  inner.split('.').next()?.parse::<u64>().ok()
}

#[inline]
fn is_staged_compact_tmp_name(name: &str) -> bool {
  let Some(inner) = name
    .strip_prefix("lsm_")
    .and_then(|s| s.strip_suffix(".idx.tmp"))
  else {
    return false;
  };
  let Some((gen_part, tag)) = inner.split_once('.') else {
    return false;
  };
  let Some((pid_part, seq_part)) = tag.strip_prefix('c').and_then(|t| t.split_once('_')) else {
    return false;
  };
  gen_part.parse::<u64>().is_ok()
    && pid_part.parse::<u32>().is_ok()
    && seq_part.parse::<u64>().is_ok()
}

#[inline]
pub(crate) fn seg_tmp_file_name(seg_gen: u64) -> String {
  format!("lsm_{seg_gen:06}.idx.tmp")
}

#[inline]
pub(crate) fn seg_staged_tmp_file_name(seg_gen: u64, pid: u32, seq: u64) -> String {
  format!("lsm_{seg_gen:06}.c{pid}_{seq}.idx.tmp")
}

fn sort_lsm_segments(segments: &mut [LsmSegment]) {
  segments.sort_by(|a, b| match a.level.cmp(&b.level) {
    Ordering::Equal if a.level == 0 => b.seg_gen.cmp(&a.seg_gen),
    Ordering::Equal => match a.min_key.cmp(&b.min_key) {
      Ordering::Equal => b.seg_gen.cmp(&a.seg_gen),
      other => other,
    },
    other => other,
  });
}

fn encode_manifest(body: &ManifestBody) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(body);
  encode_frame(MAN_MAGIC, MAN_VERSION, &payload)
}

fn decode_manifest(raw: &[u8]) -> ObjResult<ManifestBody> {
  let payload = decode_frame(raw, MAN_MAGIC, MAN_VERSION)?;
  icode::decode(payload).map_err(|_| ObjErr::Corrupt {
    expected: u32::from(MAN_VERSION),
    actual: 0,
  })
}

async fn write_manifest_atomic(
  catalog_dir: &Path,
  body: &ManifestBody,
  sync_policy: SyncPolicy,
  committed: Option<&Cell<bool>>,
) -> ObjResult<()> {
  let encoded = encode_manifest(body)?;
  let tmp_path = catalog_dir.join(CATALOG_MAN_TMP_FILE);
  let dst_path = catalog_dir.join(CATALOG_MAN_FILE);
  let driver = hio::current_driver();
  let file = OpenOpt::new(Rc::clone(&driver))
    .write(true)
    .create(true)
    .truncate(true)
    .open(&tmp_path)
    .await
    .map_err(map_io)?;
  let (write_res, _) = file.write_all_at(encoded, 0).await;
  if let Err(err) = write_res {
    let _ = file.close().await;
    let _ = remove_file(&*driver, &tmp_path).await;
    return Err(map_io(err));
  }
  let sync_res = match sync_policy {
    SyncPolicy::Buffered => Ok(()),
    SyncPolicy::SyncData => file.sync_data().await,
    SyncPolicy::SyncAll => file.sync_all().await,
  };
  if let Err(err) = sync_res {
    let _ = file.close().await;
    let _ = remove_file(&*driver, &tmp_path).await;
    return Err(map_io(err));
  }
  if let Err(err) = file.close().await {
    let _ = remove_file(&*driver, &tmp_path).await;
    return Err(map_io(err));
  }
  // Flip before rename so a cancellation during rename cannot make drop guards
  // roll back dirty segment tracking or unlink newly written snapshot files.
  if let Some(flag) = committed {
    flag.set(true);
  }
  if let Err(err) = rename(&*driver, &tmp_path, &dst_path).await {
    if let Some(flag) = committed {
      flag.set(false);
    }
    let _ = remove_file(&*driver, &tmp_path).await;
    return Err(map_io(err));
  }
  // Manifest is already switched via rename; subsequent dir sync failure is best-effort.
  if sync_policy != SyncPolicy::Buffered {
    let _ = sync_dir(&*driver, catalog_dir).await;
  }
  Ok(())
}

pub(crate) struct FlushReq<'a> {
  pub(crate) catalog_dir: &'a Path,
  pub(crate) overlay: &'a BTreeMap<String, DeltaOp>,
  pub(crate) fences: &'a [(String, u64)],
  pub(crate) checkpoint_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) sync_policy: SyncPolicy,
}

pub(crate) struct FlushSegReq<'a> {
  pub(crate) base: FlushReq<'a>,
  pub(crate) active_boundary: Option<Option<ActiveSegBoundary>>,
  pub(crate) seg_ref: Option<SegTableRef>,
  pub(crate) committed: Option<&'a Cell<bool>>,
}

impl<'a> FlushReq<'a> {
  #[must_use]
  pub(crate) fn with_active_boundary(
    self,
    active_boundary: Option<ActiveSegBoundary>,
  ) -> FlushSegReq<'a> {
    FlushSegReq {
      base: self,
      active_boundary: Some(active_boundary),
      seg_ref: None,
      committed: None,
    }
  }
}

impl<'a> FlushSegReq<'a> {
  #[must_use]
  pub(crate) fn with_seg_ref(mut self, seg_ref: SegTableRef) -> Self {
    self.seg_ref = Some(seg_ref);
    self
  }

  #[must_use]
  pub(crate) fn with_committed(mut self, committed: &'a Cell<bool>) -> Self {
    self.committed = Some(committed);
    self
  }
}

pub(crate) struct ApplyCompactionReq<'a> {
  pub(crate) catalog_dir: &'a Path,
  pub(crate) input_gens: &'a [u64],
  pub(crate) outputs: Vec<LsmSegment>,
  pub(crate) next_seg_gen: u64,
  pub(crate) sync_policy: SyncPolicy,
  pub(crate) committed: &'a Cell<bool>,
}

struct ManifestMeta<'a> {
  checkpoint_lsn: u64,
  max_version: u64,
  fences: &'a [(String, u64)],
  active_boundary: Option<ActiveSegBoundary>,
  seg_ref: SegTableRef,
}

impl CatalogLsm {
  // A checkpoint may have emptied the WAL. Its immutable index files must
  // survive loss of the manifest until an operator restores the catalog.
  pub(crate) async fn check_unmanifested(catalog_dir: &Path) -> ObjResult<()> {
    let entries = read_dir(&*hio::current_driver(), catalog_dir)
      .await
      .map_err(map_io)?;
    if entries.iter().any(|entry| {
      !entry.is_dir
        && (entry.name_str().and_then(parse_lsm_seg_name).is_some()
          || entry.name_str() == Some(CATALOG_IDX_FILE))
    }) {
      return Err(ObjErr::Backend(
        "catalog missing manifest for index segments; restore before mount".into(),
      ));
    }
    Ok(())
  }

  async fn read_manifest(catalog_dir: &Path) -> ObjResult<Option<ManifestBody>> {
    match hio_read(&hio::current_driver(), &catalog_dir.join(CATALOG_MAN_FILE)).await {
      Ok(raw) => decode_manifest(&raw).map(Some),
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() != ErrorKind::NotFound {
          return Err(ObjErr::Io(Box::new(io)));
        }
        // A shared reader may still have the original empty generation
        // even after another handle published and truncated its first WAL.
        Self::check_unmanifested(catalog_dir).await?;
        Ok(None)
      }
    }
  }

  pub(crate) async fn peek_gen(catalog_dir: &Path) -> ObjResult<u64> {
    if let Some(body) = Self::read_manifest(catalog_dir).await? {
      return Ok(body.manifest_gen);
    }
    Ok(0)
  }

  pub(crate) async fn open(catalog_dir: &Path) -> ObjResult<Self> {
    if let Some(body) = Self::read_manifest(catalog_dir).await? {
      let tomb_map: HashMap<u64, u64> = body.seg_tombstones.iter().copied().collect();
      let mut segments = Vec::with_capacity(body.segments.len());
      for s in &body.segments {
        let seg_path = catalog_dir.join(seg_file_name(s.seg_gen));
        let idx = CatalogIndex::open(seg_path).await?;
        let tombstone_cnt = tomb_map.get(&s.seg_gen).copied().unwrap_or(0);
        segments.push(LsmSegment {
          level: s.level,
          seg_gen: s.seg_gen,
          min_key: s.min_key.clone(),
          max_key: s.max_key.clone(),
          tombstone_cnt,
          idx: Rc::new(idx),
        });
      }
      sort_lsm_segments(&mut segments);
      return Ok(Self {
        manifest_gen: body.manifest_gen,
        next_seg_gen: body.next_seg_gen,
        checkpoint_lsn: body.checkpoint_lsn,
        max_version: body.max_version,
        live_entries: body.live_entries,
        segments: Rc::new(segments),
        fences: Rc::new(body.fences),
        active_boundary: body.active_boundary,
        seg_snap_gen: body.seg_snap_gen,
        seg_log_len: body.seg_log_len,
        seg_log_crc: body.seg_log_crc,
      });
    }

    Ok(Self::default())
  }

  #[inline]
  pub(crate) const fn manifest_gen(&self) -> u64 {
    self.manifest_gen
  }

  #[inline]
  pub(crate) const fn next_seg_gen(&self) -> u64 {
    self.next_seg_gen
  }

  #[inline]
  pub(crate) fn sync_min_next_seg_gen(&mut self, min_next: u64) {
    self.next_seg_gen = self.next_seg_gen.max(min_next);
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
  pub(crate) const fn active_boundary(&self) -> Option<ActiveSegBoundary> {
    self.active_boundary
  }

  #[inline]
  pub(crate) const fn seg_snap_gen(&self) -> u64 {
    self.seg_snap_gen
  }

  #[inline]
  pub(crate) const fn seg_table_ref(&self) -> SegTableRef {
    SegTableRef {
      snap_gen: self.seg_snap_gen,
      log_len: self.seg_log_len,
      log_crc: self.seg_log_crc,
    }
  }

  pub(crate) async fn load_seg_table(&self, catalog_dir: &Path) -> ObjResult<Vec<SegMetaEntry>> {
    load_seg_table(catalog_dir, self.seg_table_ref()).await
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.segments.is_empty()
  }

  #[inline]
  pub(crate) fn contains_seg_gen(&self, seg_gen: u64) -> bool {
    self.segments.iter().any(|seg| seg.seg_gen == seg_gen)
  }

  #[inline]
  pub(crate) fn needs_compaction(&self) -> bool {
    plan_compaction(&self.segments, L1_TARGET_BYTES).is_some()
  }

  #[inline]
  pub(crate) fn segments_newest_first(&self) -> Rc<Vec<LsmSegment>> {
    Rc::clone(&self.segments)
  }

  pub(crate) async fn get(
    &self,
    key: &[u8],
    stats: &mut CatalogScanStats,
  ) -> ObjResult<Option<CatalogEntry>> {
    for seg in self.segments.iter() {
      if !seg.contains_key(key) {
        continue;
      }
      match seg.idx.get_slot(key, stats).await? {
        Some(CatalogSlot::Put(entry)) => return Ok(Some(entry)),
        Some(CatalogSlot::Tombstone { .. }) => return Ok(None),
        None => {}
      }
    }
    Ok(None)
  }

  fn build_manifest_body(
    &self,
    manifest_gen: u64,
    next_seg_gen: u64,
    live_entries: u64,
    segments: &[LsmSegment],
    meta: ManifestMeta<'_>,
  ) -> ManifestBody {
    let ManifestMeta {
      checkpoint_lsn,
      max_version,
      fences,
      active_boundary,
      seg_ref,
    } = meta;
    ManifestBody {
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
          min_key: s.min_key.clone(),
          max_key: s.max_key.clone(),
        })
        .collect(),
      fences: fences.to_vec(),
      active_boundary,
      seg_snap_gen: seg_ref.snap_gen,
      seg_log_len: seg_ref.log_len,
      seg_log_crc: seg_ref.log_crc,
      seg_tombstones: segments
        .iter()
        .filter(|s| s.tombstone_cnt > 0)
        .map(|s| (s.seg_gen, s.tombstone_cnt))
        .collect(),
    }
  }

  /// Flushes `overlay` as a single L0 segment (or L1 on empty catalog) without foreground compaction.
  pub(crate) async fn flush_l0_with_seg(
    &self,
    req: FlushSegReq<'_>,
    min_next_seg_gen: u64,
  ) -> ObjResult<(Self, CatalogCheckpointStats)> {
    let FlushSegReq {
      base:
        FlushReq {
          catalog_dir,
          overlay,
          fences,
          checkpoint_lsn,
          max_version,
          sync_policy,
        },
      active_boundary: next_boundary,
      seg_ref: next_seg_ref,
      committed,
    } = req;
    let active_boundary = next_boundary.unwrap_or(self.active_boundary);
    let next_seg_ref = next_seg_ref.unwrap_or_else(|| self.seg_table_ref());
    let mut next_seg_gen = self.next_seg_gen.max(min_next_seg_gen).max(1);
    let mut segments = self.segments.as_ref().clone();
    let mut live_entries = self.live_entries;
    let mut exact_live_known = false;

    if !overlay.is_empty() || segments.is_empty() {
      let has_older = !segments.is_empty();
      let seg_gen = next_seg_gen;
      next_seg_gen = next_seg_gen.saturating_add(1);
      let tmp_path = catalog_dir.join(seg_tmp_file_name(seg_gen));
      let dst_path = catalog_dir.join(seg_file_name(seg_gen));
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
      let (idx, bounds) =
        CatalogIndex::write_sorted_slots(tmp_path, dst_path, slots, fences, meta, sync_policy)
          .await?;
      let (min_key, max_key) = bounds.unwrap_or_default();
      if !has_older {
        live_entries = idx.checkpoint_stats().entry_cnt;
        exact_live_known = true;
      }
      let tombstone_cnt = idx.tombstone_cnt();
      let new_level = if has_older { 0 } else { 1 };
      segments.insert(
        0,
        LsmSegment {
          level: new_level,
          seg_gen,
          min_key,
          max_key,
          tombstone_cnt,
          idx: Rc::new(idx),
        },
      );
      sort_lsm_segments(&mut segments);
    }

    let manifest_gen = self.manifest_gen.saturating_add(1);
    let man_body = self.build_manifest_body(
      manifest_gen,
      next_seg_gen,
      live_entries,
      &segments,
      ManifestMeta {
        checkpoint_lsn,
        max_version,
        fences,
        active_boundary,
        seg_ref: next_seg_ref,
      },
    );
    write_manifest_atomic(catalog_dir, &man_body, sync_policy, committed).await?;

    let stats = if let Some(first) = segments.first() {
      let mut st = first.idx.checkpoint_stats();
      if segments.len() > 1 && exact_live_known {
        st.entry_cnt = live_entries;
      }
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
        segments: Rc::new(segments),
        fences: Rc::new(fences.to_vec()),
        active_boundary,
        seg_snap_gen: next_seg_ref.snap_gen,
        seg_log_len: next_seg_ref.log_len,
        seg_log_crc: next_seg_ref.log_crc,
      },
      stats,
    ))
  }

  /// Atomically replaces `input_gens` with `outputs` while preserving latest manifest state and new L0s.
  ///
  /// Returns `Ok(None)` if any input generation is no longer present in this manifest.
  /// Returns all replaced input `(seg_gen, path)` pairs for caller best-effort cleanup after pin release.
  pub(crate) async fn apply_compaction_result(
    &self,
    req: ApplyCompactionReq<'_>,
  ) -> ObjResult<Option<(Self, Vec<(u64, PathBuf)>)>> {
    if !req
      .input_gens
      .iter()
      .all(|seg_gen| self.contains_seg_gen(*seg_gen))
    {
      return Ok(None);
    }
    let input_set: HashSet<u64> = req.input_gens.iter().copied().collect();
    let mut new_segments: Vec<LsmSegment> = Vec::with_capacity(
      self
        .segments
        .len()
        .saturating_sub(input_set.len())
        .saturating_add(req.outputs.len()),
    );
    let mut obsolete: Vec<(u64, PathBuf)> = Vec::new();

    for seg in self.segments.iter() {
      if input_set.contains(&seg.seg_gen) {
        obsolete.push((seg.seg_gen, seg.idx.path().to_path_buf()));
      } else {
        new_segments.push(seg.clone());
      }
    }
    new_segments.extend(req.outputs);
    sort_lsm_segments(&mut new_segments);

    let live_entries = match new_segments.as_slice() {
      [] => 0,
      [only] => only.idx.checkpoint_stats().entry_cnt,
      _ => self.live_entries,
    };
    let manifest_gen = self.manifest_gen.saturating_add(1);
    let next_seg_gen = self.next_seg_gen.max(req.next_seg_gen);
    let seg_ref = self.seg_table_ref();
    let man_body = self.build_manifest_body(
      manifest_gen,
      next_seg_gen,
      live_entries,
      &new_segments,
      ManifestMeta {
        checkpoint_lsn: self.checkpoint_lsn,
        max_version: self.max_version,
        fences: &self.fences,
        active_boundary: self.active_boundary,
        seg_ref,
      },
    );
    write_manifest_atomic(
      req.catalog_dir,
      &man_body,
      req.sync_policy,
      Some(req.committed),
    )
    .await?;

    Ok(Some((
      Self {
        manifest_gen,
        next_seg_gen,
        checkpoint_lsn: self.checkpoint_lsn,
        max_version: self.max_version,
        live_entries,
        segments: Rc::new(new_segments),
        fences: Rc::clone(&self.fences),
        active_boundary: self.active_boundary,
        seg_snap_gen: self.seg_snap_gen,
        seg_log_len: self.seg_log_len,
        seg_log_crc: self.seg_log_crc,
      },
      obsolete,
    )))
  }
}

/// Removes stale `.tmp` artifacts (and orphaned `lsm_*.idx`/`seg_table.*` files when solo) under `catalog.lock`.
///
/// Any `lsm_<gen>.idx` or `lsm_<gen>.idx.tmp` whose generation is in `pinned_seg_gens` is preserved.
pub(crate) async fn clean_catalog_leftovers(
  catalog_dir: &Path,
  lsm: &CatalogLsm,
  pinned_seg_gens: &HashSet<u64>,
  remove_orphan_lsm: bool,
) -> ObjResult<()> {
  let entries = read_dir(&*hio::current_driver(), catalog_dir)
    .await
    .map_err(map_io)?;
  let keep_seg_snap = lsm.seg_snap_gen();
  for entry in entries {
    if entry.is_dir {
      continue;
    }
    let Some(name) = entry.name_str() else {
      continue;
    };
    let is_pinned_tmp = parse_lsm_tmp_name(name).is_some_and(|g| pinned_seg_gens.contains(&g));
    // In shared mode another live handle may be writing a staged compaction temp file unlocked.
    let preserve_shared_compact_tmp = !remove_orphan_lsm && is_staged_compact_tmp_name(name);
    let is_orphan_idx = remove_orphan_lsm
      && parse_lsm_seg_name(name).is_some_and(|seg_gen| {
        !lsm.contains_seg_gen(seg_gen) && !pinned_seg_gens.contains(&seg_gen)
      });
    let is_orphan_seg_tab = remove_orphan_lsm
      && parse_seg_table_gen(name).is_some_and(|snap_gen| snap_gen != keep_seg_snap);
    let should_remove = (name.ends_with(".tmp") && !is_pinned_tmp && !preserve_shared_compact_tmp)
      || is_orphan_idx
      || is_orphan_seg_tab;
    if !should_remove {
      continue;
    }
    match remove_file(&*hio::current_driver(), &catalog_dir.join(name)).await {
      Ok(()) => {}
      Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
      Err(err) => return Err(map_io(err)),
    }
  }
  Ok(())
}
