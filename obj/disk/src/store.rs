//! Unified segment-append `DiskObjStore` engine on `VolStore` (`RawBlockVol`, `DirSegVol`, `MemVolStore`).

use std::{
  cell::{Cell, RefCell},
  fs::File as StdFile,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::Path,
  rc::Rc,
};

use anydb_spi_obj::{
  Checksum, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjResult, PutCond, PutMatch, VolStore,
};
use anydb_spi_type::Epoch;
use hio_fs::create_dir_all;
use hio_sync::Mutex;
use ihash::{HashMap, HashSet};
use tier_codec::LocalTierCodec;

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_LOCK_FILE, CATALOG_MAN_FILE, CATALOG_WAL_FILE, CatalogEntry,
    CatalogScanStats, CommitOp, DeltaOp, SegLifecycleState, WalWriter, clean_catalog_leftovers,
  },
  catalog_sync::{
    CatalogState, OpenTailCtx, collect_active_seg_entries, load_catalog_state,
    recover_active_segment_on_open,
  },
  cfg::{
    CatalogHandleLease, DiskCfg, SyncGroup, SyncPolicy, acquire_cached_lock_file, open_lock_file,
  },
  format::DEFAULT_BLOCK_BYTE,
  seal::{SEAL_RESERVE_BYTES, SealParams},
  seg_io::{
    DEFAULT_SEG_BYTES, SEGMENT_HEADER_LEN, TailPageBuf, map_vol_err, open_fresh_segment_with_gen,
    usable_seg_count, write_seal_to_segment,
  },
  seg_pin::SegPinTable,
  seg_proto::{SealMetaExt, Superblock},
  seg_reclaim::{
    ReclaimBudget, free_segment_count, reclaim_segments_locked, select_free_segment_locked,
  },
  stream::StreamReadStats,
  stream_write::clean_stream_stage_leftovers,
  vol::{AlignedVolStore, VolBackend},
  vol_bind::{
    BindIdentity, InspectedVolKeys, inspect_dir_keys_readonly as inspect_dir_readonly,
    load_or_format_bound_superblock, load_or_format_bound_superblock_aligned, preflight_mount,
    preflight_mount_aligned,
  },
};

mod compact;
mod obj_store;
mod pin;
mod publish;
mod wal_acct;

pub(crate) use self::publish::PublishFrameReq;
use self::{
  compact::BgCompactState,
  pin::{BgReclaimState, bg_reclaim_high_water},
};

const SCRATCH_RETAIN_BYTES: usize = 1024 * 1024;
pub(crate) const AUTO_CHECKPOINT_OVERLAY_ENTRIES: usize = 4096;
pub(crate) const AUTO_CHECKPOINT_WAL_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct VolRuntimeMeta {
  pub(crate) sb: Superblock,
  pub(crate) active_seg_id: u64,
  pub(crate) active_seg_off: u64,
  pub(crate) next_seg_id: u64,
  pub(crate) seg_bytes: u64,
}

/// Per-core local block object store backed by immutable packed segments over `VolStore`.
pub struct DiskObjStore<V: VolStore = VolBackend> {
  pub(crate) cfg: DiskCfg,
  pub(crate) vol: V,
  pub(crate) pin_table: SegPinTable,
  pub(crate) bg_reclaim: Rc<BgReclaimState>,
  pub(crate) bg_compact: Rc<BgCompactState>,
  formatted_here: bool,
  pub(crate) fence_cache: RefCell<HashMap<String, Epoch>>,
  pub(crate) catalog_gate: Mutex<()>,
  pub(crate) reload_gate: Mutex<()>,
  pub(crate) reclaim_epoch: Cell<u64>,
  pub(crate) catalog: RefCell<CatalogState>,
  pub(crate) wal_writer: Mutex<WalWriter>,
  pub(crate) vol_meta: RefCell<VolRuntimeMeta>,
  pub(crate) tail_page: RefCell<Option<TailPageBuf>>,
  pub(crate) write_scratch: RefCell<Vec<u8>>,
  pub(crate) read_scratch: RefCell<Vec<u8>>,
  pub(crate) comp_scratch: RefCell<Vec<u8>>,
  pub(crate) codec: RefCell<LocalTierCodec>,
  pub(crate) stream_stats: Cell<StreamReadStats>,
  pub(crate) stage_bytes: Cell<u64>,
  pub(crate) stage_seq: Cell<u64>,
  pub(crate) lock_file: StdFile,
  pub(crate) handle_lease: CatalogHandleLease,
  pub(crate) lock_acquire_cnt: Cell<u64>,
  pub(crate) probe_cnt: Cell<u64>,
  pub(crate) sync_group: SyncGroup,
  pub(crate) witness_publish_cnt: Cell<u64>,
  pub(crate) last_wal_sync_ns: Cell<u64>,
}

#[inline]
pub(crate) fn restore_scratch(slot: &RefCell<Vec<u8>>, buf: Vec<u8>) {
  if buf.capacity() <= SCRATCH_RETAIN_BYTES {
    *slot.borrow_mut() = buf;
  }
}

pub(crate) fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == StdErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

impl<V: VolStore> DiskObjStore<V> {
  /// Opens a segment-append store over an explicit [`VolStore`] using `DEFAULT_SEG_BYTES`.
  pub async fn open_with_vol(cfg: DiskCfg, vol: V) -> ObjResult<Self> {
    Self::open_with_vol_and_seg(cfg, vol, DEFAULT_SEG_BYTES).await
  }

  /// Opens a segment-append store over an explicit [`VolStore`] and uniform segment size.
  pub async fn open_with_vol_and_seg(cfg: DiskCfg, vol: V, seg_bytes: u64) -> ObjResult<Self> {
    Self::open_with_vol_and_seg_inner(cfg, vol, BindIdentity::new(seg_bytes, None, None)).await
  }

  /// Opens a segment-append store over an explicit [`VolStore`] bound to `cluster_uuid`.
  pub async fn open_with_cluster_vol(
    cfg: DiskCfg,
    vol: V,
    seg_bytes: u64,
    cluster_uuid: [u8; 16],
  ) -> ObjResult<Self> {
    Self::open_with_vol_and_seg_inner(
      cfg,
      vol,
      BindIdentity::new(seg_bytes, None, Some(cluster_uuid)),
    )
    .await
  }

  pub(crate) async fn open_with_vol_and_seg_inner(
    mut cfg: DiskCfg,
    vol: V,
    mut ident: BindIdentity,
  ) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    preflight_mount(&catalog_dir, &vol, &mut ident).await?;
    create_dir_all(&*hio::current_driver(), &catalog_dir)
      .await
      .map_err(map_io)?;

    let lock_path = catalog_dir.join(CATALOG_LOCK_FILE);
    let lock_file = open_lock_file(&lock_path, map_io).await?;
    let guard = acquire_cached_lock_file(&lock_file, map_io).await?;

    let (sb, formatted_here) = load_or_format_bound_superblock(&catalog_dir, &vol, ident).await?;
    let effective_seg_bytes = sb.seg_bytes.get();
    let (cat, fence_cache, wal_writer, vol_meta, tail_page, local_codec, handle_lease) =
      Self::load_locked_state(&catalog_dir, &vol, cfg.sync_policy, sb).await?;
    drop(guard);
    Self::finish_open_with_vol(
      cfg,
      vol,
      lock_file,
      formatted_here,
      effective_seg_bytes,
      (
        cat,
        fence_cache,
        wal_writer,
        vol_meta,
        tail_page,
        local_codec,
        handle_lease,
      ),
    )
    .await
  }

  async fn load_locked_state(
    catalog_dir: &Path,
    vol: &V,
    sync_policy: SyncPolicy,
    sb: Superblock,
  ) -> ObjResult<(
    CatalogState,
    HashMap<String, Epoch>,
    WalWriter,
    VolRuntimeMeta,
    Option<TailPageBuf>,
    LocalTierCodec,
    CatalogHandleLease,
  )> {
    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
    let effective_seg_bytes = sb.seg_bytes.get();
    let mut vol_meta = VolRuntimeMeta {
      sb,
      active_seg_id: sb.active_seg_id.get(),
      active_seg_off: SEGMENT_HEADER_LEN,
      next_seg_id: sb.next_seg_id.get(),
      seg_bytes: effective_seg_bytes,
    };

    let (mut cat, fence_cache, _tail_max_seg, _tail_max_frame_off) =
      load_catalog_state(catalog_dir, &wal_path, vol_meta.active_seg_id, sync_policy).await?;
    cat
      .seg_lsm
      .set_usable_segs(usable_seg_count(vol.capacity_byte(), effective_seg_bytes));
    let mut wal_writer = WalWriter::new(wal_path);

    let had_active_boundary = cat.seg_lsm.active_boundary.is_some();
    let had_seg_table = !cat.seg_lsm.seg_table.is_empty();
    if vol_meta.active_seg_id != u64::MAX
      && catalog_dir.join(CATALOG_MAN_FILE).exists()
      && !had_active_boundary
      && !had_seg_table
      && cat.seg_lsm.sealed_committed_end.is_empty()
    {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    let mut tail_page = None;
    let tail_ctx = OpenTailCtx {
      tail_page: &mut tail_page,
      handle_invalid: None,
    };
    recover_active_segment_on_open(
      vol,
      &mut wal_writer,
      sync_policy,
      &mut cat,
      &mut vol_meta,
      tail_ctx,
    )
    .await?;
    if (had_active_boundary || had_seg_table)
      && let Some(b) = cat.seg_lsm.active_boundary
      && let Some(m) = cat.seg_lsm.seg_table.get(&b.seg_id)
      && (u64::from(b.seg_id) != vol_meta.active_seg_id
        || m.seg_gen != b.seg_gen
        || m.state != SegLifecycleState::Active
        || cat.active_seg_entries.len() as u64 != m.live_count)
    {
      return Err(ObjErr::Corrupt {
        expected: m.live_count.min(u64::from(u32::MAX)) as u32,
        actual: cat.active_seg_entries.len().min(u32::MAX as usize) as u32,
      });
    }

    let local_codec =
      LocalTierCodec::new().map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
    let handle_lease = CatalogHandleLease::acquire(catalog_dir, map_io).await?;
    let solo = !handle_lease.is_shared();
    clean_catalog_leftovers(catalog_dir, &cat.lsm, &HashSet::default(), solo).await?;
    if solo {
      let root = catalog_dir.parent().unwrap_or(catalog_dir);
      clean_stream_stage_leftovers(root).await?;
    }
    Ok((
      cat,
      fence_cache,
      wal_writer,
      vol_meta,
      tail_page,
      local_codec,
      handle_lease,
    ))
  }

  async fn finish_open_with_vol(
    cfg: DiskCfg,
    vol: V,
    lock_file: StdFile,
    formatted_here: bool,
    effective_seg_bytes: u64,
    parts: (
      CatalogState,
      HashMap<String, Epoch>,
      WalWriter,
      VolRuntimeMeta,
      Option<TailPageBuf>,
      LocalTierCodec,
      CatalogHandleLease,
    ),
  ) -> ObjResult<Self> {
    let (cat, fence_cache, wal_writer, vol_meta, tail_page, local_codec, handle_lease) = parts;
    let init_hw = bg_reclaim_high_water(usable_seg_count(vol.capacity_byte(), effective_seg_bytes));
    let store = Self {
      formatted_here,
      cfg,
      vol,
      pin_table: SegPinTable::new(),
      bg_reclaim: Rc::new(BgReclaimState::new(init_hw)),
      bg_compact: Rc::new(BgCompactState::new()),
      fence_cache: RefCell::new(fence_cache),
      catalog_gate: Mutex::new(()),
      reload_gate: Mutex::new(()),
      reclaim_epoch: Cell::new(0),
      catalog: RefCell::new(cat),
      wal_writer: Mutex::new(wal_writer),
      vol_meta: RefCell::new(vol_meta),
      tail_page: RefCell::new(tail_page),
      write_scratch: RefCell::new(Vec::new()),
      read_scratch: RefCell::new(Vec::new()),
      comp_scratch: RefCell::new(Vec::new()),
      codec: RefCell::new(local_codec),
      stream_stats: Cell::new(StreamReadStats::default()),
      stage_bytes: Cell::new(0),
      stage_seq: Cell::new(0),
      lock_file,
      handle_lease,
      lock_acquire_cnt: Cell::new(0),
      probe_cnt: Cell::new(0),
      sync_group: SyncGroup::default(),
      witness_publish_cnt: Cell::new(0),
      last_wal_sync_ns: Cell::new(0),
    };

    Ok(store)
  }

  /// Borrows the underlying volume backend.
  #[must_use]
  pub fn vol(&self) -> &V {
    &self.vol
  }

  /// Returns cumulative `get_stream` raw-vs-transform observability counters.
  #[must_use]
  pub fn stream_read_stats(&self) -> StreamReadStats {
    self.stream_stats.get()
  }

  /// Returns cumulative catalog witness publications issued by this handle.
  #[must_use]
  pub fn witness_publish_count(&self) -> u64 {
    self.witness_publish_cnt.get()
  }

  /// Returns the elapsed nanoseconds of the most recent durable WAL sync group.
  #[must_use]
  pub fn last_wal_sync_ns(&self) -> u64 {
    self.last_wal_sync_ns.get()
  }

  /// Returns the bound volume UUID from the loaded superblock.
  #[must_use]
  pub fn vol_uuid(&self) -> [u8; 16] {
    self.vol_meta.borrow().sb.vol_uuid
  }

  /// True only for the handle that formatted the volume under the mount lock.
  #[must_use]
  pub const fn formatted_here(&self) -> bool {
    self.formatted_here
  }

  /// Returns the bound cluster UUID from the loaded superblock.
  #[must_use]
  pub fn cluster_uuid(&self) -> [u8; 16] {
    self.vol_meta.borrow().sb.cluster_uuid
  }

  /// Returns currently open active segment identifier.
  #[must_use]
  pub fn active_seg_id(&self) -> u64 {
    self.vol_meta.borrow().active_seg_id
  }

  /// Advances the monotonic reclamation/reload epoch to invalidate in-flight lock-free catalog lookups.
  #[inline]
  pub(crate) fn bump_reclaim_epoch(&self) {
    self
      .reclaim_epoch
      .set(self.reclaim_epoch.get().wrapping_add(1));
  }

  /// Re-probes volume capacity after online device/LV expansion and updates superblock.
  pub async fn refresh_capacity(&self) -> ObjResult<u64> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let new_cap = self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    let mut vm = *self.vol_meta.borrow();
    Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    if new_cap > vm.sb.vol_bytes.get() {
      vm.sb.vol_bytes.set(new_cap);
      self.persist_superblock_state(&mut vm).await?;
    }
    let usable_segs = usable_seg_count(new_cap, vm.seg_bytes);
    self
      .catalog
      .borrow_mut()
      .seg_lsm
      .set_usable_segs(usable_segs);
    self
      .bg_reclaim
      .high_water
      .set(bg_reclaim_high_water(usable_segs));
    *self.vol_meta.borrow_mut() = vm;
    Ok(new_cap)
  }

  /// Seals the currently active segment (writing `SealMetaExt` + `SealFooter`) and
  /// rotates to a fresh segment, returning the sealed segment identifier.
  pub async fn seal_active_segment(&self) -> ObjResult<u64> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    self.seal_and_rotate_locked().await
  }

  /// Explicitly cross-checks active boundary & entries against a full catalog scan offline.
  pub async fn verify_active_boundary_offline(&self) -> ObjResult<usize> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let vm = *self.vol_meta.borrow();
    let (lsm, overlay, boundary, entries, live_cnt) = {
      let cat = self.catalog.borrow();
      let cnt = u32::try_from(vm.active_seg_id)
        .ok()
        .and_then(|id| cat.seg_lsm.seg_table.get(&id))
        .map(|m| m.live_count);
      (
        cat.lsm.clone(),
        Rc::clone(&cat.overlay),
        cat.seg_lsm.active_boundary,
        cat.active_seg_entries.clone(),
        cnt,
      )
    };
    let (collected, max_end) = collect_active_seg_entries(&lsm, &overlay, vm.active_seg_id).await?;
    if collected != entries || live_cnt.is_some_and(|c| c != collected.len() as u64) {
      return Err(ObjErr::Corrupt {
        expected: collected.len() as u32,
        actual: entries.len() as u32,
      });
    }
    if let Some(b) = boundary
      && (u64::from(b.seg_id) != vm.active_seg_id
        || max_end.is_some_and(|e| b.commit_off < e || vm.active_seg_off < e))
    {
      return Err(ObjErr::Corrupt {
        expected: vm.active_seg_id as u32,
        actual: b.seg_id,
      });
    }
    Ok(collected.len())
  }

  /// Stores `data` under `key` while verifying it matches `expected_checksum` before publish.
  pub async fn put_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    expected_checksum: Checksum,
  ) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    expected_checksum.verify(data)?;
    self.put_inner(key, data, cond, expected_checksum).await
  }

  pub(crate) async fn lookup_live_entry_locked(
    &self,
    key: &ObjKey,
  ) -> ObjResult<Option<CatalogEntry>> {
    {
      let staged = self.sync_group.staged.borrow();
      if staged.active
        && let Some(op) = staged.overlay.get(key.as_str())
      {
        return Ok(match op {
          DeltaOp::Put(entry) => Some(*entry),
          DeltaOp::Tombstone { .. } => None,
        });
      }
    }
    let lsm = {
      let state = self.catalog.borrow();
      if let Some(op) = state.overlay.get(key.as_str()) {
        return match op {
          DeltaOp::Put(entry) => Ok(Some(*entry)),
          DeltaOp::Tombstone { .. } => Ok(None),
        };
      }
      if state.lsm.is_empty() {
        return Ok(None);
      }
      state.lsm.clone()
    };
    let mut stats = CatalogScanStats::default();
    lsm.get(key.as_str().as_bytes(), &mut stats).await
  }

  pub(crate) async fn check_put_cond_locked(
    &self,
    key: &ObjKey,
    cond: &PutCond,
  ) -> ObjResult<Epoch> {
    let mut cur_fence = Epoch(0);
    if let Some(f) = &cond.fence {
      cur_fence = self.current_fence_locked(&f.scope);
      if f.epoch < cur_fence {
        return Err(ObjErr::StaleEpoch {
          expected: cur_fence,
          actual: f.epoch,
        });
      }
      cur_fence = f.epoch;
    }

    let existing = self.lookup_live_entry_locked(key).await?;
    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent if existing.is_some() => return Err(ObjErr::AlreadyExists),
      PutMatch::IfAbsent => {}
      PutMatch::IfVersion(expected) => {
        let actual = existing.map_or(0, |e| e.obj_gen);
        if actual != expected {
          return Err(ObjErr::VersionConflict { expected, actual });
        }
      }
    }
    Ok(cur_fence)
  }

  pub(crate) async fn seal_and_rotate_locked(&self) -> ObjResult<u64> {
    let (mut seg_id, mut active_off, seg_bytes, mut next_seg_id) = {
      let vm = self.vol_meta.borrow();
      (
        vm.active_seg_id,
        vm.active_seg_off,
        vm.seg_bytes,
        vm.next_seg_id,
      )
    };
    self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    let mut usable_segs = usable_seg_count(self.vol.capacity_byte(), seg_bytes);
    self
      .catalog
      .borrow_mut()
      .seg_lsm
      .set_usable_segs(usable_segs);
    let pick_free = |id, next, cap| {
      select_free_segment_locked(&self.catalog.borrow(), id, next, cap, &self.pin_table)
    };
    let mut selected = pick_free(seg_id, next_seg_id, usable_segs);
    if selected.is_none() {
      reclaim_segments_locked(self, &self.pin_table, ReclaimBudget::foreground_urgent()).await?;
      let vm = self.vol_meta.borrow();
      (seg_id, active_off, next_seg_id) = (vm.active_seg_id, vm.active_seg_off, vm.next_seg_id);
      drop(vm);
      usable_segs = usable_seg_count(self.vol.capacity_byte(), seg_bytes);
      self
        .catalog
        .borrow_mut()
        .seg_lsm
        .set_usable_segs(usable_segs);
      selected = pick_free(seg_id, next_seg_id, usable_segs);
    }
    let Some((new_u32, new_seg_gen)) = selected else {
      return Err(ObjErr::Backend(
        "volume full: no free segment available for rotation".into(),
      ));
    };
    let old_u32 = u32::try_from(seg_id).map_err(|_| ObjErr::Backend("seg_id overflow".into()))?;
    let (lsn, old_seg_gen, live_count) = {
      let cat = self.catalog.borrow();
      let cnt = u32::try_from(cat.active_seg_entries.len()).unwrap_or(u32::MAX);
      (cat.next_lsn, cat.seg_lsm.active_gen(old_u32), cnt)
    };
    let ext = SealMetaExt {
      tier_id: Some(0),
      dict_id: None,
    };
    let _ = write_seal_to_segment(
      &self.vol,
      SealParams {
        seg_id,
        seg_gen: old_seg_gen,
        seg_bytes,
        committed_end: active_off,
        live_count,
        ext: &ext,
      },
    )
    .await?;
    let new_seg_id = u64::from(new_u32);
    let mut tail = self.tail_page.borrow_mut().take();
    let res = open_fresh_segment_with_gen(
      &self.vol,
      new_seg_id,
      new_seg_gen,
      seg_bytes,
      lsn,
      &mut tail,
    )
    .await;
    *self.tail_page.borrow_mut() = tail;
    res?;
    let mut vm = *self.vol_meta.borrow();
    vm.active_seg_id = new_seg_id;
    vm.active_seg_off = SEGMENT_HEADER_LEN;
    vm.next_seg_id = vm.next_seg_id.max(new_seg_id + 1);
    vm.sb.vol_bytes.set(self.vol.capacity_byte());
    let ops = vec![
      CommitOp::SegSealed {
        seg_id: old_u32,
        seg_gen: old_seg_gen,
        end_off: active_off,
      },
      CommitOp::SegOpened {
        seg_id: new_u32,
        seg_gen: new_seg_gen,
        start_off: SEGMENT_HEADER_LEN,
      },
    ];
    self.persist_superblock_with_ops(&mut vm, ops).await?;
    *self.vol_meta.borrow_mut() = vm;
    self.catalog.borrow_mut().rotate_active_seg(new_seg_id);
    self.maybe_notify_bg_reclaim_locked(usable_segs);
    Ok(seg_id)
  }

  pub(crate) async fn allocate_frame_space_locked(&self, needed: u64) -> ObjResult<(u64, u64)> {
    let (mut seg_id, mut off, seg_bytes) = {
      let vm = self.vol_meta.borrow();
      (vm.active_seg_id, vm.active_seg_off, vm.seg_bytes)
    };
    let staged_active = self.sync_group.staged.borrow().active;
    if staged_active {
      let staged = self.sync_group.staged.borrow();
      seg_id = staged.active_seg_id;
      off = staged.active_seg_off;
    }
    let reserve = SEAL_RESERVE_BYTES as u64;
    if off.saturating_add(needed).saturating_add(reserve) <= seg_bytes {
      return Ok((seg_id, off));
    }
    let forward_err = |err: ObjErr| {
      if staged_active {
        self.sync_group.batch_err_set(err.to_string());
      }
      err
    };
    if staged_active {
      self.commit_staged_locked().await.map_err(forward_err)?;
    }
    self.seal_and_rotate_locked().await.map_err(forward_err)?;
    let usable_segs = usable_seg_count(self.vol.capacity_byte(), seg_bytes);
    self
      .catalog
      .borrow_mut()
      .seg_lsm
      .set_usable_segs(usable_segs);
    let need_reclaim = usable_segs >= 2 && {
      let (vm, cat) = (self.vol_meta.borrow(), self.catalog.borrow());
      free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs) == 0
    };
    if need_reclaim {
      reclaim_segments_locked(self, &self.pin_table, ReclaimBudget::foreground_urgent())
        .await
        .map_err(forward_err)?;
    }
    let tail_need = needed.saturating_add(reserve);
    if self
      .vol_meta
      .borrow()
      .active_seg_off
      .saturating_add(tail_need)
      > seg_bytes
    {
      self.seal_and_rotate_locked().await.map_err(forward_err)?;
    }
    if staged_active {
      self.seed_staged_locked();
    }
    let vm = self.vol_meta.borrow();
    if SEGMENT_HEADER_LEN.saturating_add(tail_need) > vm.seg_bytes {
      return Err(ObjErr::PayloadTooLarge {
        limit: vm.seg_bytes as usize,
        actual: needed as usize,
      });
    }
    Ok((vm.active_seg_id, vm.active_seg_off))
  }

  pub(crate) async fn put_inner(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    payload_checksum: Checksum,
  ) -> ObjResult<ObjMeta> {
    if self.cfg.sync_policy != SyncPolicy::Buffered {
      return Box::pin(self.put_sync_group(key, data, cond, payload_checksum)).await;
    }
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let cur_fence = self.check_put_cond_locked(key, &cond).await?;
    self
      .put_inner_locked(key, data, &cond, payload_checksum, cur_fence)
      .await
  }
}

impl<V: AlignedVolStore> DiskObjStore<V> {
  pub(crate) async fn open_with_aligned_vol_inner(
    mut cfg: DiskCfg,
    vol: V,
    mut ident: BindIdentity,
  ) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    preflight_mount_aligned(&catalog_dir, &vol, &mut ident).await?;
    create_dir_all(&*hio::current_driver(), &catalog_dir)
      .await
      .map_err(map_io)?;

    let lock_path = catalog_dir.join(CATALOG_LOCK_FILE);
    let lock_file = open_lock_file(&lock_path, map_io).await?;
    let guard = acquire_cached_lock_file(&lock_file, map_io).await?;

    let (sb, formatted_here) =
      load_or_format_bound_superblock_aligned(&catalog_dir, &vol, ident).await?;
    let effective_seg_bytes = sb.seg_bytes.get();
    let (cat, fence_cache, wal_writer, vol_meta, tail_page, local_codec, handle_lease) =
      Self::load_locked_state(&catalog_dir, &vol, cfg.sync_policy, sb).await?;
    drop(guard);
    Self::finish_open_with_vol(
      cfg,
      vol,
      lock_file,
      formatted_here,
      effective_seg_bytes,
      (
        cat,
        fence_cache,
        wal_writer,
        vol_meta,
        tail_page,
        local_codec,
        handle_lease,
      ),
    )
    .await
  }
}

impl DiskObjStore<VolBackend> {
  /// Inspects keys on an existing directory store without locking or repairing it.
  pub async fn inspect_dir_keys_readonly(
    cfg: &DiskCfg,
    keys: &[&ObjKey],
  ) -> ObjResult<Option<InspectedVolKeys>> {
    inspect_dir_readonly(cfg, keys).await
  }
}
