//! Unified segment-append `DiskObjStore` engine on `VolStore` (`RawBlockVol`, `DirSegVol`, `MemVolStore`).

use std::{
  cell::{Cell, RefCell},
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  mem::take,
  path::Path,
};

use anydb_spi_obj::{
  Checksum, CodecKind, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, PutMatch, RangeSpec, VolStore,
};
use anydb_spi_type::Epoch;
use hio::{
  fs::{create_dir_all, remove_file},
  sync::Mutex,
};
use ihash::{HashMap, hash64};
use tier_codec::{DefaultCodecPolicy, LocalTierCodec};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_MAN_TMP_FILE, CATALOG_WAL_FILE,
    CatalogEntry, CatalogScanStats, CommitOp, CommitRecord, DeltaOp, WalWriter,
  },
  catalog_sync::{CatalogState, apply_wal_record, collect_active_seg_entries, load_catalog_state},
  cfg::{DiskCfg, SyncPolicy, acquire_lock_file},
  format::{
    DEFAULT_BLOCK_BYTE, from_tier_codec, pack_meta_flags, prepare_frame_write,
    tier_profile_for_codec,
  },
  seal::estimate_seal_reserve,
  seg_io::{
    AppendTailCtx, DEFAULT_SEG_BYTES, FRAME_HEADER_LEN, FrameWriteLoc, FrameWriteParts,
    SEGMENT_HEADER_LEN, TailPageBuf, advance_active_seg_tail, append_frame_at, lookup_segment_seal,
    map_vol_err, open_fresh_segment, read_and_verify_segment_header, read_frame_header_at,
    write_seal_to_segment,
  },
  seg_proto::{SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE, SealMetaExt, Superblock},
  stream::StreamReadStats,
  vol::VolBackend,
  vol_bind::{BindIdentity, load_or_format_bound_superblock, reject_unbound_existing_catalog},
};

const SCRATCH_RETAIN_BYTES: usize = 1024 * 1024;
const AUTO_CHECKPOINT_OVERLAY_ENTRIES: usize = 4096;
const AUTO_CHECKPOINT_WAL_BYTES: u64 = 16 * 1024 * 1024;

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
  pub(crate) fence_cache: RefCell<HashMap<String, Epoch>>,
  pub(crate) catalog_gate: Mutex<()>,
  pub(crate) catalog: RefCell<CatalogState>,
  pub(crate) wal_writer: Mutex<WalWriter>,
  pub(crate) vol_meta: RefCell<VolRuntimeMeta>,
  pub(crate) tail_page: RefCell<Option<TailPageBuf>>,
  pub(crate) write_scratch: RefCell<Vec<u8>>,
  pub(crate) read_scratch: RefCell<Vec<u8>>,
  pub(crate) comp_scratch: RefCell<Vec<u8>>,
  pub(crate) codec: RefCell<LocalTierCodec>,
  pub(crate) stream_stats: Cell<StreamReadStats>,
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

fn gen_v4_uuid(label: &str) -> ObjResult<[u8; 16]> {
  let mut id = [0u8; 16];
  getrandom::fill(&mut id)
    .map_err(|e| ObjErr::Backend(format!("getrandom failed for {label}: {e}").into()))?;
  id[6] = (id[6] & 0x0f) | 0x40;
  id[8] = (id[8] & 0x3f) | 0x80;
  Ok(id)
}

impl<V: VolStore> DiskObjStore<V> {
  /// Opens a segment-append store over an explicit [`VolStore`] using `DEFAULT_SEG_BYTES`.
  pub async fn open_with_vol(cfg: DiskCfg, vol: V) -> ObjResult<Self> {
    Self::open_with_vol_and_seg(cfg, vol, DEFAULT_SEG_BYTES).await
  }

  /// Opens a segment-append store over an explicit [`VolStore`] and uniform segment size.
  pub async fn open_with_vol_and_seg(cfg: DiskCfg, vol: V, seg_bytes: u64) -> ObjResult<Self> {
    Self::open_with_vol_and_seg_inner(cfg, vol, seg_bytes, None, None).await
  }

  /// Opens a segment-append store over an explicit [`VolStore`] bound to `cluster_uuid`.
  pub async fn open_with_cluster_vol(
    cfg: DiskCfg,
    vol: V,
    seg_bytes: u64,
    cluster_uuid: [u8; 16],
  ) -> ObjResult<Self> {
    Self::open_with_vol_and_seg_inner(cfg, vol, seg_bytes, None, Some(cluster_uuid)).await
  }

  pub(crate) async fn open_with_vol_and_seg_inner(
    mut cfg: DiskCfg,
    vol: V,
    seg_bytes: u64,
    raw_path: Option<&Path>,
    expected_cluster_uuid: Option<[u8; 16]>,
  ) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    reject_unbound_existing_catalog(&catalog_dir).await?;
    create_dir_all(&catalog_dir).await.map_err(map_io)?;
    let _ = remove_file(&catalog_dir.join(CATALOG_IDX_TMP_FILE)).await;
    let _ = remove_file(&catalog_dir.join(CATALOG_MAN_TMP_FILE)).await;

    let lock_path = catalog_dir.join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    let fresh_cluster_uuid = gen_v4_uuid("cluster_uuid")?;
    let fresh_uuid = gen_v4_uuid("vol_uuid")?;
    let sb = load_or_format_bound_superblock(
      &catalog_dir,
      &vol,
      BindIdentity {
        expected_cluster_uuid,
        fresh_cluster_uuid,
        fresh_vol_uuid: fresh_uuid,
        seg_bytes,
        raw_path,
      },
    )
    .await?;

    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);

    let effective_seg_bytes = sb.seg_bytes.get();
    let mut vol_meta = VolRuntimeMeta {
      sb,
      active_seg_id: sb.active_seg_id.get(),
      active_seg_off: SEGMENT_HEADER_LEN,
      next_seg_id: sb.next_seg_id.get(),
      seg_bytes: effective_seg_bytes,
    };

    let (mut cat, fence_cache, tail_max_seg, tail_max_frame_off) =
      load_catalog_state(&catalog_dir, &wal_path).await?;
    let mut wal_writer = WalWriter::new(wal_path);

    let mut tail_page = None;
    if vol_meta.active_seg_id == u64::MAX {
      let new_id = vol_meta.next_seg_id;
      open_fresh_segment(
        &vol,
        new_id,
        effective_seg_bytes,
        cat.next_lsn,
        &mut tail_page,
      )
      .await?;
      vol_meta.active_seg_id = new_id;
      vol_meta.active_seg_off = SEGMENT_HEADER_LEN;
      vol_meta.next_seg_id = new_id + 1;
      Self::persist_superblock_with_cat(
        &vol,
        &mut wal_writer,
        cfg.sync_policy,
        &mut cat,
        &mut vol_meta,
      )
      .await?;
      cat.active_seg_id = Some(new_id);
    } else {
      let _ =
        read_and_verify_segment_header(&vol, vol_meta.active_seg_id, effective_seg_bytes).await?;
      let (active_entries, lsm_max_end) =
        collect_active_seg_entries(&cat.lsm, &cat.overlay, vol_meta.active_seg_id).await?;
      cat.active_seg_id = Some(vol_meta.active_seg_id);
      cat.active_seg_entries = active_entries;
      let mut resolved_max_end = None;
      if let Some(m_seg) = tail_max_seg
        && m_seg == vol_meta.active_seg_id
      {
        resolved_max_end = tail_max_frame_off;
      } else if tail_max_seg.is_none() && !cat.lsm.is_empty() {
        resolved_max_end = lsm_max_end;
      }
      if let Some(frame_end) = resolved_max_end {
        vol_meta.active_seg_off = vol_meta.active_seg_off.max(frame_end);
      }
      vol_meta.active_seg_off = advance_active_seg_tail(
        &vol,
        vol_meta.active_seg_id,
        effective_seg_bytes,
        vol_meta.active_seg_off,
      )
      .await;
    }

    let local_codec =
      LocalTierCodec::new().map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
    let store = Self {
      cfg,
      vol,
      fence_cache: RefCell::new(fence_cache),
      catalog_gate: Mutex::new(()),
      catalog: RefCell::new(cat),
      wal_writer: Mutex::new(wal_writer),
      vol_meta: RefCell::new(vol_meta),
      tail_page: RefCell::new(tail_page),
      write_scratch: RefCell::new(Vec::new()),
      read_scratch: RefCell::new(Vec::new()),
      comp_scratch: RefCell::new(Vec::new()),
      codec: RefCell::new(local_codec),
      stream_stats: Cell::new(StreamReadStats::default()),
    };
    drop(_guard);

    if sb.shrink_state.get() != SHRINK_STATE_NONE {
      let target_seg = sb.shrink_target_seg.get();
      if target_seg != u64::MAX {
        let target_bytes = SUPERBLOCK_GUARD_SIZE as u64 + target_seg * effective_seg_bytes;
        store.shrink_to_generic(target_bytes).await?;
      }
    }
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

  /// Returns the bound volume UUID from the loaded superblock.
  #[must_use]
  pub fn vol_uuid(&self) -> [u8; 16] {
    self.vol_meta.borrow().sb.vol_uuid
  }

  /// Returns the bound cluster UUID from the loaded superblock.
  #[must_use]
  pub fn cluster_uuid(&self) -> [u8; 16] {
    self.vol_meta.borrow().sb.cluster_uuid
  }

  /// Returns configured uniform segment stride in bytes.
  #[must_use]
  pub fn seg_bytes(&self) -> u64 {
    self.vol_meta.borrow().seg_bytes
  }

  /// Returns currently open active segment identifier.
  #[must_use]
  pub fn active_seg_id(&self) -> u64 {
    self.vol_meta.borrow().active_seg_id
  }

  /// Re-probes volume capacity after online device/LV expansion and updates superblock.
  pub async fn refresh_capacity(&self) -> ObjResult<u64> {
    let _cat_gate = self.catalog_gate.lock().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;
    let new_cap = self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    let mut vm = *self.vol_meta.borrow();
    Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    if new_cap > vm.sb.vol_bytes.get() {
      vm.sb.vol_bytes.set(new_cap);
      self.persist_superblock_state(&mut vm).await?;
    }
    *self.vol_meta.borrow_mut() = vm;
    Ok(new_cap)
  }

  /// Seals the currently active segment (writing `Bf8Ref` + `PtrMphRef` + `SealFooter`) and
  /// rotates to a fresh segment, returning the sealed segment identifier.
  pub async fn seal_active_segment(&self) -> ObjResult<u64> {
    let _cat_gate = self.catalog_gate.lock().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;
    self.seal_and_rotate_locked().await
  }

  /// Queries a sealed segment's `Bf8Ref` negative filter and `PtrMphRef` slot index.
  pub async fn lookup_sealed_segment(&self, seg_id: u64, key: &ObjKey) -> ObjResult<Option<u64>> {
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    lookup_segment_seal(&self.vol, seg_id, seg_bytes, key.as_str().as_bytes()).await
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
      cur_fence = self
        .fence_cache
        .borrow()
        .get(&*f.scope)
        .copied()
        .unwrap_or(Epoch(0));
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

  async fn seal_and_rotate_locked(&self) -> ObjResult<u64> {
    let (seg_id, active_off, seg_bytes, next_seg_id) = {
      let vm = self.vol_meta.borrow();
      (
        vm.active_seg_id,
        vm.active_seg_off,
        vm.seg_bytes,
        vm.next_seg_id,
      )
    };
    let entries: Vec<(String, u64)> = self
      .catalog
      .borrow()
      .active_seg_entries
      .iter()
      .map(|(k, off)| (k.clone(), *off))
      .collect();
    let ext = SealMetaExt {
      tier_id: Some(0),
      dict_id: None,
      unknown_tlvs: Vec::new(),
    };
    let _ = write_seal_to_segment(&self.vol, seg_id, seg_bytes, active_off, &entries, &ext).await?;

    let lsn = self.catalog.borrow().next_lsn;
    let new_seg_id = next_seg_id;
    let _ = self.vol.refresh_capacity().await;
    let mut tail = self.tail_page.borrow_mut().take();
    let res = open_fresh_segment(&self.vol, new_seg_id, seg_bytes, lsn, &mut tail).await;
    *self.tail_page.borrow_mut() = tail;
    res?;
    let mut vm = *self.vol_meta.borrow();
    vm.active_seg_id = new_seg_id;
    vm.active_seg_off = SEGMENT_HEADER_LEN;
    vm.next_seg_id = new_seg_id + 1;
    vm.sb.vol_bytes.set(self.vol.capacity_byte());
    self.persist_superblock_state(&mut vm).await?;
    *self.vol_meta.borrow_mut() = vm;
    self.catalog.borrow_mut().rotate_active_seg(new_seg_id);
    Ok(seg_id)
  }

  async fn allocate_frame_space_locked(&self, needed: u64) -> ObjResult<(u64, u64)> {
    let (seg_id, off, seg_bytes) = {
      let vm = self.vol_meta.borrow();
      (vm.active_seg_id, vm.active_seg_off, vm.seg_bytes)
    };
    let live_in_seg = self.catalog.borrow().active_seg_entries.len() + 1;
    let reserve = estimate_seal_reserve(live_in_seg) as u64;
    if off.saturating_add(needed).saturating_add(reserve) <= seg_bytes {
      return Ok((seg_id, off));
    }
    let _ = self.seal_and_rotate_locked().await?;
    let vm = self.vol_meta.borrow();
    if SEGMENT_HEADER_LEN
      .saturating_add(needed)
      .saturating_add(estimate_seal_reserve(1) as u64)
      > vm.seg_bytes
    {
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
    let _cat_gate = self.catalog_gate.lock().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    self.refresh_catalog_locked().await?;
    let cur_fence = self.check_put_cond_locked(key, &cond).await?;

    let mut comp_buf = Vec::new();
    let (stored_codec, stored_high_entropy) = if cond.codec == CodecKind::Raw {
      (CodecKind::Raw, cond.high_entropy_hint)
    } else {
      let policy = DefaultCodecPolicy::default();
      let tier = tier_profile_for_codec(cond.codec);
      comp_buf = take(&mut *self.comp_scratch.borrow_mut());
      let res = {
        let mut codec_guard = self.codec.borrow_mut();
        codec_guard
          .encode_ref_with_policy(data, tier, cond.high_entropy_hint, &policy, None)
          .map(|frame| {
            let out_codec = from_tier_codec(frame.codec);
            if out_codec != CodecKind::Raw {
              comp_buf.clear();
              comp_buf.extend_from_slice(frame.payload);
            }
            (out_codec, frame.high_entropy_hint)
          })
      };
      match res {
        Ok(v) => v,
        Err(e) => {
          restore_scratch(&self.comp_scratch, comp_buf);
          return Err(ObjErr::Backend(Box::from(e.to_string())));
        }
      }
    };
    let stored_slice: &[u8] = if stored_codec == CodecKind::Raw {
      data
    } else {
      &comp_buf
    };
    let key_bytes = key.as_str().as_bytes();
    let prep = match prepare_frame_write(
      key_bytes,
      data.len(),
      stored_slice,
      stored_codec,
      cond.stream_class,
      stored_high_entropy,
    ) {
      Ok(v) => v,
      Err(err) => {
        restore_scratch(&self.comp_scratch, comp_buf);
        return Err(err);
      }
    };
    let stored_len_u32 = prep.stored_len;
    let key_len_u16 = prep.key_len;
    let frame_total = FRAME_HEADER_LEN + key_bytes.len() as u64 + u64::from(stored_len_u32);
    let (seg_id, frame_off) = match self.allocate_frame_space_locked(frame_total).await {
      Ok(v) => v,
      Err(err) => {
        restore_scratch(&self.comp_scratch, comp_buf);
        return Err(err);
      }
    };
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let (next_lsn, next_gen, cur_wal_len) = {
      let s = self.catalog.borrow();
      (
        s.next_lsn.saturating_add(1),
        s.max_version.saturating_add(1),
        s.synced_wal_len,
      )
    };
    let etag = hash64(data) ^ next_gen;

    let mut tail = self.tail_page.borrow_mut().take();
    let mut scratch = take(&mut *self.write_scratch.borrow_mut());
    let write_res = append_frame_at(
      &self.vol,
      FrameWriteLoc {
        seg_id,
        seg_bytes,
        frame_off,
      },
      FrameWriteParts {
        hdr: &prep.hdr,
        key_bytes,
        stored_payload: stored_slice,
        trailer: &prep.trailer,
      },
      AppendTailCtx {
        tail: &mut tail,
        write_scratch: &mut scratch,
      },
    )
    .await;
    *self.tail_page.borrow_mut() = tail;
    restore_scratch(&self.write_scratch, scratch);
    restore_scratch(&self.comp_scratch, comp_buf);
    let new_end = write_res?;
    if self.cfg.sync_policy != SyncPolicy::Buffered {
      self.vol.flush().await.map_err(map_vol_err)?;
    }

    let rec = CommitRecord {
      lsn: next_lsn,
      fence_scope: None,
      fence_epoch: 0,
      op: CommitOp::Publish {
        key: key.as_str().to_owned(),
        vol_id: seg_id + 1,
        offset: frame_off,
        size_byte: data.len() as u64,
        stored_len: stored_len_u32,
        key_len: key_len_u16,
        obj_gen: next_gen,
        etag,
        checksum_alg: payload_checksum.alg.tag(),
        checksum_val: payload_checksum.value,
        epoch: cur_fence.0,
        meta_flags: pack_meta_flags(stored_codec, cond.stream_class, stored_high_entropy),
      },
    };
    let new_wal_len = self
      .wal_writer
      .lock()
      .await
      .append_record(cur_wal_len, &rec, self.cfg.sync_policy)
      .await?;
    let need_checkpoint = {
      self.vol_meta.borrow_mut().active_seg_off = new_end;
      let mut state = self.catalog.borrow_mut();
      apply_wal_record(&mut state, rec, None)?;
      state.synced_wal_len = new_wal_len;
      state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
        || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES
    };
    if need_checkpoint {
      Box::pin(self.checkpoint_catalog_locked()).await?;
    }

    Ok(ObjMeta {
      key: key.clone(),
      size_byte: data.len() as u64,
      etag,
      checksum: payload_checksum,
      epoch: cur_fence,
      version: next_gen,
      codec: stored_codec,
      high_entropy_hint: stored_high_entropy,
      stream_class: cond.stream_class,
    })
  }
}

impl<V: VolStore> ObjStore for DiskObjStore<V> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let checksum = Checksum::compute(self.cfg.checksum_alg, data);
    Box::pin(self.put_inner(key, data, cond, checksum)).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(async {
      let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
      let data = self.read_entry_slice(key, &entry, None).await?;
      Ok(ObjData {
        meta: entry.into_meta(key.clone()),
        data,
      })
    })
    .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(async {
      let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
      let (start, end) = range.resolve(entry.size_byte)?;
      let start_usize = usize::try_from(start).map_err(|_| ObjErr::InvalidRange)?;
      let end_usize = usize::try_from(end).map_err(|_| ObjErr::InvalidRange)?;
      self
        .read_entry_slice(key, &entry, Some((start_usize, end_usize)))
        .await
    })
    .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    Box::pin(async {
      let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
      if entry.vol_id == 0 {
        return Err(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        });
      }
      let seg_id = entry.vol_id - 1;
      let seg_bytes = self.vol_meta.borrow().seg_bytes;
      let hdr = read_frame_header_at(&self.vol, seg_id, seg_bytes, entry.offset).await?;
      if hdr.codec_kind() != entry.codec
        || u64::from(hdr.raw_len.get()) != entry.size_byte
        || hdr.stored_len.get() != entry.stored_len
        || hdr.key_len.get() != entry.key_len
      {
        return Err(ObjErr::Corrupt {
          expected: entry.size_byte as u32,
          actual: hdr.raw_len.get(),
        });
      }
      Ok(entry.into_meta(key.clone()))
    })
    .await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    Box::pin(async {
      let _cat_gate = self.catalog_gate.lock().await;
      let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
      let _guard = acquire_lock_file(&lock_path, map_io).await?;
      self.refresh_catalog_locked().await?;

      let Some(entry) = self.lookup_live_entry_locked(key).await? else {
        return Ok(false);
      };

      let (next_lsn, cur_wal_len) = {
        let s = self.catalog.borrow();
        (s.next_lsn.saturating_add(1), s.synced_wal_len)
      };
      let rec = CommitRecord {
        lsn: next_lsn,
        fence_scope: None,
        fence_epoch: 0,
        op: CommitOp::Tombstone {
          key: key.as_str().to_owned(),
          epoch: entry.epoch.0,
        },
      };
      let new_wal_len = self
        .wal_writer
        .lock()
        .await
        .append_record(cur_wal_len, &rec, self.cfg.sync_policy)
        .await?;
      let need_checkpoint = {
        let mut state = self.catalog.borrow_mut();
        apply_wal_record(&mut state, rec, None)?;
        state.synced_wal_len = new_wal_len;
        state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
          || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES
      };
      if need_checkpoint {
        Box::pin(self.checkpoint_catalog_locked()).await?;
      }
      Ok(true)
    })
    .await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (page, _) = Box::pin(self.list_page_with_stats(req)).await?;
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Box::pin(async {
      let _cat_gate = self.catalog_gate.lock().await;
      let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
      let _guard = acquire_lock_file(&lock_path, map_io).await?;
      self.refresh_catalog_locked().await?;

      let current = self
        .fence_cache
        .borrow()
        .get(scope)
        .copied()
        .unwrap_or(Epoch(0));
      if epoch <= current {
        return Err(ObjErr::StaleEpoch {
          expected: Epoch(current.0.saturating_add(1)),
          actual: epoch,
        });
      }
      let (next_lsn, cur_wal_len) = {
        let state = self.catalog.borrow();
        (state.next_lsn.saturating_add(1), state.synced_wal_len)
      };
      let rec = CommitRecord {
        lsn: next_lsn,
        fence_scope: Some(scope.to_owned()),
        fence_epoch: epoch.0,
        op: CommitOp::EpochFence {
          scope: scope.to_owned(),
          epoch: epoch.0,
        },
      };
      let new_wal_len = self
        .wal_writer
        .lock()
        .await
        .append_record(cur_wal_len, &rec, self.cfg.sync_policy)
        .await?;
      let need_checkpoint = {
        let mut state = self.catalog.borrow_mut();
        let mut cache = self.fence_cache.borrow_mut();
        apply_wal_record(&mut state, rec, Some(&mut cache))?;
        state.synced_wal_len = new_wal_len;
        state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
          || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES
      };
      if need_checkpoint {
        Box::pin(self.checkpoint_catalog_locked()).await?;
      }
      Ok(epoch)
    })
    .await
  }
}
