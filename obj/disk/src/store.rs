//! Unified segment-append `DiskObjStore` engine on `VolStore` (`RawBlockVol`, `DirSegVol`, `MemVolStore`).

use std::{
  cell::{Cell, RefCell},
  fs::{read as std_read, write as std_write},
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  mem::take,
  path::Path,
  thread,
};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, PutMatch, RangeSpec, VolStore,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use hio::fs::{create_dir_all, remove_file};
use ihash::{HashMap, HashMapExt, hash64, hash128};
use tier_codec::{DefaultCodecPolicy, LocalTierCodec};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
    CommitOp, CommitRecord, append_wal_record,
  },
  catalog_sync::{
    CatalogState, apply_wal_record, collect_live_snapshot, load_catalog_state,
    reload_catalog_if_needed, resolve_entry_in_state,
  },
  cfg::{DiskCfg, SyncPolicy, acquire_lock_file},
  format::{
    DEFAULT_BLOCK_BYTE, encode_fence, from_tier_codec, pack_meta_flags, tier_profile_for_codec,
  },
  seal::estimate_seal_reserve,
  seg_io::{
    AppendTailCtx, DEFAULT_SEG_BYTES, FRAME_HEADER_LEN, FrameWriteLoc, SEGMENT_HEADER_LEN,
    TailPageBuf, append_frame_at, lookup_segment_seal, map_vol_err, open_fresh_segment,
    read_and_verify_segment_header, read_frame_header_at, read_superblocks, write_seal_to_segment,
    write_superblock_slot,
  },
  seg_proto::{
    FRAME_FLAG_HIGH_ENTROPY, FrameHeader, FrameMeta, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE,
    SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET, SealMetaExt, Superblock,
  },
  vol::VolBackend,
  vol_bind::load_or_format_bound_superblock,
};

pub(crate) const FENCE_DIR: &str = "fence";
pub(crate) const TMP_DIR: &str = "tmp";
pub(crate) const SB_SEQ_FILE: &str = "sb.seq";
const SCRATCH_RETAIN_BYTES: usize = 1024 * 1024;

thread_local! {
  static NEXT_INSTANCE: Cell<u64> = const { Cell::new(1) };
}

fn next_instance_tag() -> u64 {
  let seq = NEXT_INSTANCE.with(|c| {
    let cur = c.get();
    c.set(cur.wrapping_add(1));
    cur
  });
  let tid = format!("{:?}", thread::current().id());
  hash64(tid.as_bytes()).rotate_left(17) ^ seq
}

#[derive(Clone, Copy)]
pub(crate) struct VolRuntimeMeta {
  pub(crate) sb: Superblock,
  pub(crate) next_sb_slot: u64,
  pub(crate) active_seg_id: u64,
  pub(crate) active_seg_off: u64,
  pub(crate) next_seg_id: u64,
  pub(crate) seg_bytes: u64,
}

/// Per-core local block object store backed by immutable packed segments over `VolStore`.
pub struct DiskObjStore<V: VolStore = VolBackend> {
  pub(crate) cfg: DiskCfg,
  pub(crate) vol: V,
  pub(crate) instance_id: u64,
  pub(crate) fence_cache: RefCell<HashMap<String, Epoch>>,
  pub(crate) catalog: RefCell<CatalogState>,
  pub(crate) vol_meta: RefCell<VolRuntimeMeta>,
  pub(crate) tail_page: RefCell<Option<TailPageBuf>>,
  pub(crate) write_scratch: RefCell<Vec<u8>>,
  pub(crate) read_scratch: RefCell<Vec<u8>>,
  pub(crate) comp_scratch: RefCell<Vec<u8>>,
  pub(crate) codec: RefCell<LocalTierCodec>,
  pub(crate) tmp_seq: Cell<u64>,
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

pub(crate) fn hex_name(raw: &str, ext: &str) -> String {
  format!("{:032x}.{ext}", hash128(raw.as_bytes()))
}

impl<V: VolStore> DiskObjStore<V> {
  /// Opens a segment-append store over an explicit [`VolStore`] using `DEFAULT_SEG_BYTES`.
  pub async fn open_with_vol(cfg: DiskCfg, vol: V) -> ObjResult<Self> {
    Self::open_with_vol_and_seg(cfg, vol, DEFAULT_SEG_BYTES).await
  }

  /// Opens a segment-append store over an explicit [`VolStore`] and uniform segment size.
  pub async fn open_with_vol_and_seg(cfg: DiskCfg, vol: V, seg_bytes: u64) -> ObjResult<Self> {
    Self::open_with_vol_and_seg_inner(cfg, vol, seg_bytes, None).await
  }

  pub(crate) async fn open_with_vol_and_seg_inner(
    mut cfg: DiskCfg,
    vol: V,
    seg_bytes: u64,
    raw_path: Option<&Path>,
  ) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    for sub in [FENCE_DIR, TMP_DIR, CATALOG_DIR] {
      create_dir_all(cfg.root.join(sub)).await.map_err(map_io)?;
    }
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    let tmp_idx = catalog_dir.join(CATALOG_IDX_TMP_FILE);
    let _ = remove_file(&tmp_idx).await;

    let instance_id = next_instance_tag();
    let lock_path = catalog_dir.join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    let mut fresh_uuid = [0u8; 16];
    let h1 = hash64(cfg.root.to_string_lossy().as_bytes());
    let h2 = hash64(&instance_id.to_le_bytes());
    fresh_uuid[..8].copy_from_slice(&h1.to_le_bytes());
    fresh_uuid[8..].copy_from_slice(&h2.to_le_bytes());
    let (sb, next_sb_slot) =
      load_or_format_bound_superblock(&catalog_dir, &vol, fresh_uuid, seg_bytes, raw_path).await?;

    let idx_path = catalog_dir.join(CATALOG_IDX_FILE);
    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);

    let effective_seg_bytes = sb.seg_bytes.get();
    let mut vol_meta = VolRuntimeMeta {
      sb,
      next_sb_slot,
      active_seg_id: sb.active_seg_id.get(),
      active_seg_off: sb.active_seg_off.get(),
      next_seg_id: sb.next_seg_id.get(),
      seg_bytes: effective_seg_bytes,
    };

    let mut cat = CatalogState::default();
    let mut fence_cache = HashMap::new();
    let (tail_max_seg, tail_max_frame_off) =
      load_catalog_state(&idx_path, &wal_path, &mut cat, Some(&mut fence_cache)).await?;

    let mut tail_page = None;
    if vol_meta.active_seg_id == u64::MAX {
      let new_id = vol_meta.next_seg_id;
      open_fresh_segment(&vol, new_id, effective_seg_bytes, cat.next_lsn, &mut tail_page).await?;
      vol_meta.active_seg_id = new_id;
      vol_meta.active_seg_off = SEGMENT_HEADER_LEN;
      vol_meta.next_seg_id = new_id + 1;
      Self::persist_superblock(&vol, &catalog_dir, &mut vol_meta, cat.next_lsn).await?;
    } else {
      let _ = read_and_verify_segment_header(&vol, vol_meta.active_seg_id, effective_seg_bytes)
        .await?;
      let mut resolved_max_end = None;
      if let Some(m_seg) = tail_max_seg
        && m_seg == vol_meta.active_seg_id
      {
        resolved_max_end = tail_max_frame_off;
      } else if tail_max_seg.is_none() && cat.index.is_some() {
        let target_vol_id = vol_meta.active_seg_id + 1;
        for (_, entry) in collect_live_snapshot(&cat).await? {
          if entry.vol_id == target_vol_id {
            let end = entry
              .offset
              .saturating_add(FRAME_HEADER_LEN)
              .saturating_add(u64::from(entry.key_len))
              .saturating_add(u64::from(entry.stored_len));
            resolved_max_end = Some(resolved_max_end.unwrap_or(0).max(end));
          }
        }
      }
      if let Some(frame_end) = resolved_max_end {
        vol_meta.active_seg_off = vol_meta.active_seg_off.max(frame_end);
      }
      vol_meta.active_seg_off = vol_meta.active_seg_off.max(SEGMENT_HEADER_LEN);
      let _ = std_write(
        catalog_dir.join(SB_SEQ_FILE),
        vol_meta.sb.seq.get().to_le_bytes(),
      );
    }

    let local_codec =
      LocalTierCodec::new().map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
    let store = Self {
      cfg,
      vol,
      instance_id,
      fence_cache: RefCell::new(fence_cache),
      catalog: RefCell::new(cat),
      vol_meta: RefCell::new(vol_meta),
      tail_page: RefCell::new(tail_page),
      write_scratch: RefCell::new(Vec::new()),
      read_scratch: RefCell::new(Vec::new()),
      comp_scratch: RefCell::new(Vec::new()),
      codec: RefCell::new(local_codec),
      tmp_seq: Cell::new(0),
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
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    let new_cap = self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    let mut vm = *self.vol_meta.borrow();
    Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    if new_cap > vm.sb.vol_bytes.get() {
      vm.sb.vol_bytes.set(new_cap);
      let lsn = self.catalog.borrow().next_lsn;
      let catalog_dir = self.cfg.root.join(CATALOG_DIR);
      Self::persist_superblock(&self.vol, &catalog_dir, &mut vm, lsn).await?;
    }
    *self.vol_meta.borrow_mut() = vm;
    Ok(new_cap)
  }

  /// Seals the currently active segment (writing `Bf8Ref` + `PtrMphRef` + `SealFooter`) and
  /// rotates to a fresh segment, returning the sealed segment identifier.
  pub async fn seal_active_segment(&self) -> ObjResult<u64> {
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
    expected_checksum.verify(data)?;
    self.put_inner(key, data, cond, expected_checksum).await
  }

  pub(crate) async fn sync_superblock_from_disk(vol: &V, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    if let Some((disk_sb, next_slot)) = read_superblocks(vol).await?
      && disk_sb.seq.get() > vm.sb.seq.get()
    {
      vm.sb = disk_sb;
      vm.next_sb_slot = next_slot;
      vm.active_seg_id = disk_sb.active_seg_id.get();
      vm.active_seg_off = disk_sb.active_seg_off.get().max(SEGMENT_HEADER_LEN);
      vm.next_seg_id = disk_sb.next_seg_id.get();
      vm.seg_bytes = disk_sb.seg_bytes.get();
    }
    Ok(())
  }

  pub(crate) async fn persist_superblock(
    vol: &V,
    catalog_dir: &Path,
    vm: &mut VolRuntimeMeta,
    catalog_epoch: u64,
  ) -> ObjResult<()> {
    vm.sb.seq.set(vm.sb.seq.get().saturating_add(1));
    vm.sb.active_seg_id.set(vm.active_seg_id);
    vm.sb.active_seg_off.set(vm.active_seg_off);
    vm.sb.next_seg_id.set(vm.next_seg_id);
    vm.sb.catalog_epoch.set(catalog_epoch);
    let slot = vm.next_sb_slot;
    write_superblock_slot(vol, &mut vm.sb, slot).await?;
    vm.next_sb_slot = if slot == SUPERBLOCK_SLOT_A_OFFSET {
      SUPERBLOCK_SLOT_B_OFFSET
    } else {
      SUPERBLOCK_SLOT_A_OFFSET
    };
    let _ = std_write(catalog_dir.join(SB_SEQ_FILE), vm.sb.seq.get().to_le_bytes());
    Ok(())
  }

  pub(crate) async fn reload_catalog_state_only(&self) -> ObjResult<(bool, Option<u64>, Option<u64>)> {
    let idx_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_IDX_FILE);
    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let mut state = take(&mut *self.catalog.borrow_mut());
    let mut fc = take(&mut *self.fence_cache.borrow_mut());
    let res = reload_catalog_if_needed(&idx_path, &wal_path, &mut state, Some(&mut fc)).await;
    *self.catalog.borrow_mut() = state;
    *self.fence_cache.borrow_mut() = fc;
    res
  }

  pub(crate) async fn refresh_catalog_locked(&self) -> ObjResult<()> {
    let (reloaded, max_seg, max_end) = self.reload_catalog_state_only().await?;

    let mut vm = *self.vol_meta.borrow();
    let seq_path = self.cfg.root.join(CATALOG_DIR).join(SB_SEQ_FILE);
    let disk_seq = std_read(&seq_path).ok().and_then(|b| {
      (b.len() == 8).then(|| u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
    });
    if reloaded || disk_seq != Some(vm.sb.seq.get()) {
      Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    }
    if reloaded {
      let _ = self.vol.refresh_capacity().await;
    }
    if let (Some(seg), Some(frame_end)) = (max_seg, max_end)
      && seg == vm.active_seg_id
    {
      vm.active_seg_off = vm.active_seg_off.max(frame_end);
    }
    if let Some(tp) = self.tail_page.borrow_mut().as_mut()
      && (tp.seg_id != vm.active_seg_id || tp.valid_end != vm.active_seg_off)
    {
      tp.invalidate();
    }
    *self.vol_meta.borrow_mut() = vm;
    Ok(())
  }

  async fn seal_and_rotate_locked(&self) -> ObjResult<u64> {
    let (seg_id, active_off, seg_bytes, next_seg_id) = {
      let vm = self.vol_meta.borrow();
      (vm.active_seg_id, vm.active_seg_off, vm.seg_bytes, vm.next_seg_id)
    };
    let entries = self.collect_seg_live_entries(seg_id).await?;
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
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    Self::persist_superblock(&self.vol, &catalog_dir, &mut vm, lsn).await?;
    *self.vol_meta.borrow_mut() = vm;
    Ok(seg_id)
  }

  async fn allocate_frame_space_locked(&self, needed: u64) -> ObjResult<(u64, u64)> {
    let (seg_id, off, seg_bytes) = {
      let vm = self.vol_meta.borrow();
      (vm.active_seg_id, vm.active_seg_off, vm.seg_bytes)
    };
    let live_in_seg = self.collect_seg_live_entries(seg_id).await?.len() + 1;
    let reserve = estimate_seal_reserve(live_in_seg) as u64;
    if off.saturating_add(needed).saturating_add(reserve) <= seg_bytes {
      return Ok((seg_id, off));
    }
    let _ = self.seal_and_rotate_locked().await?;
    let vm = self.vol_meta.borrow();
    if SEGMENT_HEADER_LEN.saturating_add(needed).saturating_add(estimate_seal_reserve(1) as u64)
      > vm.seg_bytes
    {
      return Err(ObjErr::PayloadTooLarge {
        limit: vm.seg_bytes as usize,
        actual: needed as usize,
      });
    }
    Ok((vm.active_seg_id, vm.active_seg_off))
  }

  async fn put_inner(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    payload_checksum: Checksum,
  ) -> ObjResult<ObjMeta> {
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    self.refresh_catalog_locked().await?;

    let mut cur_fence = Epoch(0);
    if let Some(f) = &cond.fence {
      cur_fence = self.read_stored_fence(&f.scope).await?;
      if f.epoch < cur_fence {
        return Err(ObjErr::StaleEpoch {
          expected: cur_fence,
          actual: f.epoch,
        });
      }
      cur_fence = f.epoch;
    }

    let existing = {
      let (idx, overlay) = {
        let state = self.catalog.borrow();
        (state.index.clone(), state.overlay.clone())
      };
      let tmp = CatalogState {
        index: idx,
        overlay,
        ..Default::default()
      };
      resolve_entry_in_state(&tmp, key.as_str()).await?
    };

    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent => {
        if existing.is_some() {
          return Err(ObjErr::AlreadyExists);
        }
      }
      PutMatch::IfVersion(expected) => {
        let actual = existing.map_or(0, |e| e.obj_gen);
        if actual != expected {
          return Err(ObjErr::VersionConflict { expected, actual });
        }
      }
    }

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
    let Ok(stored_len_u32) = u32::try_from(stored_slice.len()) else {
      let actual = stored_slice.len();
      restore_scratch(&self.comp_scratch, comp_buf);
      return Err(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual,
      });
    };
    let Ok(key_len_u16) = u16::try_from(key_bytes.len()) else {
      restore_scratch(&self.comp_scratch, comp_buf);
      return Err(ObjErr::InvalidArg("key too long".into()));
    };
    let frame_total = FRAME_HEADER_LEN + key_bytes.len() as u64 + stored_slice.len() as u64;
    let payload_crc = if stored_codec == CodecKind::Raw && payload_checksum.alg == ChecksumAlg::Crc32c
    {
      payload_checksum.value
    } else {
      crc32c(stored_slice)
    };
    let (seg_id, frame_off) = match self.allocate_frame_space_locked(frame_total).await {
      Ok(v) => v,
      Err(err) => {
        restore_scratch(&self.comp_scratch, comp_buf);
        return Err(err);
      }
    };
    let seg_bytes = self.vol_meta.borrow().seg_bytes;

    let (next_lsn, next_gen, cur_wal_len) = {
      let state = self.catalog.borrow();
      (
        state.next_lsn.saturating_add(1),
        state.max_version.saturating_add(1),
        state.synced_wal_len,
      )
    };
    let etag = hash64(data);
    let flags = if stored_high_entropy {
      FRAME_FLAG_HIGH_ENTROPY
    } else {
      0
    };
    let frame_hdr = FrameHeader::new_with_crc(
      FrameMeta {
        key_len: key_len_u16,
        codec: stored_codec,
        stream_class: cond.stream_class,
        tier_id: 0,
        dict_id: 0,
        flags,
        seq: next_gen,
        raw_len: data.len() as u64,
      },
      stored_len_u32,
      payload_crc,
    );

    let mut tail = self.tail_page.borrow_mut().take();
    let mut scratch = take(&mut *self.write_scratch.borrow_mut());
    let write_res = append_frame_at(
      &self.vol,
      FrameWriteLoc {
        seg_id,
        seg_bytes,
        frame_off,
      },
      &frame_hdr,
      key_bytes,
      stored_slice,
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

    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let rec = CommitRecord {
      lsn: next_lsn,
      fence_scope: cond.fence.as_ref().map(|f| f.scope.to_string()),
      fence_epoch: cond.fence.as_ref().map_or(0, |f| f.epoch.0),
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
    let new_wal_len =
      append_wal_record(&wal_path, cur_wal_len, &rec, self.cfg.sync_policy).await?;
    {
      let mut vm = self.vol_meta.borrow_mut();
      vm.active_seg_off = new_end;
      let mut state = self.catalog.borrow_mut();
      apply_wal_record(&mut state, rec, Some(&mut *self.fence_cache.borrow_mut()));
      state.synced_wal_len = new_wal_len;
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
    let checksum = Checksum::compute(self.cfg.checksum_alg, data);
    self.put_inner(key, data, cond, checksum).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
    let data = self.read_entry_slice(key, &entry, None).await?;
    Ok(ObjData {
      meta: entry.into_meta(key.clone()),
      data,
    })
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if range.len == 0 {
      return Err(ObjErr::InvalidRange);
    }
    let entry = self.catalog_entry(key).await?.ok_or(ObjErr::NotFound)?;
    let end = range
      .off
      .checked_add(u64::from(range.len))
      .ok_or(ObjErr::InvalidRange)?;
    if end > entry.size_byte {
      return Err(ObjErr::InvalidRange);
    }
    self
      .read_entry_slice(key, &entry, Some((range.off as usize, end as usize)))
      .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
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
    if hdr.codec_kind() != entry.codec || hdr.raw_len.get() != entry.size_byte {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: hdr.raw_len.get() as u32,
      });
    }
    Ok(entry.into_meta(key.clone()))
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;

    let existing = {
      let (idx, overlay) = {
        let state = self.catalog.borrow();
        (state.index.clone(), state.overlay.clone())
      };
      let tmp = CatalogState {
        index: idx,
        overlay,
        ..Default::default()
      };
      resolve_entry_in_state(&tmp, key.as_str()).await?
    };
    let Some(entry) = existing else {
      return Ok(false);
    };

    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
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
    let new_wal_len =
      append_wal_record(&wal_path, cur_wal_len, &rec, self.cfg.sync_policy).await?;
    let mut state = self.catalog.borrow_mut();
    apply_wal_record(&mut state, rec, None);
    state.synced_wal_len = new_wal_len;
    Ok(true)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (page, _) = self.list_page_with_stats(req).await?;
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    let current = self.read_stored_fence(scope).await?;
    if epoch <= current {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(current.0.saturating_add(1)),
        actual: epoch,
      });
    }
    let path = self.fence_path(scope);
    let encoded = encode_fence(epoch);
    self.write_atomic_fence(&path, &encoded).await?;

    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let _ = self.reload_catalog_state_only().await?;
    let (next_lsn, cur_wal_len) = {
      let s = self.catalog.borrow();
      (s.next_lsn.saturating_add(1), s.synced_wal_len)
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
    let new_wal_len =
      append_wal_record(&wal_path, cur_wal_len, &rec, self.cfg.sync_policy).await?;
    let mut state = self.catalog.borrow_mut();
    apply_wal_record(&mut state, rec, Some(&mut *self.fence_cache.borrow_mut()));
    state.synced_wal_len = new_wal_len;
    Ok(epoch)
  }
}
