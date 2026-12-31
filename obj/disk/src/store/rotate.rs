//! Segment rotation, reserve-segment admission, and active frame space allocation.

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};

use crate::{
  catalog::CommitOp,
  seal::{SEAL_RESERVE_BYTES, SealParams},
  seg_io::{
    SEGMENT_HEADER_LEN, map_vol_err, open_fresh_segment_with_gen, usable_seg_count,
    write_seal_to_segment,
  },
  seg_proto::SealMetaExt,
  seg_reclaim::{
    ReclaimBudget, drain_ready_discards_locked, free_segment_count, reclaim_segments_locked,
    select_free_segment_locked,
  },
  store::DiskObjStore,
};

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn seal_and_rotate_locked(&self) -> ObjResult<u64> {
    drain_ready_discards_locked(self, &self.pin_table).await?;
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
    if let Err(err) = res {
      // Old segment footer is already durable on disk while the new header failed to open.
      self.sync_group.handle_invalid.set(true);
      return Err(err);
    }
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

  /// Ensures at least one free reserve segment remains available when `usable_segs >= 2`.
  pub(crate) async fn ensure_reserve_segment_locked(&self, usable_segs: u64) -> ObjResult<()> {
    if usable_segs < 2 {
      return Ok(());
    }
    drain_ready_discards_locked(self, &self.pin_table).await?;
    loop {
      let free = {
        let (vm, cat) = (self.vol_meta.borrow(), self.catalog.borrow());
        free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs)
      };
      if free > 0 {
        return Ok(());
      }
      let stats =
        reclaim_segments_locked(self, &self.pin_table, ReclaimBudget::foreground_urgent()).await?;
      if stats.segments_reclaimed == 0 && stats.partial_evacuations == 0 {
        return Err(ObjErr::Backend(
          "volume full: cannot preserve reserve segment".into(),
        ));
      }
    }
  }

  /// Rotates up to two rounds until `tail_need` bytes fit in the active segment with reserve kept.
  pub(crate) async fn rotate_with_reserve_locked(&self, tail_need: u64) -> ObjResult<(u64, u64)> {
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    if SEGMENT_HEADER_LEN.saturating_add(tail_need) > seg_bytes {
      return Err(ObjErr::PayloadTooLarge {
        limit: seg_bytes.saturating_sub(SEGMENT_HEADER_LEN) as usize,
        actual: tail_need as usize,
      });
    }
    for _ in 0..2 {
      let vm = *self.vol_meta.borrow();
      if vm.active_seg_off.saturating_add(tail_need) <= vm.seg_bytes {
        return Ok((vm.active_seg_id, vm.active_seg_off));
      }
      self.seal_and_rotate_locked().await?;
      let usable_segs = usable_seg_count(self.vol.capacity_byte(), seg_bytes);
      self
        .catalog
        .borrow_mut()
        .seg_lsm
        .set_usable_segs(usable_segs);
      self.ensure_reserve_segment_locked(usable_segs).await?;
    }
    let vm = *self.vol_meta.borrow();
    if vm.active_seg_off.saturating_add(tail_need) <= vm.seg_bytes {
      return Ok((vm.active_seg_id, vm.active_seg_off));
    }
    Err(ObjErr::Backend(
      "volume full: cannot allocate segment space while preserving reserve segment".into(),
    ))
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
    let tail_need = needed.saturating_add(reserve);
    if off.saturating_add(tail_need) <= seg_bytes {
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
    let (new_seg_id, new_off) = self
      .rotate_with_reserve_locked(tail_need)
      .await
      .map_err(forward_err)?;
    if staged_active {
      self.seed_staged_locked();
    }
    Ok((new_seg_id, new_off))
  }
}
