// Salted recursive Grace repartitioning and null-aware anti-join helpers.

/// Distributes non-null hashes across `0..GRACE_PART_CNT` using a depth salt,
/// reusing `rows` scratch buffers.
fn grace_salted_rows_into<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  hashes: &[Option<u64>],
  depth: u8,
  rows: &mut Vec<Vec<usize>>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let need = usize::from(GRACE_PART_CNT);
  if rows.len() < need {
    rows.resize_with(need, Vec::new);
  }
  for part in rows.iter_mut().take(need) {
    part.clear();
  }
  for (index, hash) in hashes.iter().enumerate() {
    ctx.tick(index)?;
    let part = hash.map_or(0, |h| grace_salted_part(h, depth));
    rows[usize::from(part)].push(index);
  }
  Ok(())
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Splits an oversized non-null Grace partition across `GRACE_PART_CNT`
  /// salted sub-partitions and pushes a child frame onto `grace_frame_li`.
  async fn grace_try_split_active<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    active_depth: u8,
    in_child: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let next_depth = active_depth.saturating_add(1);
    let mut parent_frame = if in_child {
      Some(
        self
          .grace_state
          .grace_frame_li
          .pop()
          .ok_or(Error::RowWidth)?,
      )
    } else {
      None
    };
    let (mut active_build, mut active_probe) = if let Some(frame) = parent_frame.as_mut() {
      let mut tmp = frame.build_spill.fresh().ok_or(Error::WorkMemExceeded)?;
      swap(&mut tmp, &mut frame.build_spill);
      (tmp, frame.probe_spill.take())
    } else {
      let Some(b) = self.grace_state.grace_build.take() else {
        return Ok(false);
      };
      (b, self.grace_state.grace_probe_spill.take())
    };

    let Some(mut child_build) = active_build.fresh() else {
      self.restore_parent_frame(parent_frame, active_build, active_probe);
      return Ok(false);
    };
    let mut child_probe = active_probe.as_ref().and_then(SpillManager::fresh);
    if active_probe.is_some() && child_probe.is_none() {
      self.restore_parent_frame(parent_frame, active_build, active_probe);
      return Ok(false);
    }

    let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
    let build_schema = self.build_proj_ty.clone();
    let probe_schema = self.probe_ty_li();
    let mut build_part_cnt = [0usize; GRACE_PART_CNT as usize];
    let mut total_build_rows = 0usize;
    let mut row_scratch = take(&mut self.grace_state.grace_row_scratch);
    let mut build_buf_li: Vec<Option<DataChunk>> =
      (0..usize::from(GRACE_PART_CNT)).map(|_| None).collect();
    let record_remote = self.parallel.remote_record_matched;
    let parent_remote_idx = if record_remote {
      if let Some(frame) = parent_frame.as_mut() {
        frame
          .remote_idx_li
          .as_mut()
          .and_then(|li| li.get_mut(usize::from(part)))
          .map(take)
      } else {
        self
          .parallel
          .remote_grace_idx_li
          .get_mut(usize::from(part))
          .map(take)
      }
    } else {
      None
    };
    let mut child_remote_idx = if parent_remote_idx.is_some() {
      Some(vec![Vec::new(); usize::from(GRACE_PART_CNT)])
    } else {
      None
    };

    let split_res: Result<()> = async {
      let mut reader = active_build.part_reader(part, &build_schema, None);
      let mut row_cursor = 0usize;
      while let Some(chunk) = reader.next_chunk(ctx).await? {
        ctx.checkpoint().await?;
        let row_len = chunk.row_len();
        let hash_li = self.hash_batch(&chunk, &self.build_key_li, ctx).await?;
        grace_salted_rows_into(&hash_li, next_depth, &mut row_scratch, ctx)?;
        for sub in 0..usize::from(GRACE_PART_CNT) {
          let rows = &row_scratch[sub];
          if rows.is_empty() {
            continue;
          }
          build_part_cnt[sub] = build_part_cnt[sub].saturating_add(rows.len());
          total_build_rows = total_build_rows.saturating_add(rows.len());
          if let (Some(src), Some(dst_li)) =
            (parent_remote_idx.as_deref(), child_remote_idx.as_mut())
            && let Some(dst) = dst_li.get_mut(sub)
          {
            for &r in rows {
              if let Some(&global) = src.get(row_cursor.saturating_add(r)) {
                dst.push(global);
              }
            }
          }
          let sub_chunk = chunk.select(rows)?;
          stage_grace_part(
            &mut child_build,
            &mut build_buf_li,
            sub as u16,
            sub_chunk,
            flush_byte,
            ctx,
          )
          .await?;
        }
        row_cursor = row_cursor.saturating_add(row_len);
      }
      drop(reader);
      flush_grace_part_li(&mut child_build, &mut build_buf_li, ctx).await?;
      if in_child || !self.needs_root_build_rescan_part(part) {
        active_build.drop_part(part);
      }

      if let (Some(p_spill), Some(c_probe)) = (active_probe.as_mut(), child_probe.as_mut()) {
        let mut probe_buf_li: Vec<Option<DataChunk>> =
          (0..usize::from(GRACE_PART_CNT)).map(|_| None).collect();
        let keep_unmatched_probe = matches!(
          self.kind,
          JoinKind::Left | JoinKind::Full | JoinKind::Anti | JoinKind::AntiNullAware
        );
        let mut probe_reader = p_spill.part_reader(part, &probe_schema, None);
        while let Some(chunk) = probe_reader.next_chunk(ctx).await? {
          ctx.checkpoint().await?;
          let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
          grace_salted_rows_into(&hash_li, next_depth, &mut row_scratch, ctx)?;
          for sub in 0..usize::from(GRACE_PART_CNT) {
            let rows = &row_scratch[sub];
            if rows.is_empty() || (build_part_cnt[sub] == 0 && !keep_unmatched_probe) {
              continue;
            }
            let sub_chunk = chunk.select(rows)?;
            stage_grace_part(
              c_probe,
              &mut probe_buf_li,
              sub as u16,
              sub_chunk,
              flush_byte,
              ctx,
            )
            .await?;
          }
        }
        drop(probe_reader);
        flush_grace_part_li(c_probe, &mut probe_buf_li, ctx).await?;
        p_spill.drop_part(part);
      }
      Ok(())
    }
    .await;

    self.grace_state.grace_row_scratch = row_scratch;
    self.restore_parent_frame(parent_frame, active_build, active_probe);
    split_res?;

    let max_sub_rows = build_part_cnt.iter().copied().max().unwrap_or(0);
    let skewed = total_build_rows > 0
      && max_sub_rows.saturating_mul(100) >= total_build_rows.saturating_mul(95);
    self.grace_state.grace_frame_li.push(GraceSpillFrame {
      build_spill: child_build,
      probe_spill: child_probe,
      part_cursor: 0,
      end_part: GRACE_PART_CNT.saturating_sub(1),
      depth: if skewed {
        MAX_GRACE_SPLIT_DEPTH
      } else {
        next_depth
      },
      remote_idx_li: child_remote_idx,
    });
    Ok(true)
  }

  fn restore_parent_frame(
    &mut self,
    mut parent_frame: Option<GraceSpillFrame>,
    active_build: SpillManager<HioSpillDevice>,
    active_probe: Option<SpillManager<HioSpillDevice>>,
  ) {
    if let Some(mut frame) = parent_frame.take() {
      frame.build_spill = active_build;
      frame.probe_spill = active_probe;
      self.grace_state.grace_frame_li.push(frame);
    } else {
      self.grace_state.grace_build = Some(active_build);
      self.grace_state.grace_probe_spill = active_probe;
    }
  }

  /// Clears Grace spill managers and waits until async file unlinks finish.
  async fn grace_drain_spills(&mut self) {
    let build_spill = self.grace_state.grace_build.take();
    let probe_spill = self.grace_state.grace_probe_spill.take();
    self.grace_state.grace_build_row_li.clear();
    self.grace_state.grace_probe_reader = None;
    self.grace_state.grace_build_reader = None;
    if let Some(mut build) = build_spill {
      build.clear();
      build.drain_discards().await;
    }
    if let Some(mut probe) = probe_spill {
      probe.clear();
      probe.drain_discards().await;
    }
  }

  fn grace_finish_part(&mut self) {
    let finished_part = self.grace_state.grace_active_part;
    let in_child = self.grace_state.grace_active_in_child;
    if in_child {
      if let Some(frame) = self.grace_state.grace_frame_li.last_mut() {
        frame.build_spill.drop_part(finished_part);
        if let Some(probe_spill) = frame.probe_spill.as_mut() {
          probe_spill.drop_part(finished_part);
        }
        if self.parallel.remote_record_matched
          && let Some(idx_li) = frame
            .remote_idx_li
            .as_mut()
            .and_then(|li| li.get_mut(usize::from(finished_part)))
        {
          idx_li.clear();
          idx_li.shrink_to_fit();
        }
      }
    } else {
      if !self.needs_root_build_rescan_part(finished_part)
        && let Some(build_spill) = self.grace_state.grace_build.as_mut()
      {
        build_spill.drop_part(finished_part);
      }
      if let Some(probe_spill) = self.grace_state.grace_probe_spill.as_mut() {
        probe_spill.drop_part(finished_part);
      }
      if self.parallel.remote_record_matched
        && let Some(idx_li) = self
          .parallel
          .remote_grace_idx_li
          .get_mut(usize::from(finished_part))
      {
        idx_li.clear();
        idx_li.shrink_to_fit();
      }
    }
    self.grace_state.grace_build_row_li.clear();
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_matched.clear();
    self.grace_state.grace_build_global_idx_li.clear();
    self.grace_state.grace_probe_reader = None;
    self.grace_state.grace_probe_block_li.clear();
    self.grace_state.grace_probe_hit.clear();
    self.grace_state.grace_probe_row_cursor = 0;
    self.grace_state.grace_probe_emit_cursor = 0;
    self.grace_state.grace_probe_done = false;
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_build_block_start = 0;
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_build_reader = None;
    self.grace_state.grace_build_hit.clear();
    self.grace_state.grace_emit_started = false;
    self.grace_state.grace_out_li.clear();
    self.grace_state.grace_out_byte = 0;
    self.grace_probe_pending = None;
    self.grace_state.grace_active_in_child = false;
    self.grace_state.grace_part_active = false;
  }

  /// Whether a root Grace build partition must stay on disk for cross-partition
  /// `NOT IN` (`AntiNullAware`) rescans.
  #[inline]
  fn needs_root_build_rescan_part(&self, part: u16) -> bool {
    if self.kind != JoinKind::AntiNullAware {
      return false;
    }
    if self.build_key_li.len() > 1 {
      return true;
    }
    self.residual.is_some() && (self.grace_state.grace_probe_has_null || part == GRACE_NULL_PART)
  }

  /// Whether some spilled build row is TRUE or UNKNOWN against a single `NOT IN` probe.
  async fn anti_probe_excluded_spilled<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: &DataRow,
    probe_has_null: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let mut hit = [0_u64; 1];
    self
      .anti_probe_excluded_block(slice::from_ref(probe_row), &mut hit, probe_has_null, ctx)
      .await?;
    Ok(bitmap_get(&hit, 0))
  }

  /// Marks every probe row in `probe_block` whose `(probe, build)` join condition
  /// is TRUE or UNKNOWN against any spilled build row via one disk pass.
  async fn anti_probe_excluded_block<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_block: &[DataRow],
    hit_bits: &mut [u64],
    probe_has_null: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if !probe_has_null && self.residual.is_none() {
      if !self.build_has_null {
        return Ok(());
      }
      if self.build_key_li.len() == 1 {
        for idx in 0..probe_block.len() {
          bitmap_set(hit_bits, idx);
        }
        return Ok(());
      }
    } else if probe_has_null && self.build_key_li.len() == 1 && self.residual.is_none() {
      if self.grace_state.grace_build_any_row {
        for idx in 0..probe_block.len() {
          bitmap_set(hit_bits, idx);
        }
      }
      return Ok(());
    }
    let any_open = (0..probe_block.len()).any(|idx| !bitmap_get(hit_bits, idx));
    if !any_open {
      return Ok(());
    }
    let Some(mut build_spill) = self.grace_state.grace_build.take() else {
      return Ok(());
    };
    let start_part = if !probe_has_null && (self.build_key_li.len() == 1 || self.residual.is_none())
    {
      GRACE_NULL_PART
    } else {
      0
    };
    let result = self
      .anti_probe_excluded_block_scan(&mut build_spill, probe_block, hit_bits, start_part, ctx)
      .await;
    self.grace_state.grace_build = Some(build_spill);
    result
  }

  async fn anti_probe_excluded_block_scan<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    build_spill: &mut SpillManager<HioSpillDevice>,
    probe_block: &[DataRow],
    hit_bits: &mut [u64],
    start_part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut remaining = (0..probe_block.len())
      .filter(|&idx| !bitmap_get(hit_bits, idx))
      .count();
    let schema = self.build_proj_ty.clone();
    let mut scan_step = 0usize;
    for part in start_part..=GRACE_NULL_PART {
      if remaining == 0 {
        break;
      }
      let mut reader = build_spill.part_reader(part, &schema, None);
      while remaining > 0 {
        let Some(build_row) = reader.next_row(ctx).await? else {
          break;
        };
        ctx.checkpoint().await?;
        for (idx, probe_row) in probe_block.iter().enumerate() {
          if bitmap_get(hit_bits, idx) {
            continue;
          }
          ctx.tick(scan_step)?;
          scan_step = scan_step.saturating_add(1);
          if self.null_unknown(probe_row, &build_row, ctx).await? {
            bitmap_set(hit_bits, idx);
            remaining -= 1;
            if remaining == 0 {
              return Ok(());
            }
          }
        }
      }
      reader.close();
    }
    Ok(())
  }
}
