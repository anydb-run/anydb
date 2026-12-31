fn grace_hash_overhead(row_cnt: usize, track_matched: bool) -> usize {
  row_cnt
    .saturating_mul(size_of::<Option<u64>>())
    .saturating_add(FlatMultiMap::estimate_peak_byte(row_cnt))
    .saturating_add(if track_matched {
      row_cnt.div_ceil(8)
    } else {
      0
    })
}

type GraceActiveSpill = (
  Option<GraceSpillFrame>,
  SpillManager<HioSpillDevice>,
  Option<SpillManager<HioSpillDevice>>,
);

const fn grace_probe_flags(kind: JoinKind) -> (bool, bool) {
  match kind {
    JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware => (true, true),
    JoinKind::RightSemi | JoinKind::RightAnti => (true, false),
    _ => (false, false),
  }
}

async fn next_spill_row<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  reader: &mut Option<SpillPartReader<HioSpillDevice>>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<DataRow>> {
  match reader {
    Some(reader) => reader.next_row(ctx).await,
    None => Ok(None),
  }
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Starts the next Grace partition.
  ///
  /// A build side that fits in `work_mem` becomes a resident hash table. A
  /// larger one is never truncated: it stays in the spill manager and is
  /// rescanned block by block for each bounded probe block, so every build
  /// row participates in the join.
  async fn grace_start_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let (part, active_depth, in_child) =
      if let Some(frame) = self.grace_state.grace_frame_li.last_mut() {
        let p = frame.part_cursor;
        frame.part_cursor = p.saturating_add(1);
        (p, frame.depth, true)
      } else {
        let p = self.grace_state.grace_part;
        self.grace_state.grace_part = p.saturating_add(1);
        if self.grace_state.grace_build.is_none() {
          return Ok(());
        }
        (p, 0, false)
      };
    let (mut active_frame, mut active_build, mut active_probe) =
      self.grace_reacquire_spill(in_child)?;

    let build_cnt = active_build.part_row_cnt(part);
    let probe_cnt = active_probe.as_ref().map_or(0, |p| p.part_row_cnt(part));
    if build_cnt == 0 && probe_cnt == 0 {
      self.restore_parent_frame(active_frame, active_build, active_probe);
      return Ok(());
    }

    self.grace_state.grace_active_part = part;
    self.grace_state.grace_active_in_child = in_child;
    let budget = self.work_mem.max(1);
    let can_hash_part = in_child || part != GRACE_NULL_PART;
    let mut fits = can_hash_part && active_build.part_byte(part) <= budget;
    let min_row_byte = self
      .build_keep_col_li
      .len()
      .saturating_mul(size_of::<OwnedDatum>())
      .saturating_add(24);
    if fits && build_cnt.saturating_mul(min_row_byte) > budget {
      fits = false;
    }
    self.grace_state.grace_build_row_li.clear();
    self.grace_state.grace_matched.clear();
    self.grace_state.grace_build_global_idx_li.clear();
    self.grace_state.grace_build_row_cnt = build_cnt;
    self.grace_state.grace_build_hit.clear();
    self.grace_state.grace_emit_build_idx = 0;
    self.grace_state.grace_emit_started = false;
    self.grace_state.grace_probe_done = false;
    self.grace_state.grace_build_reader = None;
    self.grace_state.grace_out_li.clear();
    self.grace_state.grace_out_byte = 0;
    self.grace_state.grace_out_hold = None;
    self.grace_reset_block_state();

    let mut decompressed_byte = 0usize;
    if fits {
      let schema = self.build_proj_ty.clone();
      let mut reader = active_build.part_reader(part, &schema, None);
      'load_part: while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        decompressed_byte = decompressed_byte.saturating_add(row_work_mem_byte(&row));
        if decompressed_byte > budget {
          self.grace_state.grace_build_row_li.clear();
          fits = false;
          break 'load_part;
        }
        self.grace_state.grace_build_row_li.push(row);
      }
      drop(reader);
    }

    if fits {
      let row_cnt = self.grace_state.grace_build_row_li.len();
      let hash_byte = grace_hash_overhead(row_cnt, self.kind.tracks_build_matches());
      if decompressed_byte.saturating_add(hash_byte) > budget {
        self.grace_state.grace_build_row_li.clear();
        fits = false;
      }
    }
    if !fits
      && can_hash_part
      && active_depth < MAX_GRACE_SPLIT_DEPTH
      && active_build.device().is_some()
    {
      self.restore_parent_frame(active_frame, active_build, active_probe);
      if self
        .grace_try_split_active(part, active_depth, in_child, ctx)
        .await?
      {
        return Ok(());
      }
      // Fallback if device vanished between checks.
      (active_frame, active_build, active_probe) = self.grace_reacquire_spill(in_child)?;
    }

    if self.parallel.remote_record_matched {
      if let Some(frame) = active_frame.as_mut() {
        if let Some(slot) = frame
          .remote_idx_li
          .as_mut()
          .and_then(|li| li.get_mut(usize::from(part)))
        {
          self.grace_state.grace_build_global_idx_li = take(slot);
        }
      } else if let Some(slot) = self.parallel.remote_grace_idx_li.get_mut(usize::from(part)) {
        self.grace_state.grace_build_global_idx_li = take(slot);
      }
    }

    if fits {
      self.grace_index_build_rows(false, ctx).await?;
      if self.kind.tracks_build_matches() {
        bitmap_resize_clear(
          &mut self.grace_state.grace_matched,
          self.grace_state.grace_build_row_li.len(),
        );
      } else {
        self.grace_state.grace_matched.clear();
      }
    } else if self.kind.tracks_build_matches() {
      self.grace_state.grace_build_hit =
        vec![0_u64; self.grace_state.grace_build_row_cnt.div_ceil(64)];
    }

    let probe_schema = self.probe_ty_li();
    self.grace_state.grace_probe_reader = active_probe
      .as_ref()
      .map(|p_spill| p_spill.part_reader(part, &probe_schema, None));
    self.restore_parent_frame(active_frame, active_build, active_probe);
    self.grace_state.grace_fits = fits;
    self.grace_state.grace_part_active = true;
    Ok(())
  }

  /// Advances one resident-partition probe row across a paused duplicate
  /// chain. Returns `true` after saving the cursor at a batch boundary.
  async fn grace_probe_resume<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    state: &mut GraceProbePending,
    out: &mut GraceOutBuf<'_>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let (probe_only_kind, short_circuit_match) = grace_probe_flags(self.kind);
    while !state.cursor.is_done() {
      ctx.tick(out.li.len())?;
      let Some(index) = state.cursor.next_in(&self.grace_state.grace_bucket) else {
        break;
      };
      let index = index as usize;
      let Some(build_row) = self.grace_state.grace_build_row_li.get(index) else {
        continue;
      };
      if self.kind.emits_build_only() && bitmap_get(&self.grace_state.grace_matched, index) {
        continue;
      }
      let Some(row) = self
        .grace_match_pair(&state.probe_row, build_row, ctx)
        .await?
      else {
        continue;
      };
      state.found = true;
      bitmap_set(&mut self.grace_state.grace_matched, index);
      self.grace_mark_remote_matched(index);
      if short_circuit_match {
        break;
      }
      if probe_only_kind {
        continue;
      }
      let row_byte = row_work_mem_byte(&row);
      if grace_row_splits_batch(out.li.len(), row_byte, out.budget) {
        self.grace_state.grace_out_hold = Some(row);
        return Ok(true);
      }
      *out.byte = out.byte.saturating_add(row_byte);
      out.li.push(row);
      if grace_batch_full(out.li.len(), *out.byte, out.budget) {
        return Ok(true);
      }
    }
    self
      .grace_push_unmatched_probe(&state.probe_row, state.found, false, out, ctx)
      .await?;
    Ok(false)
  }

  /// Joins one probe row against the resident partition hash table, returning
  /// a resumable cursor when the duplicate chain hits the output boundary.
  async fn grace_join_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: DataRow,
    out: &mut GraceOutBuf<'_>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<GraceProbePending>> {
    let Some(hash) = self.hash_of(&probe_row, &self.probe_key_li, ctx).await? else {
      self
        .grace_push_unmatched_probe(&probe_row, false, true, out, ctx)
        .await?;
      return Ok(None);
    };
    let cursor = self.grace_state.grace_bucket.chain_cursor(hash);
    let mut state = GraceProbePending {
      probe_row,
      cursor,
      found: false,
    };
    if self.grace_probe_resume(&mut state, out, ctx).await? {
      Ok(Some(state))
    } else {
      Ok(None)
    }
  }

  /// Streams one Grace partition without materializing either oversized side.
  async fn grace_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if let Some(chunk) = self.grace_take_held_row()? {
      return Ok(Some(chunk));
    }
    loop {
      if !self.grace_state.grace_part_active {
        while let Some(top) = self.grace_state.grace_frame_li.last() {
          if top.part_cursor <= top.end_part {
            break;
          }
          if let Some(mut done) = self.grace_state.grace_frame_li.pop() {
            done.build_spill.clear();
            if let Some(mut probe) = done.probe_spill {
              probe.clear();
            }
          }
        }
        if self.grace_state.grace_frame_li.is_empty()
          && self.grace_state.grace_part > GRACE_NULL_PART
        {
          self.grace_drain_spills().await;
          return Ok(None);
        }
        self.grace_start_part(ctx).await?;
        if !self.grace_state.grace_part_active {
          continue;
        }
      }
      if self.grace_state.grace_fits {
        let mut out = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
        let mut out_byte = 0usize;
        let out_budget = self.work_mem.max(1);
        while !grace_batch_full(out.len(), out_byte, out_budget) {
          ctx.tick(out.len())?;
          if let Some(mut state) = self.grace_probe_pending.take() {
            let paused = {
              let mut buf = GraceOutBuf::new(&mut out, &mut out_byte, out_budget);
              self.grace_probe_resume(&mut state, &mut buf, ctx).await?
            };
            if paused {
              self.grace_probe_pending = Some(state);
              break;
            }
          } else {
            let Some(probe_row) =
              next_spill_row(&mut self.grace_state.grace_probe_reader, ctx).await?
            else {
              break;
            };
            let joined = {
              let mut buf = GraceOutBuf::new(&mut out, &mut out_byte, out_budget);
              self.grace_join_probe(probe_row, &mut buf, ctx).await?
            };
            if let Some(state) = joined {
              self.grace_probe_pending = Some(Box::new(state));
              break;
            }
          }
          if self.grace_state.grace_out_hold.is_some() {
            break;
          }
        }
        if !out.is_empty() {
          return Ok(Some(DataChunk::from_owned_row_li(
            self.out_ty.clone(),
            out,
          )?));
        }
        if self.kind.tracks_build_matches()
          && !self.parallel.suppress_unmatched_build
          && self.grace_state.grace_emit_build_idx < self.grace_state.grace_build_row_li.len()
        {
          while self.grace_state.grace_emit_build_idx < self.grace_state.grace_build_row_li.len()
            && !grace_batch_full(out.len(), out_byte, out_budget)
          {
            ctx.tick(self.grace_state.grace_emit_build_idx)?;
            let index = self.grace_state.grace_emit_build_idx;
            self.grace_state.grace_emit_build_idx =
              self.grace_state.grace_emit_build_idx.saturating_add(1);
            let matched = bitmap_get(&self.grace_state.grace_matched, index);
            if let Some(build_row) = self.grace_state.grace_build_row_li.get(index)
              && let Some(row) = self.grace_build_unmatched_row(build_row, matched)?
            {
              let row_byte = row_work_mem_byte(&row);
              if grace_row_splits_batch(out.len(), row_byte, out_budget) {
                self.grace_state.grace_out_hold = Some(row);
                break;
              }
              out_byte = out_byte.saturating_add(row_byte);
              out.push(row);
            }
          }
          if !out.is_empty() {
            return Ok(Some(DataChunk::from_owned_row_li(
              self.out_ty.clone(),
              out,
            )?));
          }
        }
        self.grace_finish_part();
        continue;
      }
      match self.grace_block_step(ctx).await? {
        GraceBlockStep::Chunk(chunk) => return Ok(Some(chunk)),
        GraceBlockStep::Continue => continue,
        GraceBlockStep::PartDone => {
          if let Some(chunk) = self.grace_take_out()? {
            return Ok(Some(chunk));
          }
          self.grace_finish_part();
        }
      }
    }
  }

  /// Advances one block-wise hash-probed Grace step when a partition exceeds `work_mem`.
  async fn grace_block_step<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<GraceBlockStep> {
    if let Some(chunk) = self.grace_take_out()? {
      return Ok(GraceBlockStep::Chunk(chunk));
    }
    if self.grace_state.grace_probe_done {
      return self.grace_emit_unmatched_build(ctx).await;
    }
    if self.grace_state.grace_probe_block_li.is_empty() && !self.grace_load_probe_block(ctx).await?
    {
      self.grace_state.grace_probe_done = true;
      return Ok(GraceBlockStep::Continue);
    }
    let need_build_block = self.grace_state.grace_build_block_li.is_empty()
      || self.grace_state.grace_build_row_cursor >= self.grace_state.grace_build_block_li.len();
    if self.skip_null_part_block_key_eq()
      || (need_build_block && !self.grace_load_build_block(ctx).await?)
    {
      if self.grace_emit_unmatched_probe(ctx).await? {
        return Ok(
          self
            .grace_take_out()?
            .map_or(GraceBlockStep::Continue, GraceBlockStep::Chunk),
        );
      }
      self.grace_state.grace_probe_block_li.clear();
      self.grace_state.grace_probe_hit.clear();
      self.grace_state.grace_probe_emit_cursor = 0;
      return Ok(GraceBlockStep::Continue);
    }
    let (probe_only_kind, short_circuit_match) = grace_probe_flags(self.kind);
    let probe_len = self.grace_state.grace_probe_block_li.len();
    while self.grace_state.grace_probe_row_cursor < probe_len {
      let pi = self.grace_state.grace_probe_row_cursor;
      ctx.tick(pi)?;
      let pending = if let Some(pending) = self.grace_probe_pending.take() {
        Some(*pending)
      } else if short_circuit_match && bitmap_get(&self.grace_state.grace_probe_hit, pi) {
        None
      } else if let Some(probe_row) = self.grace_state.grace_probe_block_li.get(pi).cloned()
        && let Some(hash) = self.hash_of(&probe_row, &self.probe_key_li, ctx).await?
      {
        let cursor = self.grace_state.grace_bucket.chain_cursor(hash);
        (!cursor.is_done()).then_some(GraceProbePending {
          probe_row,
          cursor,
          found: false,
        })
      } else {
        None
      };
      let Some(mut state) = pending else {
        self.grace_state.grace_probe_row_cursor = pi.saturating_add(1);
        continue;
      };
      while let Some(bi_u32) = state.cursor.next_in(&self.grace_state.grace_bucket) {
        let bi = bi_u32 as usize;
        let build_idx = self.grace_state.grace_build_block_start.saturating_add(bi);
        if self.kind.emits_build_only() && bitmap_get(&self.grace_state.grace_build_hit, build_idx)
        {
          continue;
        }
        let Some(build_row) = self.grace_state.grace_build_block_li.get(bi) else {
          continue;
        };
        let Some(joined) = self
          .grace_match_pair(&state.probe_row, build_row, ctx)
          .await?
        else {
          continue;
        };
        bitmap_set(&mut self.grace_state.grace_probe_hit, pi);
        bitmap_set(&mut self.grace_state.grace_build_hit, build_idx);
        self.grace_mark_remote_matched(build_idx);
        if !probe_only_kind && !matches!(self.grace_out_push_row(joined), GraceOutPush::More) {
          self.grace_probe_pending = Some(Box::new(state));
          return Ok(
            self
              .grace_take_out()?
              .map_or(GraceBlockStep::Continue, GraceBlockStep::Chunk),
          );
        }
        if short_circuit_match {
          break;
        }
      }
      self.grace_state.grace_probe_row_cursor = pi.saturating_add(1);
    }
    self.grace_state.grace_build_row_cursor = self.grace_state.grace_build_block_li.len();
    Ok(GraceBlockStep::Continue)
  }

  fn grace_reacquire_spill(&mut self, in_child: bool) -> Result<GraceActiveSpill> {
    if in_child {
      let mut frame = self
        .grace_state
        .grace_frame_li
        .pop()
        .ok_or(Error::RowWidth)?;
      let mut tmp = frame.build_spill.fresh().ok_or(Error::WorkMemExceeded)?;
      swap(&mut tmp, &mut frame.build_spill);
      let ap = frame.probe_spill.take();
      Ok((Some(frame), tmp, ap))
    } else {
      let ab = self
        .grace_state
        .grace_build
        .take()
        .ok_or(Error::WorkMemExceeded)?;
      Ok((None, ab, self.grace_state.grace_probe_spill.take()))
    }
  }

  fn grace_reset_block_state(&mut self) {
    self.grace_probe_pending = None;
    self.grace_state.grace_probe_block_li.clear();
    self.grace_state.grace_probe_hit.clear();
    self.grace_state.grace_probe_row_cursor = 0;
    self.grace_state.grace_probe_emit_cursor = 0;
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_build_block_start = 0;
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_build_reader = None;
  }

  /// Loads one bounded probe block and restarts the build scan for it.
  async fn grace_load_probe_block<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    self.grace_reset_block_state();
    if !self.skip_null_part_block_key_eq() {
      self.grace_open_build_reader();
    }
    let budget = (self.work_mem.max(2) / 2).max(1);
    let mut byte = 0usize;
    while byte <= budget {
      ctx.tick(self.grace_state.grace_probe_block_li.len())?;
      let Some(row) = next_spill_row(&mut self.grace_state.grace_probe_reader, ctx).await? else {
        break;
      };
      byte = byte.saturating_add(row_work_mem_byte(&row));
      self.grace_state.grace_probe_block_li.push(row);
    }
    bitmap_resize_clear(
      &mut self.grace_state.grace_probe_hit,
      self.grace_state.grace_probe_block_li.len(),
    );
    Ok(!self.grace_state.grace_probe_block_li.is_empty())
  }

  #[inline]
  fn skip_null_part_block_key_eq(&self) -> bool {
    self.kind != JoinKind::Cross
      && !self.grace_state.grace_active_in_child
      && self.grace_state.grace_active_part == GRACE_NULL_PART
  }

  /// Opens a fresh scan over every build run of the active partition.
  fn grace_open_build_reader(&mut self) {
    self.grace_state.grace_build_reader = None;
    let part = self.grace_state.grace_active_part;
    let schema = self.build_proj_ty.clone();
    let manager = if self.grace_state.grace_active_in_child {
      self
        .grace_state
        .grace_frame_li
        .last_mut()
        .map(|frame| &mut frame.build_spill)
    } else {
      self.grace_state.grace_build.as_mut()
    };
    if let Some(manager) = manager {
      self.grace_state.grace_build_reader = Some(manager.part_reader(part, &schema, None));
    }
  }

  /// Loads the next bounded build block of the current scan and indexes it
  /// into `grace_bucket` so probing avoids O(N*M) nested-loop key comparisons.
  async fn grace_load_build_block<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    self.grace_probe_pending = None;
    self.grace_state.grace_build_block_start = self
      .grace_state
      .grace_build_block_start
      .saturating_add(self.grace_state.grace_build_block_li.len());
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_probe_row_cursor = 0;
    let budget = (self.work_mem.max(2) / 2).max(1);
    let mut byte = 0usize;
    loop {
      let row_cnt = self.grace_state.grace_build_block_li.len();
      if row_cnt > 0 && byte.saturating_add(grace_hash_overhead(row_cnt, false)) > budget {
        break;
      }
      ctx.tick(row_cnt)?;
      let Some(row) = next_spill_row(&mut self.grace_state.grace_build_reader, ctx).await? else {
        break;
      };
      byte = byte.saturating_add(row_work_mem_byte(&row));
      self.grace_state.grace_build_block_li.push(row);
    }
    if self.grace_state.grace_build_block_li.is_empty() {
      return Ok(false);
    }
    self.grace_index_build_rows(true, ctx).await?;
    Ok(true)
  }

  /// Evaluates `key_eq` and any optional residual predicate using async replay.
  async fn grace_match_pair<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &DataRow,
    build_row: &DataRow,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    if !self.key_eq(probe_row, build_row, ctx).await? {
      return Ok(None);
    }
    let joined = self.join_row(probe_row, Some(build_row))?;
    let Some(residual) = &self.residual else {
      return Ok(Some(joined));
    };
    let keep = if self.kind == JoinKind::AntiNullAware {
      eval_row_async(ctx, |ctx| residual.test_in(&joined, ctx)).await? != Some(false)
    } else {
      eval_row_async(ctx, |ctx| residual.matches_in(&joined, ctx)).await?
    };
    Ok(keep.then_some(joined))
  }

  /// Hashes resident (`use_block == false`) or block (`use_block == true`) build
  /// rows into `grace_bucket` so probe steps run in O(1) expected hash lookup.
  async fn grace_index_build_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    use_block: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut hash_li = Vec::with_capacity(if use_block {
      self.grace_state.grace_build_block_li.len()
    } else {
      self.grace_state.grace_build_row_li.len()
    });
    let col_key = key_li_is_col(&self.build_key_li);
    let row_li = if use_block {
      &self.grace_state.grace_build_block_li
    } else {
      &self.grace_state.grace_build_row_li
    };
    for (index, row) in row_li.iter().enumerate() {
      ctx.tick(index)?;
      let hash = if col_key {
        self.hash_of_col_slice(row, &self.build_key_li)?
      } else {
        self.hash_of(row, &self.build_key_li, ctx).await?
      };
      hash_li.push(hash);
    }
    self.grace_state.grace_bucket.clear();
    self
      .grace_state
      .grace_bucket
      .push_many(&hash_li)
      .map_err(|_| Error::WorkMemExceeded)?;
    Ok(())
  }

  /// Builds an output row for a matched (`RightSemi`) or unmatched build tuple.
  fn grace_build_unmatched_row(
    &self,
    build_row: &DataRow,
    matched: bool,
  ) -> Result<Option<DataRow>> {
    if !matches!(
      (self.kind, matched),
      (JoinKind::RightSemi, true)
        | (
          JoinKind::Right | JoinKind::Full | JoinKind::RightAnti,
          false
        )
    ) {
      return Ok(None);
    }
    let mut row = if self.kind.emits_build_only() {
      Vec::with_capacity(self.build_width)
    } else {
      vec![OwnedDatum::Null; self.probe_width]
    };
    self.extend_build_row(&mut row, build_row)?;
    Ok(Some(row))
  }

  /// Emits the probe rows that found no build match in every build block.
  async fn grace_emit_unmatched_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let start = self.grace_state.grace_probe_emit_cursor;
    let probe_has_null = !self.grace_state.grace_active_in_child
      && self.grace_state.grace_active_part == GRACE_NULL_PART;
    if start == 0 && self.kind == JoinKind::AntiNullAware {
      let probe_block = take(&mut self.grace_state.grace_probe_block_li);
      let mut hit_bits = take(&mut self.grace_state.grace_probe_hit);
      let result = self
        .anti_probe_excluded_block(&probe_block, &mut hit_bits, probe_has_null, ctx)
        .await;
      self.grace_state.grace_probe_block_li = probe_block;
      self.grace_state.grace_probe_hit = hit_bits;
      result?;
    }
    let probe_len = self.grace_state.grace_probe_block_li.len();
    while self.grace_state.grace_probe_emit_cursor < probe_len {
      let index = self.grace_state.grace_probe_emit_cursor;
      ctx.tick(index)?;
      let hit = bitmap_get(&self.grace_state.grace_probe_hit, index);
      let probe_row = take(&mut self.grace_state.grace_probe_block_li[index]);
      self.grace_state.grace_probe_emit_cursor = index.saturating_add(1);
      if let Some(row) = self.grace_unmatched_probe_row(&probe_row, hit)?
        && !matches!(self.grace_out_push_row(row), GraceOutPush::More)
      {
        return Ok(true);
      }
    }
    self.grace_state.grace_probe_emit_cursor = 0;
    Ok(false)
  }

  /// Emits build rows that no probe matched once the probe side is exhausted.
  async fn grace_emit_unmatched_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<GraceBlockStep> {
    if !self.kind.tracks_build_matches() || self.parallel.suppress_unmatched_build {
      return Ok(GraceBlockStep::PartDone);
    }
    if !self.grace_state.grace_emit_started {
      self.grace_state.grace_emit_started = true;
      self.grace_state.grace_emit_build_idx = 0;
      self.grace_state.grace_build_block_li.clear();
      self.grace_state.grace_build_block_start = 0;
      self.grace_open_build_reader();
    }
    while let Some(build_row) =
      { next_spill_row(&mut self.grace_state.grace_build_reader, ctx).await? }
    {
      ctx.tick(self.grace_state.grace_emit_build_idx)?;
      let index = self.grace_state.grace_emit_build_idx;
      self.grace_state.grace_emit_build_idx =
        self.grace_state.grace_emit_build_idx.saturating_add(1);
      let hit = bitmap_get(&self.grace_state.grace_build_hit, index);
      let Some(row) = self.grace_build_unmatched_row(&build_row, hit)? else {
        continue;
      };
      if !matches!(self.grace_out_push_row(row), GraceOutPush::More)
        && let Some(chunk) = self.grace_take_out()?
      {
        return Ok(GraceBlockStep::Chunk(chunk));
      }
    }
    Ok(GraceBlockStep::PartDone)
  }
}
