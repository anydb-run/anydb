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
    let (mut active_frame, part, active_depth, in_child, mut active_build, mut active_probe) =
      if let Some(mut frame) = self.grace_state.grace_frame_li.pop() {
        let p = frame.part_cursor;
        frame.part_cursor = p.saturating_add(1);
        let d = frame.depth;
        let mut tmp = frame.build_spill.fresh().ok_or(Error::WorkMemExceeded)?;
        swap(&mut tmp, &mut frame.build_spill);
        let ap = frame.probe_spill.take();
        (Some(frame), p, d, true, tmp, ap)
      } else {
        let p = self.grace_state.grace_part;
        self.grace_state.grace_part = p.saturating_add(1);
        let Some(ab) = self.grace_state.grace_build.take() else {
          return Ok(());
        };
        let ap = self.grace_state.grace_probe_spill.take();
        (None, p, 0, false, ab, ap)
      };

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
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_matched.clear();
    self.grace_state.grace_build_global_idx_li.clear();
    self.grace_state.grace_build_row_cnt = build_cnt;
    self.grace_state.grace_build_hit.clear();
    self.grace_state.grace_emit_build_idx = 0;
    self.grace_state.grace_emit_started = false;
    self.grace_state.grace_probe_block_li.clear();
    self.grace_state.grace_probe_hit.clear();
    self.grace_state.grace_probe_row_cursor = 0;
    self.grace_state.grace_probe_done = false;
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_build_block_start = 0;
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_build_reader_li.clear();
    self.grace_state.grace_build_reader_cursor = 0;
    self.grace_state.grace_out_li.clear();
    self.grace_state.grace_out_cursor = 0;

    let mut decompressed_byte = 0usize;
    if fits {
      let schema = self.build_proj_ty.clone();
      let mut reader_li = active_build.part_reader_li(part, &schema, None, ctx).await?;
      'load_part: for reader in &mut reader_li {
        while let Some(row) = reader.next_row(ctx).await? {
          ctx.checkpoint().await?;
          decompressed_byte = decompressed_byte.saturating_add(row_work_mem_byte(&row));
          if decompressed_byte > budget {
            self.grace_state.grace_build_row_li.clear();
            fits = false;
            break 'load_part;
          }
          self.grace_state.grace_build_row_li.push(row);
        }
      }
      drop(reader_li);
    }

    if fits {
      let row_cnt = self.grace_state.grace_build_row_li.len();
      let hash_byte = row_cnt
        .saturating_mul(size_of::<Option<u64>>())
        .saturating_add(FlatHashTable::estimate_peak_byte(row_cnt))
        .saturating_add(if self.kind.tracks_build_matches() {
          row_cnt.div_ceil(8)
        } else {
          0
        });
      if decompressed_byte.saturating_add(hash_byte) > budget {
        self.grace_state.grace_build_row_li.clear();
        fits = false;
      }
    }
    if !fits && can_hash_part && active_depth < MAX_GRACE_SPLIT_DEPTH && active_build.device().is_some()
    {
      self.restore_parent_frame(active_frame, active_build, active_probe);
      if self
        .grace_try_split_active(part, active_depth, in_child, ctx)
        .await?
      {
        return Ok(());
      }
      // Fallback if device vanished between checks.
      let (f, b, p) = if in_child {
        let mut frame = self.grace_state.grace_frame_li.pop().ok_or(Error::RowWidth)?;
        let mut tmp = frame.build_spill.fresh().ok_or(Error::WorkMemExceeded)?;
        swap(&mut tmp, &mut frame.build_spill);
        let ap = frame.probe_spill.take();
        (Some(frame), tmp, ap)
      } else {
        (
          None,
          self.grace_state.grace_build.take().ok_or(Error::WorkMemExceeded)?,
          self.grace_state.grace_probe_spill.take(),
        )
      };
      active_frame = f;
      active_build = b;
      active_probe = p;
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
      } else if let Some(slot) = self
        .parallel
        .remote_grace_idx_li
        .get_mut(usize::from(part))
      {
        self.grace_state.grace_build_global_idx_li = take(slot);
      }
    }

    if fits {
      let col_key = key_li_is_col(&self.build_key_li);
      let mut hash_li = Vec::with_capacity(self.grace_state.grace_build_row_li.len());
      for index in 0..self.grace_state.grace_build_row_li.len() {
        ctx.tick(index)?;
        let row = self
          .grace_state
          .grace_build_row_li
          .get(index)
          .ok_or(Error::RowWidth)?;
        let hash = if col_key {
          self.hash_of_col_slice(row, &self.build_key_li)?
        } else {
          self.hash_of(row, &self.build_key_li, ctx).await?
        };
        hash_li.push(hash);
      }
      self.grace_state.grace_bucket.push_many(&hash_li)?;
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
    if let Some(p_spill) = active_probe.as_mut() {
      self.grace_state.grace_probe_reader_li =
        p_spill.part_reader_li(part, &probe_schema, None, ctx).await?;
    } else {
      self.grace_state.grace_probe_reader_li.clear();
    }
    self.restore_parent_frame(active_frame, active_build, active_probe);
    self.grace_state.grace_fits = fits;
    self.grace_state.grace_probe_cursor = 0;
    self.grace_state.grace_part_active = true;
    Ok(())
  }

  /// Reads the next probe row of the active partition.
  async fn grace_probe_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    while let Some(reader) = self
      .grace_state
      .grace_probe_reader_li
      .get_mut(self.grace_state.grace_probe_cursor)
    {
      if let Some(row) = reader.next_row(ctx).await? {
        return Ok(Some(row));
      }
      self.grace_state.grace_probe_cursor = self.grace_state.grace_probe_cursor.saturating_add(1);
    }
    Ok(None)
  }

  /// Advances one resident-partition probe row across a paused duplicate
  /// chain. Returns `true` after saving the cursor at a batch boundary.
  async fn grace_probe_resume<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    state: &mut GraceProbePending,
    out: &mut Vec<DataRow>,
    out_byte: &mut usize,
    out_budget: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let probe_only_kind = matches!(
      self.kind,
      JoinKind::Semi
        | JoinKind::Anti
        | JoinKind::AntiNullAware
        | JoinKind::RightSemi
        | JoinKind::RightAnti
    );
    let short_circuit_match = matches!(
      self.kind,
      JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
    );
    while state.cursor != EMPTY_CHAIN {
      ctx.tick(out.len())?;
      let index = state.cursor as usize;
      state.cursor = self.grace_state.grace_bucket.next(state.cursor);
      let Some(build_row) = self.grace_state.grace_build_row_li.get(index) else {
        continue;
      };
      if self.kind.emits_build_only()
        && bitmap_get(&self.grace_state.grace_matched, index)
      {
        continue;
      }
      if !self.key_eq(&state.probe_row, build_row, ctx).await? {
        continue;
      }
      let row = self.join_row(&state.probe_row, Some(build_row))?;
      // `eval_row_async` matches the non-grace path: a residual that
      // triggers `SequenceRefill` or `AdvisoryLockWait` refills the token
      // or waits and replays instead of surfacing the wait as an error.
      if let Some(residual) = &self.residual {
        let keep = if self.kind == JoinKind::AntiNullAware {
          eval_row_async(ctx, |ctx| residual.test_in(&row, ctx)).await? != Some(false)
        } else {
          eval_row_async(ctx, |ctx| residual.matches_in(&row, ctx)).await?
        };
        if !keep {
          continue;
        }
      }
      state.found = true;
      bitmap_set(&mut self.grace_state.grace_matched, index);
      self.grace_mark_remote_matched(index);
      if short_circuit_match {
        break;
      }
      if probe_only_kind {
        continue;
      }
      *out_byte = out_byte.saturating_add(row_work_mem_byte(&row));
      out.push(row);
      if out.len() >= DEFAULT_CHUNK_ROW_CNT || *out_byte >= out_budget {
        return Ok(true);
      }
    }
    let emit_probe = |out: &mut Vec<DataRow>, out_byte: &mut usize, row: DataRow| {
      *out_byte = out_byte.saturating_add(row_work_mem_byte(&row));
      out.push(row);
    };
    match self.kind {
      JoinKind::Semi if state.found => emit_probe(out, out_byte, state.probe_row.clone()),
      JoinKind::Anti if !state.found => emit_probe(out, out_byte, state.probe_row.clone()),
      JoinKind::AntiNullAware if !state.found => {
        if !self
          .anti_probe_excluded_spilled(&state.probe_row, false, ctx)
          .await?
        {
          emit_probe(out, out_byte, state.probe_row.clone());
        }
      }
      JoinKind::Left | JoinKind::Full if !state.found => {
        emit_probe(out, out_byte, self.join_row(&state.probe_row, None)?);
      }
      _ => {}
    }
    Ok(false)
  }

  /// Joins one probe row against the resident partition hash table, returning
  /// a resumable cursor when the duplicate chain hits the output boundary.
  async fn grace_join_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: DataRow,
    out: &mut Vec<DataRow>,
    out_byte: &mut usize,
    out_budget: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<GraceProbePending>> {
    let hash = self.hash_of(&probe_row, &self.probe_key_li, ctx).await?;
    let Some(hash) = hash else {
      let null_ok = if self.kind != JoinKind::AntiNullAware {
        true
      } else {
        !self.anti_probe_excluded_spilled(&probe_row, true, ctx).await?
      };
      let row = match self.kind {
        JoinKind::Left | JoinKind::Full => Some(self.join_row(&probe_row, None)?),
        JoinKind::Anti => Some(probe_row),
        JoinKind::AntiNullAware if null_ok => Some(probe_row),
        _ => None,
      };
      if let Some(row) = row {
        *out_byte = out_byte.saturating_add(row_work_mem_byte(&row));
        out.push(row);
      }
      return Ok(None);
    };
    let cursor = self
      .grace_state
      .grace_bucket
      .lookup(hash)
      .unwrap_or(EMPTY_CHAIN);
    let mut state = GraceProbePending {
      probe_row,
      cursor,
      found: false,
    };
    if self
      .grace_probe_resume(&mut state, out, out_byte, out_budget, ctx)
      .await?
    {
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
        if self.grace_state.grace_frame_li.is_empty() && self.grace_state.grace_part > GRACE_NULL_PART
        {
          self.grace_state.grace_build = None;
          self.grace_state.grace_probe_spill = None;
          self.grace_state.grace_build_row_li.clear();
          self.grace_state.grace_probe_reader_li.clear();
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
        while out.len() < DEFAULT_CHUNK_ROW_CNT && out_byte < out_budget {
          ctx.tick(out.len())?;
          if let Some(mut state) = self.grace_probe_pending.take() {
            let paused = self
              .grace_probe_resume(&mut state, &mut out, &mut out_byte, out_budget, ctx)
              .await?;
            if paused {
              self.grace_probe_pending = Some(state);
              break;
            }
          } else {
            let Some(probe_row) = self.grace_probe_row(ctx).await? else {
              break;
            };
            if let Some(state) = self
              .grace_join_probe(probe_row, &mut out, &mut out_byte, out_budget, ctx)
              .await?
            {
              self.grace_probe_pending = Some(Box::new(state));
              break;
            }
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
            && out.len() < DEFAULT_CHUNK_ROW_CNT
          {
            ctx.tick(self.grace_state.grace_emit_build_idx)?;
            let index = self.grace_state.grace_emit_build_idx;
            self.grace_state.grace_emit_build_idx =
              self.grace_state.grace_emit_build_idx.saturating_add(1);
            let matched = bitmap_get(&self.grace_state.grace_matched, index);
            let emit = match self.kind {
              JoinKind::RightSemi => matched,
              JoinKind::Right | JoinKind::Full | JoinKind::RightAnti => !matched,
              _ => false,
            };
            if !emit {
              continue;
            }
            if let Some(build_row) = self.grace_state.grace_build_row_li.get(index) {
              let mut row = if self.kind.emits_build_only() {
                Vec::with_capacity(self.build_width)
              } else {
                vec![OwnedDatum::Null; self.probe_width]
              };
              self.extend_build_row(&mut row, build_row)?;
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

  /// Advances the bounded block nested-loop pass by one step.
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
    // Single-key NULL probe rows in `GRACE_NULL_PART` can never satisfy equi-key
    // equality, so skip scanning build blocks for `key_eq` and resolve `NOT IN`
    // exclusion directly via `grace_emit_unmatched_probe`.
    if self.skip_null_part_block_key_eq() {
      self.grace_emit_unmatched_probe(ctx).await?;
      self.grace_state.grace_probe_block_li.clear();
      self.grace_state.grace_probe_hit.clear();
      return Ok(GraceBlockStep::Continue);
    }
    let need_build_block = self.grace_state.grace_build_block_li.is_empty()
      || self.grace_state.grace_build_row_cursor >= self.grace_state.grace_build_block_li.len();
    if need_build_block && !self.grace_load_build_block(ctx).await? {
      self.grace_emit_unmatched_probe(ctx).await?;
      self.grace_state.grace_probe_block_li.clear();
      self.grace_state.grace_probe_hit.clear();
      return Ok(GraceBlockStep::Continue);
    }
    let probe_len = self.grace_state.grace_probe_block_li.len();
    let build_len = self.grace_state.grace_build_block_li.len();
    let mut pair_step = 0usize;
    while self.grace_state.grace_build_row_cursor < build_len {
      ctx.tick(pair_step)?;
      pair_step = pair_step.saturating_add(1);
      if self.grace_state.grace_probe_row_cursor >= probe_len {
        self.grace_state.grace_probe_row_cursor = 0;
        self.grace_state.grace_build_row_cursor =
          self.grace_state.grace_build_row_cursor.saturating_add(1);
        continue;
      }
      let pi = self.grace_state.grace_probe_row_cursor;
      let bi = self.grace_state.grace_build_row_cursor;
      let already_hit = matches!(
        self.kind,
        JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
      ) && bitmap_get(&self.grace_state.grace_probe_hit, pi);
      if already_hit {
        self.grace_state.grace_probe_row_cursor =
          self.grace_state.grace_probe_row_cursor.saturating_add(1);
        continue;
      }
      let matched = {
        let Some(probe_row) = self.grace_state.grace_probe_block_li.get(pi) else {
          self.grace_state.grace_probe_row_cursor =
            self.grace_state.grace_probe_row_cursor.saturating_add(1);
          continue;
        };
        let Some(build_row) = self.grace_state.grace_build_block_li.get(bi) else {
          self.grace_state.grace_build_row_cursor =
            self.grace_state.grace_build_row_cursor.saturating_add(1);
          continue;
        };
        if !self.key_eq(probe_row, build_row, ctx).await? {
          None
        } else {
          let joined = self.join_row(probe_row, Some(build_row))?;
          let keep = match &self.residual {
            // Same replay semantics as the resident path above.
            Some(residual) if self.kind == JoinKind::AntiNullAware => {
              eval_row_async(ctx, |ctx| residual.test_in(&joined, ctx)).await? != Some(false)
            }
            Some(residual) => eval_row_async(ctx, |ctx| residual.matches_in(&joined, ctx)).await?,
            None => true,
          };
          keep.then_some(joined)
        }
      };
      if let Some(joined) = matched {
        bitmap_set(&mut self.grace_state.grace_probe_hit, pi);
        let build_idx = self.grace_state.grace_build_block_start.saturating_add(bi);
        bitmap_set(&mut self.grace_state.grace_build_hit, build_idx);
        self.grace_mark_remote_matched(build_idx);
        if !matches!(
          self.kind,
          JoinKind::Semi
            | JoinKind::Anti
            | JoinKind::AntiNullAware
            | JoinKind::RightSemi
            | JoinKind::RightAnti
        ) {
          self.grace_state.grace_out_li.push(joined);
        }
      }
      self.grace_state.grace_probe_row_cursor =
        self.grace_state.grace_probe_row_cursor.saturating_add(1);
      if self.grace_state.grace_out_li.len() >= DEFAULT_CHUNK_ROW_CNT {
        let Some(chunk) = self.grace_take_out()? else {
          return Ok(GraceBlockStep::Continue);
        };
        return Ok(GraceBlockStep::Chunk(chunk));
      }
    }
    Ok(GraceBlockStep::Continue)
  }

  /// Loads one bounded probe block and restarts the build scan for it.
  async fn grace_load_probe_block<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    self.grace_state.grace_probe_block_li.clear();
    self.grace_state.grace_probe_hit.clear();
    self.grace_state.grace_probe_row_cursor = 0;
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_build_block_start = 0;
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_build_reader_cursor = 0;
    if !self.skip_null_part_block_key_eq() {
      self.grace_open_build_reader(ctx).await?;
    }
    let budget = (self.work_mem.max(2) / 2).max(1);
    let mut byte = 0usize;
    while byte <= budget {
      ctx.tick(self.grace_state.grace_probe_block_li.len())?;
      let Some(row) = self.grace_probe_row(ctx).await? else {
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
    self.kind == JoinKind::AntiNullAware
      && self.build_key_li.len() == 1
      && !self.grace_state.grace_active_in_child
      && self.grace_state.grace_active_part == GRACE_NULL_PART
  }

  /// Opens a fresh scan over every build run of the active partition.
  async fn grace_open_build_reader<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.grace_state.grace_build_reader_li.clear();
    self.grace_state.grace_build_reader_cursor = 0;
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
      self.grace_state.grace_build_reader_li =
        manager.part_reader_li(part, &schema, None, ctx).await?;
    }
    Ok(())
  }

  /// Reads the next build row of the current bounded scan.
  async fn grace_build_next_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    while let Some(reader) = self
      .grace_state
      .grace_build_reader_li
      .get_mut(self.grace_state.grace_build_reader_cursor)
    {
      if let Some(row) = reader.next_row(ctx).await? {
        return Ok(Some(row));
      }
      self.grace_state.grace_build_reader_cursor =
        self.grace_state.grace_build_reader_cursor.saturating_add(1);
    }
    Ok(None)
  }

  /// Loads the next bounded build block of the current scan.
  async fn grace_load_build_block<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    self.grace_state.grace_build_block_start = self
      .grace_state
      .grace_build_block_start
      .saturating_add(self.grace_state.grace_build_block_li.len());
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_probe_row_cursor = 0;
    let budget = (self.work_mem.max(2) / 2).max(1);
    let mut byte = 0usize;
    while byte <= budget {
      ctx.tick(self.grace_state.grace_build_block_li.len())?;
      let Some(row) = self.grace_build_next_row(ctx).await? else {
        break;
      };
      byte = byte.saturating_add(row_work_mem_byte(&row));
      self.grace_state.grace_build_block_li.push(row);
    }
    Ok(!self.grace_state.grace_build_block_li.is_empty())
  }

  /// Emits the probe rows that found no build match in every build block.
  async fn grace_emit_unmatched_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let probe_has_null =
      !self.grace_state.grace_active_in_child && self.grace_state.grace_active_part == GRACE_NULL_PART;
    if self.kind == JoinKind::AntiNullAware {
      let probe_block = take(&mut self.grace_state.grace_probe_block_li);
      let mut hit_bits = take(&mut self.grace_state.grace_probe_hit);
      let result = self
        .anti_probe_excluded_block(&probe_block, &mut hit_bits, probe_has_null, ctx)
        .await;
      self.grace_state.grace_probe_block_li = probe_block;
      self.grace_state.grace_probe_hit = hit_bits;
      result?;
    }
    for index in 0..self.grace_state.grace_probe_block_li.len() {
      ctx.tick(index)?;
      let hit = bitmap_get(&self.grace_state.grace_probe_hit, index);
      let probe_row = take(&mut self.grace_state.grace_probe_block_li[index]);
      match self.kind {
        JoinKind::Semi if hit => self.grace_state.grace_out_li.push(probe_row),
        JoinKind::Anti | JoinKind::AntiNullAware if !hit => {
          self.grace_state.grace_out_li.push(probe_row);
        }
        JoinKind::Left | JoinKind::Full if !hit => {
          let row = self.join_row(&probe_row, None)?;
          self.grace_state.grace_out_li.push(row);
        }
        _ => {}
      }
    }
    Ok(())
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
      self.grace_state.grace_build_reader_cursor = 0;
      self.grace_open_build_reader(ctx).await?;
    }
    while let Some(build_row) = self.grace_build_next_row(ctx).await? {
      ctx.tick(self.grace_state.grace_emit_build_idx)?;
      let index = self.grace_state.grace_emit_build_idx;
      self.grace_state.grace_emit_build_idx =
        self.grace_state.grace_emit_build_idx.saturating_add(1);
      let hit = bitmap_get(&self.grace_state.grace_build_hit, index);
      let emit = match self.kind {
        JoinKind::RightSemi => hit,
        JoinKind::Right | JoinKind::Full | JoinKind::RightAnti => !hit,
        _ => false,
      };
      if !emit {
        continue;
      }
      let mut row = if self.kind.emits_build_only() {
        Vec::with_capacity(self.build_width)
      } else {
        vec![OwnedDatum::Null; self.probe_width]
      };
      self.extend_build_row(&mut row, &build_row)?;
      self.grace_state.grace_out_li.push(row);
      if self.grace_state.grace_out_li.len() >= DEFAULT_CHUNK_ROW_CNT {
        let Some(chunk) = self.grace_take_out()? else {
          continue;
        };
        return Ok(GraceBlockStep::Chunk(chunk));
      }
    }
    Ok(GraceBlockStep::PartDone)
  }

  fn grace_take_out(&mut self) -> Result<Option<DataChunk>> {
    let Some(row_li) = take_row_slice(
      &mut self.grace_state.grace_out_li,
      &mut self.grace_state.grace_out_cursor,
    ) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      row_li,
    )?))
  }
}
