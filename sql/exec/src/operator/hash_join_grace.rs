impl<B: KvClient> HashJoinExec<B> {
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
    let part = self.grace_state.grace_part;
    self.grace_state.grace_part = part.saturating_add(1);
    let Some(mut build_spill) = self.grace_state.grace_build.take() else {
      return Ok(());
    };
    self.grace_state.grace_active_part = part;
    let budget = self.work_mem.max(1);
    let mut fits = part != GRACE_NULL_PART && build_spill.part_byte(part) <= budget;
    let min_row_byte = self
      .build_keep_col_li
      .len()
      .saturating_mul(size_of::<OwnedDatum>())
      .saturating_add(24);
    if fits && build_spill.part_row_cnt(part).saturating_mul(min_row_byte) > budget {
      fits = false;
    }
    self.grace_state.grace_build_row_li.clear();
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_matched.clear();
    self.grace_state.grace_build_row_cnt = build_spill.part_row_cnt(part);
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
    if fits {
      let schema = self.build_proj_ty.clone();
      let mut reader_li = build_spill.part_reader_li(part, &schema, None, ctx).await?;
      let mut decompressed_byte = 0usize;
      'load_part: for reader in &mut reader_li {
        while let Some(row) = reader.next_row(ctx).await? {
          ctx.checkpoint().await?;
          decompressed_byte = decompressed_byte.saturating_add(row_work_mem_byte(&row));
          if decompressed_byte > budget {
            // Stop decompressing immediately once the real resident footprint
            // crosses the budget and fall back to the bounded block pass.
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
      self.grace_state.grace_bucket.push_many(&hash_li);
      if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
        self.grace_state.grace_matched = vec![false; self.grace_state.grace_build_row_li.len()];
      } else {
        self.grace_state.grace_matched.clear();
      }
    } else if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
      // One bit per build row is enough to emit the unmatched build rows of a
      // later block pass without keeping the rows themselves resident.
      self.grace_state.grace_build_hit =
        vec![0_u64; self.grace_state.grace_build_row_cnt.div_ceil(64)];
    }
    self.grace_state.grace_build = Some(build_spill);
    self.grace_state.grace_fits = fits;
    let Some(mut probe_spill) = self.grace_state.grace_probe_spill.take() else {
      return Ok(());
    };
    let probe_schema = self.probe.schema().to_vec();
    self.grace_state.grace_probe_reader_li = probe_spill
      .part_reader_li(part, &probe_schema, None, ctx)
      .await?;
    self.grace_state.grace_probe_spill = Some(probe_spill);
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

  /// Joins one probe row against the resident partition hash table.
  async fn grace_join_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: &[OwnedDatum],
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let hash = self.hash_of(probe_row, &self.probe_key_li, ctx).await?;
    let Some(hash) = hash else {
      let null_ok = if self.kind != JoinKind::AntiNullAware {
        true
      } else {
        !self.anti_probe_excluded_spilled(probe_row, ctx).await?
      };
      match self.kind {
        JoinKind::Left | JoinKind::Full => out.push(self.join_row(probe_row, None)?),
        JoinKind::Anti => out.push(probe_row.to_vec()),
        JoinKind::AntiNullAware if null_ok => out.push(probe_row.to_vec()),
        _ => {}
      }
      return Ok(());
    };
    let mut found = false;
    if let Some(mut cursor) = self.grace_state.grace_bucket.lookup(hash) {
      let mut chain_step = 0usize;
      while cursor != EMPTY_CHAIN {
        ctx.tick(chain_step)?;
        chain_step = chain_step.saturating_add(1);
        let index = cursor as usize;
        cursor = self.grace_state.grace_bucket.next(cursor);
        let Some(build_row) = self.grace_state.grace_build_row_li.get(index) else {
          continue;
        };
        if !self.key_eq(probe_row, build_row, ctx).await? {
          continue;
        }
        let row = self.join_row(probe_row, Some(build_row))?;
        // `eval_row_async` matches the non-grace path: a residual that
        // triggers `SequenceRefill` or `AdvisoryLockWait` refills the token
        // or waits and replays instead of surfacing the wait as an error.
        if let Some(residual) = &self.residual
          && !eval_row_async(ctx, |ctx| residual.matches_in(&row, ctx)).await?
        {
          continue;
        }
        found = true;
        if let Some(slot) = self.grace_state.grace_matched.get_mut(index) {
          *slot = true;
        }
        if matches!(
          self.kind,
          JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
        ) {
          break;
        }
        out.push(row);
      }
    }
    match self.kind {
      JoinKind::Semi if found => out.push(probe_row.to_vec()),
      JoinKind::Anti if !found => out.push(probe_row.to_vec()),
      JoinKind::AntiNullAware if !found => {
        if !self.anti_probe_excluded_spilled(probe_row, ctx).await? {
          out.push(probe_row.to_vec());
        }
      }
      JoinKind::Left | JoinKind::Full if !found => {
        out.push(self.join_row(probe_row, None)?);
      }
      _ => {}
    }
    Ok(())
  }

  /// Streams one Grace partition without materializing either oversized side.
  async fn grace_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if !self.grace_state.grace_part_active {
        if self.grace_state.grace_part > GRACE_NULL_PART {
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
        while out.len() < DEFAULT_CHUNK_ROW_CNT {
          ctx.tick(out.len())?;
          let Some(probe_row) = self.grace_probe_row(ctx).await? else {
            break;
          };
          self.grace_join_probe(&probe_row, &mut out, ctx).await?;
        }
        if !out.is_empty() {
          return Ok(Some(DataChunk::from_owned_row_li(
            self.out_ty.clone(),
            out,
          )?));
        }
        if matches!(self.kind, JoinKind::Right | JoinKind::Full)
          && self.grace_state.grace_emit_build_idx < self.grace_state.grace_build_row_li.len()
        {
          while self.grace_state.grace_emit_build_idx < self.grace_state.grace_build_row_li.len()
            && out.len() < DEFAULT_CHUNK_ROW_CNT
          {
            ctx.tick(self.grace_state.grace_emit_build_idx)?;
            let index = self.grace_state.grace_emit_build_idx;
            self.grace_state.grace_emit_build_idx =
              self.grace_state.grace_emit_build_idx.saturating_add(1);
            if self
              .grace_state
              .grace_matched
              .get(index)
              .copied()
              .unwrap_or(false)
            {
              continue;
            }
            if let Some(build_row) = self.grace_state.grace_build_row_li.get(index) {
              let mut row = vec![OwnedDatum::Null; self.probe_width];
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
      ) && self
        .grace_state
        .grace_probe_hit
        .get(pi)
        .copied()
        .unwrap_or(false);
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
            Some(residual) => eval_row_async(ctx, |ctx| residual.matches_in(&joined, ctx)).await?,
            None => true,
          };
          keep.then_some(joined)
        }
      };
      if let Some(joined) = matched {
        if let Some(slot) = self.grace_state.grace_probe_hit.get_mut(pi) {
          *slot = true;
        }
        self.grace_mark_build(self.grace_state.grace_build_block_start.saturating_add(bi));
        if !matches!(
          self.kind,
          JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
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
    self.grace_open_build_reader(ctx).await?;
    let budget = (self.work_mem.max(2) / 2).max(1);
    let mut byte = 0usize;
    while byte <= budget {
      ctx.tick(self.grace_state.grace_probe_block_li.len())?;
      let Some(row) = self.grace_probe_row(ctx).await? else {
        break;
      };
      byte = byte.saturating_add(row_work_mem_byte(&row));
      self.grace_state.grace_probe_block_li.push(row);
      self.grace_state.grace_probe_hit.push(false);
    }
    Ok(!self.grace_state.grace_probe_block_li.is_empty())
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
    if let Some(manager) = self.grace_state.grace_build.as_mut() {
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
    for index in 0..self.grace_state.grace_probe_block_li.len() {
      ctx.tick(index)?;
      let hit = self
        .grace_state
        .grace_probe_hit
        .get(index)
        .copied()
        .unwrap_or(false);
      let probe_row = take(&mut self.grace_state.grace_probe_block_li[index]);
      match self.kind {
        JoinKind::Semi if hit => self.grace_state.grace_out_li.push(probe_row),
        JoinKind::Anti if !hit => self.grace_state.grace_out_li.push(probe_row),
        JoinKind::AntiNullAware if !hit => {
          if !self.anti_probe_excluded_spilled(&probe_row, ctx).await? {
            self.grace_state.grace_out_li.push(probe_row);
          }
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
    if !matches!(self.kind, JoinKind::Right | JoinKind::Full) {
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
      if self.grace_build_hit_at(index) {
        continue;
      }
      let mut row = vec![OwnedDatum::Null; self.probe_width];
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

  fn grace_mark_build(&mut self, index: usize) {
    let word = index / 64;
    let bit = index % 64;
    if let Some(slot) = self.grace_state.grace_build_hit.get_mut(word) {
      *slot |= 1_u64 << bit;
    }
  }

  fn grace_build_hit_at(&self, index: usize) -> bool {
    self
      .grace_state
      .grace_build_hit
      .get(index / 64)
      .is_some_and(|word| word & (1_u64 << (index % 64)) != 0)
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

  fn grace_finish_part(&mut self) {
    let finished_part = self.grace_state.grace_active_part;
    if self.kind != JoinKind::AntiNullAware
      && let Some(build_spill) = self.grace_state.grace_build.as_mut()
    {
      build_spill.drop_part(finished_part);
    }
    if let Some(probe_spill) = self.grace_state.grace_probe_spill.as_mut() {
      probe_spill.drop_part(finished_part);
    }
    self.grace_state.grace_build_row_li.clear();
    self.grace_state.grace_bucket.clear();
    self.grace_state.grace_matched.clear();
    self.grace_state.grace_probe_reader_li.clear();
    self.grace_state.grace_probe_cursor = 0;
    self.grace_state.grace_probe_block_li.clear();
    self.grace_state.grace_probe_hit.clear();
    self.grace_state.grace_probe_row_cursor = 0;
    self.grace_state.grace_probe_done = false;
    self.grace_state.grace_build_block_li.clear();
    self.grace_state.grace_build_block_start = 0;
    self.grace_state.grace_build_row_cursor = 0;
    self.grace_state.grace_build_reader_li.clear();
    self.grace_state.grace_build_reader_cursor = 0;
    self.grace_state.grace_build_hit.clear();
    self.grace_state.grace_emit_started = false;
    self.grace_state.grace_out_li.clear();
    self.grace_state.grace_out_cursor = 0;
    self.grace_state.grace_part_active = false;
  }

  /// Whether some spilled build row is TRUE or UNKNOWN against a `NOT IN` probe.
  async fn anti_probe_excluded_spilled<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let Some(mut build_spill) = self.grace_state.grace_build.take() else {
      return Ok(false);
    };
    let result = self
      .anti_probe_excluded_scan(&mut build_spill, probe_row, ctx)
      .await;
    self.grace_state.grace_build = Some(build_spill);
    result
  }

  async fn anti_probe_excluded_scan<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    build_spill: &mut SpillManager<SpillBackend>,
    probe_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let schema = self.build_proj_ty.clone();
    let mut scan_step = 0usize;
    for part in 0..=GRACE_NULL_PART {
      let mut reader_li = build_spill.part_reader_li(part, &schema, None, ctx).await?;
      for reader in &mut reader_li {
        while let Some(build_row) = reader.next_row(ctx).await? {
          ctx.tick(scan_step)?;
          scan_step = scan_step.saturating_add(1);
          if self.null_unknown(probe_row, &build_row, ctx).await? {
            return Ok(true);
          }
        }
      }
    }
    Ok(false)
  }
}
