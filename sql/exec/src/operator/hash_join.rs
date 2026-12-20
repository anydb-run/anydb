impl<B: KvClient> HashJoinExec<B> {
  /// Creates the operator.
  pub fn new(
    build: Box<PhysExec<B>>,
    probe: Box<PhysExec<B>>,
    build_key_li: Vec<ScalarExpr>,
    probe_key_li: Vec<ScalarExpr>,
    kind: JoinKind,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let build_width = build.schema().len();
    let probe_width = probe.schema().len();
    let build_proj_ty = build.schema().to_vec();
    let build_col_map = (0..build_width).map(Some).collect();
    let key_ty_li = key_type_li(&build_key_li, build.schema());
    let probe_ty_li = key_type_li(&probe_key_li, probe.schema());
    let exact_int_hash = !key_ty_li.is_empty()
      && key_ty_li.len() == probe_ty_li.len()
      && key_ty_li
        .iter()
        .zip(&probe_ty_li)
        .all(|(build_ty, probe_ty)| is_integer_type(*build_ty) && is_integer_type(*probe_ty));
    Self {
      out_ty,
      build,
      probe,
      build_key_li,
      probe_key_li,
      kind,
      build_width,
      probe_width,
      build_keep_col_li: (0..build_width).collect(),
      build_col_map,
      build_proj_ty,
      build_out_col_li: None,
      build_proj_ready: false,
      key_ty_li,
      residual: None,
      collation_is_binary: true,
      work_mem: 64 * 1024 * 1024,
      build_chunk_li: Vec::new(),
      build_handle_li: Vec::new(),
      bucket: FlatHashTable::new(0),
      exact_int_hash,
      filter: None,
      matched: Vec::new(),
      initialized: false,
      emitted_unmatched: false,
      unmatched_emit_idx: 0,
      chain_tick: 0,
      build_has_null: false,
      null_build_idx_li: Vec::new(),
      pending_probe: None,
      grace_state: Box::new(GraceState::default()),
      spill: None,
      probe_spill: None,
    }
  }

  /// Restarts both inputs and clears the hash table and Grace state.
  pub fn reset(&mut self) -> Result<()> {
    self.build.reset()?;
    self.probe.reset()?;
    self.build_chunk_li.clear();
    self.build_handle_li.clear();
    self.bucket.clear();
    self.filter = None;
    self.matched.clear();
    self.initialized = false;
    self.emitted_unmatched = false;
    self.unmatched_emit_idx = 0;
    self.chain_tick = 0;
    self.build_has_null = false;
    self.null_build_idx_li.clear();
    self.pending_probe = None;
    *self.grace_state = GraceState::default();
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.grace_state.grace {
      return self.grace_next(ctx).await;
    }
    if let Some(mut pending) = self.pending_probe.take() {
      ctx.checkpoint().await?;
      let (out, resume) = if pending.col_fast_path {
        self.probe_chunk_col_sync(&pending.chunk, &pending.hash_li, pending.cursor, ctx)?
      } else {
        self
          .probe_chunk_general(&pending.chunk, &pending.hash_li, pending.cursor, ctx)
          .await?
      };
      if let Some(cursor) = resume {
        pending.cursor = cursor;
        self.pending_probe = Some(pending);
      }
      if let Some(out) = out {
        return Ok(Some(out));
      }
    }
    let col_fast_path = self.residual.is_none()
      && self.kind != JoinKind::AntiNullAware
      && key_li_is_col(&self.probe_key_li)
      && key_li_is_col(&self.build_key_li)
      && self.probe_key_li.len() == self.build_key_li.len();
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      if col_fast_path {
        let hash_li = self.hash_batch_col(&chunk, &self.probe_key_li)?;
        let (out, resume) =
          self.probe_chunk_col_sync(&chunk, &hash_li, ProbeCursor::START, ctx)?;
        if let Some(cursor) = resume {
          self.pending_probe = Some(Box::new(PendingProbe {
            chunk,
            hash_li,
            cursor,
            col_fast_path: true,
          }));
        }
        if let Some(out) = out {
          return Ok(Some(out));
        }
        continue;
      }
      let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
      let (out, resume) = self
        .probe_chunk_general(&chunk, &hash_li, ProbeCursor::START, ctx)
        .await?;
      if let Some(cursor) = resume {
        self.pending_probe = Some(Box::new(PendingProbe {
          chunk,
          hash_li,
          cursor,
          col_fast_path: false,
        }));
      }
      if let Some(out) = out {
        return Ok(Some(out));
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full)
      && !self.emitted_unmatched
      && let Some(chunk) = self.next_unmatched_build(ctx)?
    {
      return Ok(Some(chunk));
    }
    Ok(None)
  }

  /// General probe path supporting expression keys, residual predicates and
  /// `AntiNullAware` three-valued `NULL` semantics.
  ///
  /// Collects match indices into a batch bounded by [`DEFAULT_CHUNK_ROW_CNT`]
  /// before gathering output columns, and returns a resume cursor if the probe
  /// chunk overflows one output batch.
  async fn probe_chunk_general<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    let probe_only_kind = matches!(
      self.kind,
      JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
    );
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut probe_row = start.probe_row;
    let mut resume_cursor = start.cursor;
    let mut resume_found = start.found;
    while probe_row < row_cnt {
      let (mut cursor, mut found) = if resume_cursor == EMPTY_CHAIN {
        ctx.tick(probe_row)?;
        let hash = hash_li.get(probe_row).copied().flatten();
        let Some(hash) = hash else {
          let null_ok = self.kind != JoinKind::AntiNullAware
            || !self
              .anti_probe_excluded_chunk(chunk, probe_row, ctx)
              .await?;
          match self.kind {
            JoinKind::Left | JoinKind::Full => {
              let phys = resolve_probe_phys(sel_li, probe_row)?;
              match_buf.push_joined(phys, None);
            }
            JoinKind::Anti => {
              match_buf.push_probe_only(probe_row);
            }
            // A multi-column `NOT IN` probe with a `NULL` key still passes when
            // every build row has a definitely unequal non-null column.
            JoinKind::AntiNullAware if null_ok => {
              match_buf.push_probe_only(probe_row);
            }
            _ => {}
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        };
        if let Some(filter) = &self.filter
          && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
        {
          let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
          let may_contain = if self.probe_key_li.len() == 1 {
            filter.may_contain_hash(hash)
          } else {
            match self.probe_key_li.first() {
              Some(ScalarExpr::Col(col)) => chunk
                .datum(probe_row, *col)
                .is_none_or(|key| filter.may_contain_datum(key, key0_ty)),
              Some(key) => {
                let row = owned_row(chunk, probe_row)?;
                let value = eval_row_async(ctx, |ctx| key.eval_in(&row, ctx)).await?;
                filter.may_contain(&value, key0_ty)
              }
              None => true,
            }
          };
          if !may_contain {
            match self.kind {
              JoinKind::Left | JoinKind::Full => {
                let phys = resolve_probe_phys(sel_li, probe_row)?;
                match_buf.push_joined(phys, None);
              }
              JoinKind::Anti | JoinKind::AntiNullAware => {
                match_buf.push_probe_only(probe_row);
              }
              _ => {}
            }
            probe_row = probe_row.saturating_add(1);
            if match_buf.is_full() {
              let out = self.emit_match_buf(chunk, &match_buf)?;
              return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
            }
            continue;
          }
        }
        (self.bucket.lookup(hash).unwrap_or(EMPTY_CHAIN), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = EMPTY_CHAIN;
        resume_found = false;
        state
      };
      while cursor != EMPTY_CHAIN {
        ctx.tick(self.chain_tick)?;
        self.chain_tick = self.chain_tick.saturating_add(1);
        let index = cursor as usize;
        cursor = self.bucket.next(cursor);
        let Some(handle) = self.build_handle_li.get(index).copied() else {
          continue;
        };
        let build_chunk = self
          .build_chunk_li
          .get(handle.chunk as usize)
          .ok_or(Error::RowWidth)?;
        let build_row = handle.row as usize;
        if !self
          .key_eq_chunk(chunk, probe_row, build_chunk, build_row, ctx)
          .await?
        {
          continue;
        }
        if let Some(residual) = &self.residual {
          let joined = self.joined_row(chunk, probe_row, build_chunk, build_row)?;
          let keep = eval_row_async(ctx, |ctx| residual.matches_in(&joined, ctx)).await?;
          if !keep {
            continue;
          }
        }
        found = true;
        if let Some(slot) = self.matched.get_mut(index) {
          *slot = true;
        }
        if probe_only_kind {
          break;
        }
        let phys = resolve_probe_phys(sel_li, probe_row)?;
        match_buf.push_joined(phys, Some(handle));
        if match_buf.is_full() {
          let out = self.emit_match_buf(chunk, &match_buf)?;
          let resume = if cursor != EMPTY_CHAIN {
            Some(ProbeCursor {
              probe_row,
              cursor,
              found: true,
            })
          } else {
            ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt)
          };
          return Ok((Some(out), resume));
        }
      }
      match self.kind {
        JoinKind::Semi if found => match_buf.push_probe_only(probe_row),
        JoinKind::Anti if !found => match_buf.push_probe_only(probe_row),
        JoinKind::AntiNullAware if !found => {
          if !self.null_conflict_chunk(chunk, probe_row, ctx).await? {
            match_buf.push_probe_only(probe_row);
          }
        }
        JoinKind::Left | JoinKind::Full if emit_unmatched_probe && !found => {
          let phys = resolve_probe_phys(sel_li, probe_row)?;
          match_buf.push_joined(phys, None);
        }
        _ => {}
      }
      probe_row = probe_row.saturating_add(1);
      if match_buf.is_full() {
        let out = self.emit_match_buf(chunk, &match_buf)?;
        return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
      }
    }
    if match_buf.is_empty() {
      return Ok((None, None));
    }
    Ok((Some(self.emit_match_buf(chunk, &match_buf)?), None))
  }

  /// Synchronous probe fast path for pure-column equi-joins without residual
  /// predicates or three-valued `NOT IN` NULL semantics.
  ///
  /// Eliminates the inner-loop `.await` state machine, collects bounded match
  /// index batches up to [`DEFAULT_CHUNK_ROW_CNT`], and gathers output columns
  /// in column-major order without per-row `datum_li_into` or cell dispatch.
  fn probe_chunk_col_sync<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    let mut key_pair_li: SmallVec<[(usize, usize); 4]> =
      SmallVec::with_capacity(self.probe_key_li.len());
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key) else {
        return Err(Error::RowWidth);
      };
      key_pair_li.push((*probe_col, *build_col));
    }
    let single_key = if let [(probe_col, build_col)] = key_pair_li.as_slice() {
      Some((*probe_col, *build_col))
    } else {
      None
    };
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_probe_col = key_pair_li.first().map(|(probe_col, _)| *probe_col);
    let probe_only_kind = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut chain_tick = self.chain_tick;
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if single_key.is_some()
      && let Some(filter) = &self.filter
      && filter.is_enabled()
      && let Some(rf_hashes) = hash_li.get(rf_base..row_cnt.min(hash_li.len()))
    {
      if rf_hashes.len() <= rf_pass_buf.len() {
        filter.may_contain_opt_slice(rf_hashes, &mut rf_pass_buf[..rf_hashes.len()]);
        Some(&rf_pass_buf[..rf_hashes.len()])
      } else {
        rf_pass_vec.resize(rf_hashes.len(), true);
        filter.may_contain_opt_slice(rf_hashes, &mut rf_pass_vec);
        Some(rf_pass_vec.as_slice())
      }
    } else {
      None
    };
    let mut probe_row = start.probe_row;
    let mut resume_cursor = start.cursor;
    let mut resume_found = start.found;
    while probe_row < row_cnt {
      let (mut cursor, mut found) = if resume_cursor == EMPTY_CHAIN {
        ctx.tick(probe_row)?;
        let Some(hash) = hash_li.get(probe_row).copied().flatten() else {
          match self.kind {
            JoinKind::Left | JoinKind::Full => {
              let phys = resolve_probe_phys(sel_li, probe_row)?;
              match_buf.push_joined(phys, None);
            }
            JoinKind::Anti => {
              match_buf.push_probe_only(probe_row);
            }
            _ => {}
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        };
        let may_contain = if let Some(pass) = rf_pass {
          pass
            .get(probe_row.saturating_sub(rf_base))
            .copied()
            .unwrap_or(true)
        } else if single_key.is_none()
          && let Some(filter) = &self.filter
          && let Some(col) = key0_probe_col
        {
          chunk
            .datum(probe_row, col)
            .is_none_or(|key| filter.may_contain_datum(key, key0_ty))
        } else {
          true
        };
        if !may_contain {
          if emit_unmatched_probe {
            let phys = resolve_probe_phys(sel_li, probe_row)?;
            match_buf.push_joined(phys, None);
          } else if self.kind == JoinKind::Anti {
            match_buf.push_probe_only(probe_row);
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        }
        (self.bucket.lookup(hash).unwrap_or(EMPTY_CHAIN), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = EMPTY_CHAIN;
        resume_found = false;
        state
      };
      while cursor != EMPTY_CHAIN {
        ctx.tick(chain_tick)?;
        chain_tick = chain_tick.saturating_add(1);
        let index = cursor as usize;
        cursor = self.bucket.next(cursor);
        let Some(handle) = self.build_handle_li.get(index).copied() else {
          continue;
        };
        let build_chunk = self
          .build_chunk_li
          .get(handle.chunk as usize)
          .ok_or(Error::RowWidth)?;
        let build_row = handle.row as usize;
        let matched = if let Some((probe_col, build_col)) = single_key {
          let left = chunk.datum(probe_row, probe_col).ok_or(Error::RowWidth)?;
          let right = build_chunk
            .datum(build_row, build_col)
            .ok_or(Error::RowWidth)?;
          datum_eq(left, right)
        } else {
          let mut eq = true;
          for &(probe_col, build_col) in &key_pair_li {
            let left = chunk.datum(probe_row, probe_col).ok_or(Error::RowWidth)?;
            let right = build_chunk
              .datum(build_row, build_col)
              .ok_or(Error::RowWidth)?;
            if !datum_eq(left, right) {
              eq = false;
              break;
            }
          }
          eq
        };
        if !matched {
          continue;
        }
        found = true;
        if let Some(slot) = self.matched.get_mut(index) {
          *slot = true;
        }
        if probe_only_kind {
          break;
        }
        let phys = resolve_probe_phys(sel_li, probe_row)?;
        match_buf.push_joined(phys, Some(handle));
        if match_buf.is_full() {
          self.chain_tick = chain_tick;
          let out = self.emit_match_buf(chunk, &match_buf)?;
          let resume = if cursor != EMPTY_CHAIN {
            Some(ProbeCursor {
              probe_row,
              cursor,
              found: true,
            })
          } else {
            ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt)
          };
          return Ok((Some(out), resume));
        }
      }
      match self.kind {
        JoinKind::Semi if found => match_buf.push_probe_only(probe_row),
        JoinKind::Anti if !found => match_buf.push_probe_only(probe_row),
        JoinKind::Left | JoinKind::Full if !found => {
          let phys = resolve_probe_phys(sel_li, probe_row)?;
          match_buf.push_joined(phys, None);
        }
        _ => {}
      }
      probe_row = probe_row.saturating_add(1);
      if match_buf.is_full() {
        self.chain_tick = chain_tick;
        let out = self.emit_match_buf(chunk, &match_buf)?;
        return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
      }
    }
    self.chain_tick = chain_tick;
    if match_buf.is_empty() {
      return Ok((None, None));
    }
    Ok((Some(self.emit_match_buf(chunk, &match_buf)?), None))
  }

  /// Emits the unmatched build rows of a `RIGHT`/`FULL` tail in bounded
  /// batches, resuming from the scan cursor instead of materializing one
  /// chunk the size of the whole build side.
  fn next_unmatched_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let mut handle_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT.min(self.build_handle_li.len()));
    while self.unmatched_emit_idx < self.build_handle_li.len() {
      ctx.tick(self.unmatched_emit_idx)?;
      let index = self.unmatched_emit_idx;
      self.unmatched_emit_idx = self.unmatched_emit_idx.saturating_add(1);
      if self.matched.get(index).copied().unwrap_or(true) {
        continue;
      }
      let handle = self
        .build_handle_li
        .get(index)
        .copied()
        .ok_or(Error::RowWidth)?;
      handle_li.push(handle);
      if handle_li.len() >= DEFAULT_CHUNK_ROW_CNT {
        return Ok(Some(self.emit_unmatched_build_chunk(&handle_li)?));
      }
    }
    self.emitted_unmatched = true;
    if handle_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(self.emit_unmatched_build_chunk(&handle_li)?))
  }

  /// Materializes one `probe || build` row only for a residual predicate.
  fn joined_row(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build_chunk: &DataChunk,
    build_row: usize,
  ) -> Result<DataRow> {
    let mut out = Vec::with_capacity(self.probe_width.saturating_add(self.build_width));
    for col in 0..self.probe_width {
      out.push(probe_chunk.owned(probe_row, col).ok_or(Error::RowWidth)?);
    }
    for col in 0..self.build_width {
      out.push(
        self
          .build_owned(build_chunk, build_row, col)
          .unwrap_or(OwnedDatum::Null),
      );
    }
    Ok(out)
  }

  /// Whether two join keys read from their lanes are exactly equal.
  ///
  /// The hash is a lossy bucket selector, so equality compares the evaluated
  /// values instead of their canonical hash encoding.
  async fn key_eq_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build_chunk: &DataChunk,
    build_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if key_li_is_col(&self.probe_key_li) && key_li_is_col(&self.build_key_li) {
      for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
        let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key)
        else {
          return Err(Error::RowWidth);
        };
        let left = probe_chunk
          .datum(probe_row, *probe_col)
          .ok_or(Error::RowWidth)?;
        let right = build_chunk
          .datum(build_row, *build_col)
          .ok_or(Error::RowWidth)?;
        if !datum_eq(left, right) {
          return Ok(false);
        }
      }
      return Ok(true);
    }
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_join_key_of(probe_chunk, probe_row, probe_key, ctx).await?;
      let right = eval_join_key_of(build_chunk, build_row, build_key, ctx).await?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Whether a `NOT IN` probe is UNKNOWN against one build row.
  ///
  /// A row comparison is `NULL` when some column pair is `NULL` and no column
  /// pair is unequal, so a multi-column build row containing `NULL` only
  /// constrains probes that equal every non-null column.
  async fn null_unknown<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    build_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_row_async(ctx, |ctx| probe_key.eval_in(probe_row, ctx)).await?;
      let right = eval_row_async(ctx, |ctx| build_key.eval_in(build_row, ctx)).await?;
      if left.is_null() || right.is_null() {
        continue;
      }
      if cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Whether a `NULL`-key probe is excluded by a multi-column `NOT IN`.
  ///
  /// A probe passes only when every build row has at least one non-null
  /// column pair that differs; any row comparison that is TRUE or UNKNOWN
  /// excludes it.
  async fn anti_probe_excluded_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let probe = owned_row(probe_chunk, probe_row)?;
    for (index, handle) in self.build_handle_li.iter().enumerate() {
      ctx.tick(index)?;
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx).await? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Whether any resident `NULL`-key build row makes the probe UNKNOWN.
  async fn null_conflict_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if self.null_build_idx_li.is_empty() {
      return Ok(false);
    }
    let probe = owned_row(probe_chunk, probe_row)?;
    for (step, index) in self.null_build_idx_li.iter().enumerate() {
      ctx.tick(step)?;
      let Some(handle) = self.build_handle_li.get(*index as usize) else {
        continue;
      };
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx).await? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Materializes one joined row for the row-based Grace spill path.
  fn join_row(&self, probe_row: &[OwnedDatum], build_row: Option<&[OwnedDatum]>) -> Result<DataRow> {
    let mut out = Vec::with_capacity(probe_row.len().saturating_add(self.build_width));
    out.extend_from_slice(probe_row);
    match build_row {
      Some(row) => self.extend_build_row(&mut out, row)?,
      None => out.extend(repeat_n(OwnedDatum::Null, self.build_width)),
    }
    Ok(out)
  }

  async fn key_eq<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    build_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if key_li_is_col(&self.probe_key_li) && key_li_is_col(&self.build_key_li) {
      for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
        let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key)
        else {
          return Err(Error::RowWidth);
        };
        let left = probe_row.get(*probe_col).ok_or(Error::RowWidth)?.as_datum();
        let right = build_row.get(*build_col).ok_or(Error::RowWidth)?.as_datum();
        if !datum_eq(left, right) {
          return Ok(false);
        }
      }
      return Ok(true);
    }
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_row_async(ctx, |ctx| probe_key.eval_in(probe_row, ctx)).await?;
      let right = eval_row_async(ctx, |ctx| build_key.eval_in(build_row, ctx)).await?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }
}

impl<B: KvClient> ExecutorMeta for HashJoinExec<B> {
  fn name(&self) -> &'static str {
    "HashJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Evaluates one join key of a selected row with the replay guard.
///
/// A plain column key reads its lane without owning the row; every other
/// shape materializes the row once and evaluates through the async entry so
/// sequence and advisory replays stay cooperative.
async fn eval_join_key_of<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  chunk: &DataChunk,
  row: usize,
  key: &ScalarExpr,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match key {
    ScalarExpr::Col(col) => chunk.owned(row, *col).ok_or(Error::RowWidth),
    _ => {
      let owned = owned_row(chunk, row)?;
      eval_row_async(ctx, |ctx| key.eval_in(&owned, ctx)).await
    }
  }
}

include!("hash_join_util.rs");

include!("hash_join/emit.rs");

include!("hash_join/runtime_filter_push.rs");

include!("hash_join_build.rs");

include!("hash_join_flat.rs");

include!("hash_join_sort.rs");
