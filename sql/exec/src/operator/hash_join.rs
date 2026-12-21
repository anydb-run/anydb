use anydb_base::ColumnView;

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
    let build_ty = build.schema().to_vec();
    let probe_ty = probe.schema().to_vec();
    Self::new_with(
      Some(build),
      Some(probe),
      JoinSpec {
        build_ty, probe_ty, build_key_li, probe_key_li, kind, out_ty,
      },
    )
  }

  /// Restarts both inputs and clears the hash table and Grace state.
  pub fn reset(&mut self) -> Result<()> {
    if let Some(build) = self.build.as_mut() {
      build.reset()?;
    }
    if let Some(probe) = self.probe.as_mut() {
      probe.reset()?;
    }
    self.build_chunk_li.clear();
    self.build_byte = 0;
    self.build_handle_li.clear();
    self.bucket.clear();
    self.flat_build_keys.clear();
    self.filter = None;
    self.matched.clear();
    self.initialized = false;
    self.emitted_unmatched = false;
    self.unmatched_emit_idx = 0;
    self.chain_tick = 0;
    self.build_has_null = false;
    self.null_build_idx_li.clear();
    self.pending_probe = None;
    self.grace_probe_pending = None;
    *self.grace_state = GraceState::default();
    *self.parallel = ParallelState::default();
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if let Some(result) = self.parallel_dispatch(ctx).await? {
      return Ok(result);
    }
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.grace_state.grace {
      return self.grace_next(ctx).await;
    }
    if let Some(mut pending) = self.pending_probe.take() {
      ctx.checkpoint().await?;
      let (out, resume) = if pending.col_fast_path {
        self.probe_chunk_col_sync(
          &pending.chunk,
          &pending.hash_li,
          pending.cursor,
          pending.rf_applied,
          ctx,
        )?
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
    let col_fast_path = self.kind != JoinKind::AntiNullAware
      && self
        .residual
        .as_deref()
        .is_none_or(predicate_batch_ready)
      && key_li_is_col(&self.probe_key_li)
      && key_li_is_col(&self.build_key_li)
      && self.probe_key_li.len() == self.build_key_li.len();
    while let Some(chunk) = next_boxed(self.probe.as_mut().ok_or(Error::RowWidth)?, ctx).await? {
      ctx.checkpoint().await?;
      if col_fast_path {
        let (hash_li, rf_applied) = self.hash_batch_col_filtered(&chunk, &self.probe_key_li)?;
        let (out, resume) =
          self.probe_chunk_col_sync(&chunk, &hash_li, ProbeCursor::START, rf_applied, ctx)?;
        if let Some(cursor) = resume {
          self.pending_probe = Some(Box::new(PendingProbe {
            chunk,
            hash_li,
            cursor,
            col_fast_path: true,
            rf_applied,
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
          rf_applied: false,
        }));
      }
      if let Some(out) = out {
        return Ok(Some(out));
      }
    }
    if self.kind.tracks_build_matches()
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
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_active = self.filter.as_ref().is_some_and(|filter| {
      filter.is_enabled()
        && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
    });
    let rf_pass = if rf_active && let Some(filter) = &self.filter {
      if self.probe_key_li.len() == 1 {
        probe_rf_slice(
          filter,
          hash_li,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else if let Some(ScalarExpr::Col(col)) = self.probe_key_li.first() {
        let key0_hashes = if self.exact_int_hash {
          hash_exact_int_col_batch(chunk, *col)?
        } else {
          hash_unified_col_batch(chunk, *col, key0_ty)?
        };
        probe_rf_slice(
          filter,
          &key0_hashes,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else {
        None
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
        let may_contain = if let Some(pass) = rf_pass {
          pass
            .get(probe_row.saturating_sub(rf_base))
            .copied()
            .unwrap_or(true)
        } else if rf_active
          && let Some(filter) = &self.filter
          && let Some(key) = self.probe_key_li.first()
        {
          let row = owned_row(chunk, probe_row)?;
          let value = eval_row_async(ctx, |ctx| key.eval_in(&row, ctx)).await?;
          filter.may_contain(&value, key0_ty)
        } else {
          true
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
        if self.kind.emits_build_only()
          && self.matched.get(index).is_some_and(|matched| *matched)
        {
          continue;
        }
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
        if short_circuit_match {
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
    rf_applied: bool,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    if self.residual.is_some() {
      return self.probe_chunk_col_sync_residual(chunk, hash_li, start, rf_applied, ctx);
    }
    let mut key_pair_li: SmallVec<[(usize, usize); 4]> =
      SmallVec::with_capacity(self.probe_key_li.len());
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key) else {
        return Err(Error::RowWidth);
      };
      key_pair_li.push((*probe_col, *build_col));
    }
    let single_key = key_pair_li.len() == 1;
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_probe_col = key_pair_li.first().map(|(probe_col, _)| *probe_col);
    let probe_only_kind = matches!(
      self.kind,
      JoinKind::Semi | JoinKind::Anti | JoinKind::RightSemi | JoinKind::RightAnti
    );
    let short_circuit_match = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut chain_tick = self.chain_tick;
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if !rf_applied
      && let Some(filter) = &self.filter
      && filter.is_enabled()
    {
      if single_key {
        probe_rf_slice(
          filter,
          hash_li,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else if let Some(col) = key0_probe_col {
        let key0_hashes = if self.exact_int_hash {
          hash_exact_int_col_batch(chunk, col)?
        } else {
          hash_unified_col_batch(chunk, col, key0_ty)?
        };
        probe_rf_slice(
          filter,
          &key0_hashes,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else {
        None
      }
    } else {
      None
    };
    let matcher = ColKeyMatcher::new(
      chunk,
      &self.build_chunk_li,
      &key_pair_li,
      &self.flat_build_keys,
    );
    let mut probe_row = start.probe_row;
    let mut resume_cursor = start.cursor;
    let mut resume_found = start.found;
    while probe_row < row_cnt {
      let (mut cursor, mut found) = if resume_cursor == EMPTY_CHAIN {
        if probe_row & 63 == 0 {
          ctx.tick(probe_row)?;
        }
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
        let may_contain = rf_pass
          .and_then(|pass| pass.get(probe_row.saturating_sub(rf_base)).copied())
          .unwrap_or(true);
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
      let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
      let probe_phys = probe_phys_u32 as usize;
      while cursor != EMPTY_CHAIN {
        if chain_tick & 63 == 0 {
          ctx.tick(chain_tick)?;
        }
        chain_tick = chain_tick.saturating_add(1);
        let index = cursor as usize;
        cursor = self.bucket.next(cursor);
        if self.kind.emits_build_only()
          && self.matched.get(index).copied().unwrap_or(false)
        {
          continue;
        }
        let handle = match matcher.try_eq_flat(probe_phys, index)? {
          Some(false) => continue,
          Some(true) => {
            let Some(handle) = self.build_handle_li.get(index).copied() else {
              continue;
            };
            handle
          }
          None => {
            let Some(handle) = self.build_handle_li.get(index).copied() else {
              continue;
            };
            let build_chunk_idx = handle.chunk as usize;
            let build_chunk = self
              .build_chunk_li
              .get(build_chunk_idx)
              .ok_or(Error::RowWidth)?;
            if !matcher.eq_row(
              probe_row,
              probe_phys,
              build_chunk_idx,
              build_chunk,
              handle.row as usize,
            )? {
              continue;
            }
            handle
          }
        };
        found = true;
        if let Some(slot) = self.matched.get_mut(index) {
          *slot = true;
        }
        if short_circuit_match {
          break;
        }
        match_buf.push_joined(probe_phys_u32, Some(handle));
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
          match_buf.push_joined(probe_phys_u32, None);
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

  /// Columnar probe path with residual filtering evaluated over candidate rows.
  ///
  /// Equi-key hits are collected per probe row up to one bounded candidate
  /// batch, gathered into only the columns referenced by the residual, and
  /// filtered with the vector mask kernel before updating match state.
  fn probe_chunk_col_sync_residual<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    rf_applied: bool,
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
    let single_key = key_pair_li.len() == 1;
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_probe_col = key_pair_li.first().map(|(probe_col, _)| *probe_col);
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
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut chain_tick = self.chain_tick;
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if !rf_applied
      && let Some(filter) = &self.filter
      && filter.is_enabled()
    {
      if single_key {
        probe_rf_slice(
          filter,
          hash_li,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else if let Some(col) = key0_probe_col {
        let key0_hashes = if self.exact_int_hash {
          hash_exact_int_col_batch(chunk, col)?
        } else {
          hash_unified_col_batch(chunk, col, key0_ty)?
        };
        probe_rf_slice(
          filter,
          &key0_hashes,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else {
        None
      }
    } else {
      None
    };
    let matcher = ColKeyMatcher::new(
      chunk,
      &self.build_chunk_li,
      &key_pair_li,
      &self.flat_build_keys,
    );
    let cand_limit = DEFAULT_CHUNK_ROW_CNT.saturating_sub(1).max(1);
    let mut cand_li = Vec::with_capacity(cand_limit.min(64));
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
            JoinKind::Anti => match_buf.push_probe_only(probe_row),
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
        let may_contain = rf_pass
          .and_then(|pass| pass.get(probe_row.saturating_sub(rf_base)).copied())
          .unwrap_or(true);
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
      let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
      let probe_phys = probe_phys_u32 as usize;
      loop {
        let mut next_cursor = cursor;
        cand_li.clear();
        while next_cursor != EMPTY_CHAIN && cand_li.len() < cand_limit {
          if chain_tick & 63 == 0 {
            ctx.tick(chain_tick)?;
          }
          chain_tick = chain_tick.saturating_add(1);
          let index = next_cursor as usize;
          next_cursor = self.bucket.next(next_cursor);
          if self.kind.emits_build_only()
            && self.matched.get(index).copied().unwrap_or(false)
          {
            continue;
          }
          let handle = match matcher.try_eq_flat(probe_phys, index)? {
            Some(false) => continue,
            Some(true) => {
              let Some(handle) = self.build_handle_li.get(index).copied() else {
                continue;
              };
              handle
            }
            None => {
              let Some(handle) = self.build_handle_li.get(index).copied() else {
                continue;
              };
              let build_chunk_idx = handle.chunk as usize;
              let build_chunk = self
                .build_chunk_li
                .get(build_chunk_idx)
                .ok_or(Error::RowWidth)?;
              if !matcher.eq_row(
                probe_row,
                probe_phys,
                build_chunk_idx,
                build_chunk,
                handle.row as usize,
              )? {
                continue;
              }
              handle
            }
          };
          cand_li.push(ResidualCandidate { index, handle });
        }
        if cand_li.is_empty() {
          if next_cursor == EMPTY_CHAIN {
            break;
          }
          cursor = next_cursor;
          continue;
        }
        let mask =
          self.residual_candidate_mask(chunk, probe_phys_u32, &cand_li, ctx)?;
        let pass_cnt = (0..cand_li.len())
          .filter(|&row| residual_mask_get(&mask, row))
          .count();
        if !match_buf.is_empty() && match_buf.len().saturating_add(pass_cnt) > cand_limit {
          self.chain_tick = chain_tick;
          let out = self.emit_match_buf(chunk, &match_buf)?;
          return Ok((
            Some(out),
            Some(ProbeCursor {
              probe_row,
              cursor,
              found,
            }),
          ));
        }
        let mut short_stop = false;
        for (row, cand) in cand_li.iter().enumerate() {
          if !residual_mask_get(&mask, row) {
            continue;
          }
          found = true;
          if let Some(slot) = self.matched.get_mut(cand.index) {
            *slot = true;
          }
          if !probe_only_kind {
            match_buf.push_joined(probe_phys_u32, Some(cand.handle));
          }
          if short_circuit_match {
            short_stop = true;
            break;
          }
        }
        if short_stop {
          break;
        }
        cursor = next_cursor;
        if cursor != EMPTY_CHAIN {
          if match_buf.len() >= cand_limit {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((
              Some(out),
              Some(ProbeCursor {
                probe_row,
                cursor,
                found,
              }),
            ));
          }
          continue;
        }
        break;
      }
      match self.kind {
        JoinKind::Semi if found => match_buf.push_probe_only(probe_row),
        JoinKind::Anti if !found => match_buf.push_probe_only(probe_row),
        JoinKind::Left | JoinKind::Full if !found => {
          match_buf.push_joined(probe_phys_u32, None);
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

  /// Precomputes the row columns read by the residual predicate.
  fn prepare_residual_cols(&mut self) {
    if let Some(pred) = self.residual.as_deref() {
      let mut mark = vec![false; self.probe_width.saturating_add(self.build_width)];
      collect_residual_row_cols(pred, &mut mark);
      self.residual_col_li = Some(
        mark
          .iter()
          .enumerate()
          .filter_map(|(col, needed)| needed.then_some(col))
          .collect(),
      );
    } else {
      self.residual_col_li = None;
    }
  }

  /// Evaluates the residual over one candidate batch without materializing rows.
  fn residual_candidate_mask<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_phys_u32: u32,
    cand_li: &[ResidualCandidate],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Vec<u64>> {
    let total_width = self
      .probe_width
      .checked_add(self.build_width)
      .ok_or(Error::RowWidth)?;
    let row_cnt = cand_li.len();
    let mut lane_map = vec![None; total_width];
    let mut lane_li = Vec::with_capacity(
      self
        .residual_col_li
        .as_ref()
        .map_or(0, Vec::len),
    );
    let mut hit_li = Vec::with_capacity(row_cnt);
    for cand in cand_li {
      let build_chunk = self
        .build_chunk_li
        .get(cand.handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let phys = chunk_phys_row_u32(build_chunk, cand.handle.row)?;
      hit_li.push(Some((cand.handle.chunk, phys)));
    }
    let probe_phys_li = vec![probe_phys_u32; row_cnt];
    let ref_col_li = self.residual_col_li.as_deref().unwrap_or(&[]);
    for &row_col in ref_col_li {
      let lane = if row_col < self.probe_width {
        let ty = probe_chunk
          .col_ty()
          .get(row_col)
          .copied()
          .ok_or(Error::RowWidth)?;
        let src = probe_chunk.lane(row_col).ok_or(Error::RowWidth)?;
        let mut dst = ColumnVec::with_capacity(ty, row_cnt);
        dst.gather_rows(src, &probe_phys_li)?;
        dst
      } else {
        let build_col = row_col.saturating_sub(self.probe_width);
        let ty = match self.build_col_map.get(build_col).copied().flatten() {
          Some(stored) => self
            .build_proj_ty
            .get(stored)
            .copied()
            .ok_or(Error::RowWidth)?,
          None => SqlType::Unknown,
        };
        let mut dst = ColumnVec::with_capacity(ty, row_cnt);
        self.gather_build_lane(&mut dst, build_col, &hit_li)?;
        dst
      };
      let lane_idx = lane_li.len();
      lane_li.push(lane);
      lane_map[row_col] = Some(lane_idx);
    }
    let view = ResidualJoinView {
      row_cnt,
      col_len: total_width,
      lane_map,
      lane_li,
    };
    let residual = self.residual.as_deref().ok_or(Error::RowWidth)?;
    if let Some(mask) = predicate_vector_mask(residual, &view, row_cnt)? {
      return Ok(mask);
    }
    let col_map = predicate_col_map(residual).and_then(|map| map);
    let mut mask = vec![0_u64; row_cnt.div_ceil(64)];
    let mut col_li = Vec::with_capacity(total_width);
    for row in 0..row_cnt {
      ctx.tick(row)?;
      col_li.clear();
      for col in 0..total_width {
        let row_col = col_map
          .as_ref()
          .and_then(|map| map.get(col))
          .copied()
          .and_then(|mapped| usize::try_from(mapped).ok())
          .unwrap_or(col);
        col_li.push(view.datum(row_col, row));
      }
      if residual.holds_with_col_li_in(&[], &col_li, ctx)? {
        residual_mask_set(&mut mask, row);
      }
    }
    Ok(mask)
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
      let matched = self.matched.get(index).copied().unwrap_or(false);
      let emit = match self.kind {
        JoinKind::RightSemi => matched,
        JoinKind::Right | JoinKind::Full | JoinKind::RightAnti => !matched,
        _ => false,
      };
      if !emit {
        continue;
      }
      let handle = self
        .build_handle_li
        .get(index)
        .copied()
        .ok_or(Error::RowWidth)?;
      handle_li.push(handle);
      if handle_li.len() >= DEFAULT_CHUNK_ROW_CNT {
        return Ok(Some(self.emit_build_tail_chunk(&handle_li)?));
      }
    }
    self.emitted_unmatched = true;
    if handle_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(self.emit_build_tail_chunk(&handle_li)?))
  }

  /// Emits one build tail batch, either build-only or NULL-padded join rows.
  fn emit_build_tail_chunk(&self, handle_li: &[RowHandle]) -> Result<DataChunk> {
    if self.kind.emits_build_only() {
      self.emit_build_only_chunk(handle_li)
    } else {
      self.emit_unmatched_build_chunk(handle_li)
    }
  }

  /// Gathers build-only output rows for `RightSemi`/`RightAnti` tail batches.
  fn emit_build_only_chunk(&self, handle_li: &[RowHandle]) -> Result<DataChunk> {
    let row_cnt = handle_li.len();
    if self.out_ty.len() != self.build_width {
      return Err(Error::RowWidth);
    }
    let mut hit_li = Vec::with_capacity(row_cnt);
    for handle in handle_li {
      let chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let phys = chunk_phys_row_u32(chunk, handle.row)?;
      hit_li.push(Some((handle.chunk, phys)));
    }
    let mut col_li = Vec::with_capacity(self.build_width);
    for (col, &ty) in self.out_ty.iter().enumerate() {
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_lane(&mut dst, col, &hit_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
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
  fn join_row(
    &self,
    probe_row: &[OwnedDatum],
    build_row: Option<&[OwnedDatum]>,
  ) -> Result<DataRow> {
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

/// Shared residual column map, or `None` for the identity layout.
type ResidualColMap = Option<Rc<Vec<u32>>>;

/// One equality candidate awaiting residual filtering.
#[derive(Clone, Copy)]
struct ResidualCandidate {
  index: usize,
  handle: RowHandle,
}

/// Sparse columnar view over gathered candidate columns in `probe || build` order.
struct ResidualJoinView {
  row_cnt: usize,
  col_len: usize,
  lane_map: Vec<Option<usize>>,
  lane_li: Vec<ColumnVec>,
}

impl ResidualJoinView {
  fn lane(&self, col: usize) -> Option<&ColumnVec> {
    self
      .lane_map
      .get(col)
      .copied()
      .flatten()
      .and_then(|index| self.lane_li.get(index))
  }

  fn datum(&self, col: usize, row: usize) -> Datum<'_> {
    self
      .lane(col)
      .and_then(|lane| lane.datum(row))
      .unwrap_or(Datum::Null)
  }
}

impl ColumnView for ResidualJoinView {
  fn row_len(&self) -> usize {
    self.row_cnt
  }

  fn col_len(&self) -> usize {
    self.col_len
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.lane(col).map(ColumnVec::ty)
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    self.lane(col).is_none_or(|lane| lane.is_null(row))
  }

  fn is_dense(&self) -> bool {
    true
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    self.lane(col)?.i32_lane()
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.lane(col)?.i64_lane()
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    self.lane(col)?.f32_lane()
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    self.lane(col)?.f64_lane()
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    self.lane(col)?.bool_at(row)
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.lane(col)?.null_word_li()
  }
}

/// Column view that applies one logical-to-row index map to `inner`.
struct ResidualMappedView<'a, V: ColumnView> {
  inner: &'a V,
  map: Option<&'a [u32]>,
}

impl<V: ColumnView> ResidualMappedView<'_, V> {
  fn map_col(&self, col: usize) -> usize {
    self
      .map
      .and_then(|map| map.get(col))
      .copied()
      .and_then(|mapped| usize::try_from(mapped).ok())
      .unwrap_or(col)
  }
}

impl<V: ColumnView> ColumnView for ResidualMappedView<'_, V> {
  fn row_len(&self) -> usize {
    self.inner.row_len()
  }

  fn col_len(&self) -> usize {
    self.inner.col_len()
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.inner.col_ty(self.map_col(col))
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    self.inner.is_null(self.map_col(col), row)
  }

  fn is_dense(&self) -> bool {
    self.inner.is_dense()
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    self.inner.i32_lane(self.map_col(col))
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.inner.i64_lane(self.map_col(col))
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    self.inner.f32_lane(self.map_col(col))
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    self.inner.f64_lane(self.map_col(col))
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    self.inner.bool_at(self.map_col(col), row)
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.inner.null_word_li(self.map_col(col))
  }
}

/// Returns all-TRUE residual selection bits for `row_cnt` rows.
fn residual_mask_all(row_cnt: usize) -> Vec<u64> {
  let word_cnt = row_cnt.div_ceil(64);
  let mut mask = vec![u64::MAX; word_cnt];
  if row_cnt > 0 && row_cnt % 64 != 0
    && let Some(last) = mask.last_mut()
  {
    *last = (1_u64 << (row_cnt % 64)) - 1;
  }
  mask
}

#[inline]
fn residual_mask_set(mask: &mut [u64], row: usize) {
  if let Some(word) = mask.get_mut(row / 64) {
    *word |= 1_u64 << (row % 64);
  }
}

#[inline]
fn residual_mask_get(mask: &[u64], row: usize) -> bool {
  mask
    .get(row / 64)
    .is_some_and(|word| word & (1_u64 << (row % 64)) != 0)
}

/// Whether one bound residual can run through the vector mask kernel.
fn residual_bound_batch_ready(bound: &BoundScalar) -> bool {
  let slot = bound.slot.as_ref();
  if !slot.outer_li.is_empty()
    || !slot.subquery_li.is_empty()
    || slot.subquery_shared.is_some()
    || slot.outer_shared.is_some()
  {
    return false;
  }
  let plan_ref = PlanIr::as_ref(&bound.plan);
  anydb_expr::is_pure_vectorizable(&plan_ref.expr, bound.expr)
    && plan_ref
      .slot_li
      .iter()
      .all(|entry| matches!(entry, Slot::Literal(_) | Slot::Param(_)))
}

fn residual_scalar_batch_ready(expr: &ScalarExpr) -> bool {
  match expr {
    ScalarExpr::Const(_) | ScalarExpr::Col(_) => true,
    ScalarExpr::Bound(bound) => residual_bound_batch_ready(bound),
    ScalarExpr::ColOffset { .. } | ScalarExpr::LaneBound(_) | ScalarExpr::Unnest(_) => false,
  }
}

fn residual_predicate_shape_ready(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => true,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => residual_scalar_batch_ready(expr),
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      residual_scalar_batch_ready(left) && residual_scalar_batch_ready(right)
    }
    Predicate::In {
      expr, value_li, ..
    } => {
      residual_scalar_batch_ready(expr)
        && value_li.iter().all(residual_scalar_batch_ready)
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => {
      pred_li.iter().all(residual_predicate_shape_ready)
    }
    Predicate::Not(inner) => residual_predicate_shape_ready(inner),
    Predicate::Bound(expr) => residual_scalar_batch_ready(expr),
  }
}

/// Returns the shared residual column map, `Some(None)` for identity columns,
/// or `None` when bounds disagree on their layout map.
fn predicate_col_map(pred: &Predicate) -> Option<ResidualColMap> {
  fn record(
    seen: &mut Option<ResidualColMap>,
    mixed: &mut bool,
    map: ResidualColMap,
  ) {
    match seen {
      None => *seen = Some(map),
      Some(previous) => {
        let same = match (previous, &map) {
          (None, None) => true,
          (Some(left), Some(right)) => left.as_slice() == right.as_slice(),
          _ => false,
        };
        if !same {
          *mixed = true;
        }
      }
    }
  }
  fn visit_scalar(
    expr: &ScalarExpr,
    seen: &mut Option<ResidualColMap>,
    mixed: &mut bool,
  ) {
    match expr {
      ScalarExpr::Const(_) => {}
      ScalarExpr::Col(_) => record(seen, mixed, None),
      ScalarExpr::Bound(bound) => record(seen, mixed, bound.slot.col_map.clone()),
      ScalarExpr::ColOffset { inner, .. } => visit_scalar(inner, seen, mixed),
      ScalarExpr::LaneBound(bound) => visit_scalar(&bound.inner, seen, mixed),
      ScalarExpr::Unnest(inner) => visit_scalar(inner, seen, mixed),
    }
  }
  fn visit(
    pred: &Predicate,
    seen: &mut Option<ResidualColMap>,
    mixed: &mut bool,
  ) {
    match pred {
      Predicate::Always(_) => {}
      Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => {
        visit_scalar(expr, seen, mixed);
      }
      Predicate::Eq(left, right)
      | Predicate::Ne(left, right)
      | Predicate::Lt(left, right)
      | Predicate::Le(left, right)
      | Predicate::Gt(left, right)
      | Predicate::Ge(left, right) => {
        visit_scalar(left, seen, mixed);
        visit_scalar(right, seen, mixed);
      }
      Predicate::In {
        expr, value_li, ..
      } => {
        visit_scalar(expr, seen, mixed);
        for value in value_li {
          visit_scalar(value, seen, mixed);
        }
      }
      Predicate::And(pred_li) | Predicate::Or(pred_li) => {
        for child in pred_li {
          visit(child, seen, mixed);
        }
      }
      Predicate::Not(inner) => visit(inner, seen, mixed),
      Predicate::Bound(expr) => visit_scalar(expr, seen, mixed),
    }
  }
  let mut seen = None;
  let mut mixed = false;
  visit(pred, &mut seen, &mut mixed);
  if mixed { None } else { Some(seen.unwrap_or(None)) }
}

fn predicate_batch_ready(pred: &Predicate) -> bool {
  predicate_col_map(pred).is_some() && residual_predicate_shape_ready(pred)
}

fn collect_plan_expr_row_cols(
  plan: &anydb_plan::PlanRef<'_>,
  root: ExprId,
  map: Option<&[u32]>,
  mark: &mut [bool],
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(col) => {
        let mapped = map
          .and_then(|map| map.get(*col as usize))
          .copied()
          .unwrap_or(*col);
        if let Some(flag) = mark.get_mut(mapped as usize) {
          *flag = true;
        }
      }
      ExprNode::Param(_) => {}
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(args) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(args) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
}

fn collect_scalar_row_cols(
  expr: &ScalarExpr,
  map: Option<&[u32]>,
  mark: &mut [bool],
) {
  match expr {
    ScalarExpr::Const(_) => {}
    ScalarExpr::Col(col) => {
      let fallback = u32::try_from(*col).unwrap_or(u32::MAX);
      let mapped = map.and_then(|map| map.get(*col)).copied().unwrap_or(fallback);
      if let Some(flag) = mark.get_mut(mapped as usize) {
        *flag = true;
      }
    }
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      collect_plan_expr_row_cols(
        &plan_ref,
        bound.expr,
        bound.slot.col_map.as_ref().map(|map| map.as_slice()),
        mark,
      );
    }
    ScalarExpr::ColOffset { inner, .. } => collect_scalar_row_cols(inner, map, mark),
    ScalarExpr::LaneBound(bound) => collect_scalar_row_cols(&bound.inner, map, mark),
    ScalarExpr::Unnest(inner) => collect_scalar_row_cols(inner, map, mark),
  }
}

fn collect_residual_row_cols(pred: &Predicate, mark: &mut [bool]) {
  match pred {
    Predicate::Always(_) => {}
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => {
      collect_scalar_row_cols(expr, None, mark);
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      collect_scalar_row_cols(left, None, mark);
      collect_scalar_row_cols(right, None, mark);
    }
    Predicate::In {
      expr, value_li, ..
    } => {
      collect_scalar_row_cols(expr, None, mark);
      for value in value_li {
        collect_scalar_row_cols(value, None, mark);
      }
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => {
      for child in pred_li {
        collect_residual_row_cols(child, mark);
      }
    }
    Predicate::Not(inner) => collect_residual_row_cols(inner, mark),
    Predicate::Bound(expr) => collect_scalar_row_cols(expr, None, mark),
  }
}

/// Evaluates a predicate over a candidate batch with the vector mask kernel.
fn predicate_vector_mask<V: ColumnView>(
  pred: &Predicate,
  view: &V,
  row_cnt: usize,
) -> Result<Option<Vec<u64>>> {
  match pred {
    Predicate::Always(value) => Ok(Some(if *value {
      residual_mask_all(row_cnt)
    } else {
      vec![0_u64; row_cnt.div_ceil(64)]
    })),
    Predicate::And(pred_li) => {
      let mut out = residual_mask_all(row_cnt);
      for child in pred_li {
        let Some(mask) = predicate_vector_mask(child, view, row_cnt)? else {
          return Ok(None);
        };
        for (acc, bits) in out.iter_mut().zip(&mask) {
          *acc &= *bits;
        }
      }
      Ok(Some(out))
    }
    Predicate::Or(pred_li) => {
      let mut out = vec![0_u64; row_cnt.div_ceil(64)];
      for child in pred_li {
        let Some(mask) = predicate_vector_mask(child, view, row_cnt)? else {
          return Ok(None);
        };
        for (acc, bits) in out.iter_mut().zip(&mask) {
          *acc |= *bits;
        }
      }
      Ok(Some(out))
    }
    Predicate::Not(inner) => {
      let Some(mask) = predicate_vector_mask(inner, view, row_cnt)? else {
        return Ok(None);
      };
      let all = residual_mask_all(row_cnt);
      Ok(Some(
        all
          .into_iter()
          .zip(mask)
          .map(|(all, bits)| all & !bits)
          .collect(),
      ))
    }
    Predicate::Bound(ScalarExpr::Bound(bound)) => {
      if !residual_bound_batch_ready(bound) {
        return Ok(None);
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      let mut expanded_li = Vec::new();
      let Some(param_li) =
        slot_aligned_param_li(&bound.slot, &plan_ref, &mut expanded_li)
      else {
        return Ok(None);
      };
      let mapped = ResidualMappedView {
        inner: view,
        map: bound.slot.col_map.as_ref().map(|map| map.as_slice()),
      };
      Ok(anydb_expr::eval_batch_mask(
        &plan_ref.expr,
        bound.expr,
        &mapped,
        &param_li,
      )?)
    }
    _ => Ok(None),
  }
}

include!("hash_join_util.rs");

include!("hash_join/emit.rs");

include!("hash_join/runtime_filter_push.rs");

include!("hash_join_build.rs");
include!("hash_join_flat.rs");
include!("hash_join_sort.rs");
include!("hash_join/parallel.rs");
