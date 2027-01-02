use anydb_base::ColumnView;

impl<B: KvStore> HashJoinExec<B> {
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
        build_ty,
        probe_ty,
        build_key_li,
        probe_key_li,
        kind,
        out_ty,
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
    self.build_hash_li.clear();
    self.build_hash_byte = 0;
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
    if let Some(scratch) = self.residual_scratch.as_mut() {
      scratch.reset();
    }
    *self.grace_state = GraceState::default();
    *self.parallel = ParallelState::default();
    Ok(())
  }

  fn release_spill_on_abort(&mut self) {
    if let Some(spill) = self.spill.as_mut() {
      spill.clear();
    }
    if let Some(probe_spill) = self.probe_spill.as_mut() {
      probe_spill.clear();
    }
    *self.grace_state = GraceState::default();
    self.parallel_cleanup();
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let result = self.next_chunk_inner(ctx).await;
    if let Err(err) = &result
      && matches!(err, Error::Canceled | Error::Timeout(_))
    {
      self.release_spill_on_abort();
    }
    result
  }

  async fn next_chunk_inner<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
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
      && self.residual.as_deref().is_none_or(predicate_batch_ready)
      && key_li_is_col(&self.probe_key_li)
      && key_li_is_col(&self.build_key_li)
      && self.probe_key_li.len() == self.build_key_li.len();
    loop {
      let chunk = if let Some(chunk) = self.parallel.fallback_probe.take() {
        chunk
      } else if self.parallel.fallback_probe_done {
        break;
      } else {
        let Some(chunk) = next_boxed(self.probe.as_mut().ok_or(Error::RowWidth)?, ctx).await?
        else {
          self.parallel.fallback_probe_done = true;
          break;
        };
        chunk
      };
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
}

impl<B: ExecBackend> HashJoinExec<B> {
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
      let (mut cursor, mut found) = if resume_cursor.is_done() {
        ctx.tick(probe_row)?;
        let hash = hash_li[probe_row];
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
          pass[probe_row - rf_base]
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
        (self.bucket.chain_cursor(hash), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = ChainCursor::empty();
        resume_found = false;
        state
      };
      while !cursor.is_done() {
        ctx.tick(self.chain_tick)?;
        self.chain_tick = self.chain_tick.saturating_add(1);
        let Some(index) = cursor.next_in(&self.bucket) else {
          break;
        };
        let index = index as usize;
        let handle = self.build_handle_li[index];
        let build_chunk = &self.build_chunk_li[handle.chunk as usize];
        let build_row = handle.row as usize;
        if self.kind.emits_build_only() && bitmap_get(&self.matched, index) {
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
          let keep = if self.kind == JoinKind::AntiNullAware {
            eval_row_async(ctx, |ctx| residual.test_in(&joined, ctx)).await? != Some(false)
          } else {
            eval_row_async(ctx, |ctx| residual.matches_in(&joined, ctx)).await?
          };
          if !keep {
            continue;
          }
        }
        found = true;
        if self.kind.tracks_build_matches() {
          bitmap_set(&mut self.matched, index);
        }
        if short_circuit_match {
          break;
        }
        let phys = resolve_probe_phys(sel_li, probe_row)?;
        match_buf.push_joined(phys, Some(handle));
        if match_buf.is_full() {
          let out = self.emit_match_buf(chunk, &match_buf)?;
          let resume = if !cursor.is_done() {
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
}

impl<B: ExecBackend> HashJoinExec<B> {
  fn push_build_chunk_and_hash(&mut self, chunk: DataChunk, hash_li: Vec<Option<u64>>) {
    self.build_byte = self.build_byte.saturating_add(chunk_retained_byte(&chunk));
    self.build_hash_byte = self
      .build_hash_byte
      .saturating_add(hash_li.capacity().saturating_mul(size_of::<Option<u64>>()));
    self.build_chunk_li.push(chunk);
    self.build_hash_li.push(hash_li);
  }

  fn release_build_hash_li(&mut self) {
    self.build_hash_li = Vec::new();
    self.build_hash_byte = 0;
  }

  fn take_build_hash_li(&mut self) -> Vec<Vec<Option<u64>>> {
    self.build_hash_byte = 0;
    take(&mut self.build_hash_li)
  }

  /// Retained build-side bytes from resident chunks, handles, hash chains and
  /// match metadata, maintained in `O(1)` from vector capacities.
  fn resident_build_byte(&self) -> usize {
    self
      .build_byte
      .saturating_add(self.build_hash_byte)
      .saturating_add(
        self
          .build_hash_li
          .capacity()
          .saturating_mul(size_of::<Vec<Option<u64>>>()),
      )
      .saturating_add(
        self
          .build_handle_li
          .capacity()
          .saturating_mul(size_of::<RowHandle>()),
      )
      .saturating_add(
        self
          .build_chunk_li
          .capacity()
          .saturating_mul(size_of::<DataChunk>()),
      )
      .saturating_add(self.bucket.heap_bytes())
      .saturating_add(self.flat_build_keys.byte())
      .saturating_add(self.matched.capacity().saturating_mul(size_of::<u64>()))
      .saturating_add(
        self
          .null_build_idx_li
          .capacity()
          .saturating_mul(size_of::<u32>()),
      )
  }

  /// Conservative resident peak after absorbing `chunk`, including capacity
  /// growth and the transient old/new hash-table arrays during a grow.
  fn projected_absorb_peak_byte(&self, chunk: &DataChunk) -> usize {
    let row_cnt = chunk.row_len();
    let handle_cap = grown_vec_cap(
      self.build_handle_li.capacity(),
      self.build_handle_li.len(),
      row_cnt,
    );
    let chunk_cap = grown_vec_cap(self.build_chunk_li.capacity(), self.build_chunk_li.len(), 1);
    let hash_outer_cap = grown_vec_cap(self.build_hash_li.capacity(), self.build_hash_li.len(), 1);
    let next_hash_byte = row_cnt.saturating_mul(size_of::<Option<u64>>());
    let matched_cap = if self.kind.tracks_build_matches() {
      let next_words = self
        .build_handle_li
        .len()
        .saturating_add(row_cnt)
        .div_ceil(64);
      let add_words = next_words.saturating_sub(self.matched.len());
      grown_vec_cap(self.matched.capacity(), self.matched.len(), add_words)
    } else {
      self.matched.capacity()
    };
    let null_cap = grown_vec_cap(
      self.null_build_idx_li.capacity(),
      self.null_build_idx_li.len(),
      row_cnt,
    );
    self
      .build_byte
      .saturating_add(chunk_retained_byte(chunk))
      .saturating_add(self.build_hash_byte)
      .saturating_add(next_hash_byte)
      .saturating_add(hash_outer_cap.saturating_mul(size_of::<Vec<Option<u64>>>()))
      .saturating_add(handle_cap.saturating_mul(size_of::<RowHandle>()))
      .saturating_add(chunk_cap.saturating_mul(size_of::<DataChunk>()))
      .saturating_add(self.bucket.peak_after_push_byte(row_cnt))
      .saturating_add(matched_cap.saturating_mul(size_of::<u64>()))
      .saturating_add(null_cap.saturating_mul(size_of::<u32>()))
  }
}

impl<B: ExecBackend> ExecutorMeta for HashJoinExec<B> {
  fn name(&self) -> &'static str {
    "HashJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

include!("probe.rs");
include!("build.rs");
include!("residual.rs");

include!("../hash_join_util.rs");

include!("emit.rs");

include!("runtime_filter_push.rs");

include!("../hash_join_build.rs");
include!("../hash_join_sort.rs");
include!("parallel.rs");
