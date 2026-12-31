use crate::runtime_filter::{
  IntSlice, canonical_encode_datum_into_exact, canonical_encode_into_exact, combine_int_hash,
  direct_int_hash_datum, hash_exact_int_col_batch, hash_exact_int_multi_batch,
  hash_exact_int_multi_batch_filtered, hash_unified_col_batch,
};

/// Pre-filtered column hash batch paired with whether the runtime filter ran.
type FilteredHashBatch = (Vec<Option<u64>>, bool);

/// Rows buffered per Grace partition before flushing one run file.
const GRACE_SPILL_BATCH_ROW_CNT: usize = 256;

/// Stages a partition slice and seals it once it reaches either
/// [`GRACE_SPILL_BATCH_ROW_CNT`] or its share of the effective budget.
async fn stage_grace_part<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  manager: &mut SpillManager<HioSpillDevice>,
  part_buf_li: &mut [Option<DataChunk>],
  part: u16,
  part_chunk: DataChunk,
  flush_byte: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let Some(slot) = part_buf_li.get_mut(usize::from(part)) else {
    return Ok(());
  };
  let flush = match slot.as_mut() {
    Some(existing) => {
      existing.append(&part_chunk)?;
      existing.row_len() >= GRACE_SPILL_BATCH_ROW_CNT || existing.byte_len() >= flush_byte
    }
    None => {
      let full =
        part_chunk.row_len() >= GRACE_SPILL_BATCH_ROW_CNT || part_chunk.byte_len() >= flush_byte;
      *slot = Some(part_chunk);
      full
    }
  };
  if flush && let Some(chunk) = slot.take() {
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}

/// Flushes every buffered Grace partition chunk into its spill manager.
async fn flush_grace_part_li<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  manager: &mut SpillManager<HioSpillDevice>,
  part_buf_li: &mut [Option<DataChunk>],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  for (part, slot) in part_buf_li.iter_mut().enumerate() {
    let Some(chunk) = slot.take() else {
      continue;
    };
    if chunk.is_empty() {
      continue;
    }
    let part = part as u16;
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Uses a caller-provided device for Grace build partitions.
  pub fn with_spill(mut self, spill: SpillManager<HioSpillDevice>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Uses a caller-provided device for Grace probe partitions.
  pub fn with_probe_spill(mut self, probe_spill: SpillManager<HioSpillDevice>) -> Self {
    self.probe_spill = Some(probe_spill);
    self
  }

  /// Attaches the non-equi `ON` conjuncts, evaluated on `probe || build`.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(Box::new(residual));
    self.prepare_residual_cols();
    self
  }

  /// Marks the join key collation as non-binary, disabling the runtime filter.
  pub const fn with_collation_is_binary(mut self, collation_is_binary: bool) -> Self {
    self.collation_is_binary = collation_is_binary;
    self
  }

  /// Replaces the build-side memory budget.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Limits the build columns exposed in the join output to `col_li`.
  ///
  /// Build columns read by join keys or the residual predicate stay resident
  /// for evaluation, while unreferenced payload columns are dropped before
  /// hashing and Grace partitioning.
  pub fn with_build_output_col_li(mut self, col_li: Vec<usize>) -> Self {
    self.build_out_col_li = Some(col_li);
    self
  }

  /// Sets the build output columns demanded by the parent operator.
  pub fn set_build_output_col_li(&mut self, col_li: Vec<usize>) {
    self.build_out_col_li = Some(col_li);
  }

  /// Whether the resident build chunks omit at least one original column.
  fn build_proj_active(&self) -> bool {
    self.build_keep_col_li.len() != self.build_width
  }

  /// Computes the subset of build columns retained in memory and spills.
  fn prepare_build_proj(&mut self) -> Result<()> {
    self.build_proj_ready = true;
    let Some(out_col_li) = self.build_out_col_li.as_ref() else {
      return Ok(());
    };
    let build_width = self.build_width;
    let mut mark = vec![false; build_width];
    for &col in out_col_li {
      *mark.get_mut(col).ok_or(Error::RowWidth)? = true;
    }
    // Expressions that need the original row layout keep every build column.
    if !self
      .build_key_li
      .iter()
      .all(|key| mark_key_build_col(key, &mut mark))
    {
      return Ok(());
    }
    if let Some(residual) = &self.residual
      && (self.kind.emits_build_only()
        || !mark_pred_build_col(self.probe_width, residual, &mut mark))
    {
      mark.fill(true);
    }
    let keep_col_li: Vec<usize> = mark
      .iter()
      .enumerate()
      .filter_map(|(col, keep)| keep.then_some(col))
      .collect();
    if keep_col_li.len() == build_width {
      return Ok(());
    }
    let build_ty_li = self.build_ty_li();
    let mut col_map = vec![None; build_width];
    let mut proj_ty_li = Vec::with_capacity(keep_col_li.len());
    for (stored, &orig) in keep_col_li.iter().enumerate() {
      col_map[orig] = Some(stored);
      proj_ty_li.push(*build_ty_li.get(orig).ok_or(Error::RowWidth)?);
    }
    for key in &mut self.build_key_li {
      if let ScalarExpr::Col(col) = key {
        *col = col_map
          .get(*col)
          .copied()
          .flatten()
          .ok_or(Error::RowWidth)?;
      }
    }
    self.build_keep_col_li = keep_col_li;
    self.build_col_map = col_map;
    self.build_proj_ty = proj_ty_li;
    Ok(())
  }

  /// Projects one incoming build batch onto the retained columns in `O(cols)`.
  fn project_build_chunk(&self, chunk: DataChunk) -> Result<DataChunk> {
    if !self.build_proj_active() {
      return Ok(chunk);
    }
    let (lane_li, row_cnt, sel_row_li) = chunk.take_lane_li();
    let mut slot_li: Vec<Option<ColumnVec>> = lane_li.into_iter().map(Some).collect();
    let mut out_lane_li = Vec::with_capacity(self.build_keep_col_li.len());
    for &orig in &self.build_keep_col_li {
      let lane = slot_li
        .get_mut(orig)
        .and_then(Option::take)
        .ok_or(Error::RowWidth)?;
      out_lane_li.push(lane);
    }
    DataChunk::from_lane_li(self.build_proj_ty.clone(), out_lane_li, row_cnt, sel_row_li)
  }

  /// Appends one full-width build row into join output layout.
  fn extend_build_row(&self, out: &mut DataRow, build_row: &[OwnedDatum]) -> Result<()> {
    for col in 0..self.build_width {
      let value = match self.build_col_map.get(col).copied().flatten() {
        Some(stored) => build_row.get(stored).cloned().ok_or(Error::RowWidth)?,
        None => OwnedDatum::Null,
      };
      out.push(value);
    }
    Ok(())
  }
}

impl<B: KvStore> HashJoinExec<B> {
  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if !self.build_proj_ready {
      self.prepare_build_proj()?;
    }
    let work_mem = self
      .work_mem
      .min(ctx.work_mem)
      .min(ctx.spill_budget())
      .max(1);
    self.work_mem = work_mem;
    let mut grace_build: Option<SpillManager<HioSpillDevice>> = None;
    let mut build_part_buf_li: Vec<Option<DataChunk>> =
      (0..=usize::from(GRACE_PART_CNT)).map(|_| None).collect();
    let mut pending_build = VecDeque::from(take(&mut self.parallel.fallback_build_li));
    let build_done = take(&mut self.parallel.fallback_build_done);
    loop {
      let chunk = if let Some(chunk) = pending_build.pop_front() {
        chunk
      } else if build_done {
        break;
      } else {
        let Some(chunk) = next_boxed(self.build.as_mut().ok_or(Error::RowWidth)?, ctx).await?
        else {
          break;
        };
        chunk
      };
      ctx.checkpoint().await?;
      let chunk = self.project_build_chunk(chunk)?;
      if grace_build.is_none() {
        let projected = self.projected_absorb_peak_byte(&chunk);
        if projected <= work_mem && !ctx.mem_pressure().should_spill() {
          self.absorb_build(chunk, ctx).await?;
          continue;
        }
        let mut manager = match self.spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        };
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated_li = take(&mut self.build_chunk_li);
        // Release the resident bucket, handles and match metadata before
        // partitioning so Grace buffers do not overlap the old build state.
        self.bucket.release();
        self.flat_build_keys.clear();
        self.build_byte = 0;
        self.null_build_idx_li = Vec::new();
        self.build_handle_li = Vec::new();
        self.matched = Vec::new();
        for (index, accumulated) in accumulated_li.into_iter().enumerate() {
          ctx.tick(index)?;
          self
            .partition_build(&mut manager, &mut build_part_buf_li, &accumulated, ctx)
            .await?;
        }
        self
          .partition_build(&mut manager, &mut build_part_buf_li, &chunk, ctx)
          .await?;
        grace_build = Some(manager);
        continue;
      }
      let manager = grace_build.as_mut().ok_or(Error::WorkMemExceeded)?;
      self
        .partition_build(manager, &mut build_part_buf_li, &chunk, ctx)
        .await?;
    }
    if let Some(mut build_spill) = grace_build {
      flush_grace_part_li(&mut build_spill, &mut build_part_buf_li, ctx).await?;
      self.grace_state.grace_build_any_row =
        (0..=GRACE_NULL_PART).any(|part| build_spill.part_row_cnt(part) > 0);
      self.grace_state.grace = true;
      self.grace_state.grace_build = Some(build_spill);
      self.partition_probe(ctx).await?;
      self.initialized = true;
      return Ok(());
    }
    self.prepare_flat_keys();
    self.filter = self.build_runtime_filter(work_mem, ctx).await?;
    self.push_probe_runtime_filter();
    self.initialized = true;
    Ok(())
  }
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Absorbs one build batch into the exact in-memory bucket map.
  async fn absorb_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.absorb_build_with_hash(chunk, None, ctx).await
  }

  /// Absorbs one build batch, reusing precomputed key hashes after batch validation.
  async fn absorb_build_with_hash<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    pre_hash_li: Option<Vec<Option<u64>>>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let chunk_idx = u32::try_from(self.build_chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    let row_len = chunk.row_len();
    let handle_base =
      u32::try_from(self.build_handle_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    let hash_li = match pre_hash_li {
      Some(hash_li) => hash_li,
      None => self.hash_batch(&chunk, &self.build_key_li, ctx).await?,
    };
    for (row, hash) in hash_li.iter().enumerate() {
      ctx.tick(row)?;
      if hash.is_none() {
        self.build_has_null = true;
        let idx = handle_base
          .checked_add(u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?)
          .ok_or(Error::WorkMemExceeded)?;
        self.null_build_idx_li.push(idx);
      }
    }
    self
      .bucket
      .push_many(&hash_li)
      .map_err(|_| Error::WorkMemExceeded)?;
    self.build_handle_li.reserve(row_len);
    for row in 0..row_len {
      self.build_handle_li.push(RowHandle {
        chunk: chunk_idx,
        row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
      });
    }
    if self.kind.tracks_build_matches() {
      bitmap_grow_zero(&mut self.matched, self.build_handle_li.len());
    }
    self.build_byte = self.build_byte.saturating_add(chunk_retained_byte(&chunk));
    self.build_chunk_li.push(chunk);
    Ok(())
  }

  /// Writes one build batch into its Grace partition buffers.
  async fn partition_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    part_buf_li: &mut [Option<DataChunk>],
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
    let hash_li = self.hash_batch(chunk, &self.build_key_li, ctx).await?;
    let mut part_li = take(&mut self.grace_state.grace_row_scratch);
    let result: Result<()> = async {
      grace_rows_into(&hash_li, &mut part_li, ctx)?;
      self.build_has_null |= !part_li[usize::from(GRACE_NULL_PART)].is_empty();
      for (part, row_li) in part_li.iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let part = part as u16;
        let part_chunk = chunk.select(row_li)?;
        stage_grace_part(manager, part_buf_li, part, part_chunk, flush_byte, ctx).await?;
      }
      Ok(())
    }
    .await;
    self.grace_state.grace_row_scratch = part_li;
    result
  }
}

impl<B: KvStore> HashJoinExec<B> {
  /// Partitions the probe side once; partitions are joined lazily by pull.
  async fn partition_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut probe_spill = match self.probe_spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let mut probe_part_buf_li: Vec<Option<DataChunk>> =
      (0..=usize::from(GRACE_PART_CNT)).map(|_| None).collect();
    let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
    let probe_done = take(&mut self.parallel.fallback_probe_done);
    let mut part_li = take(&mut self.grace_state.grace_row_scratch);
    let result: Result<()> = async {
      loop {
        let chunk = if let Some(chunk) = self.parallel.fallback_probe.take() {
          chunk
        } else if probe_done {
          break;
        } else {
          let Some(chunk) = next_boxed(self.probe.as_mut().ok_or(Error::RowWidth)?, ctx).await?
          else {
            break;
          };
          chunk
        };
        ctx.checkpoint().await?;
        let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
        grace_rows_into(&hash_li, &mut part_li, ctx)?;
        for (part, row_li) in part_li.iter().enumerate() {
          if row_li.is_empty() {
            continue;
          }
          let part = part as u16;
          let part_chunk = chunk.select(row_li)?;
          stage_grace_part(
            &mut probe_spill,
            &mut probe_part_buf_li,
            part,
            part_chunk,
            flush_byte,
            ctx,
          )
          .await?;
        }
      }
      Ok(())
    }
    .await;
    self.grace_state.grace_row_scratch = part_li;
    result?;
    flush_grace_part_li(&mut probe_spill, &mut probe_part_buf_li, ctx).await?;
    self.grace_state.grace_probe_has_null = probe_spill.part_row_cnt(GRACE_NULL_PART) > 0;
    self.grace_state.grace_probe_spill = Some(probe_spill);
    Ok(())
  }
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Hashes a whole batch, reusing one row buffer for expression keys.
  async fn hash_batch<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: &DataChunk,
    key_li: &[ScalarExpr],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<Option<u64>>> {
    if key_li_is_col(key_li) {
      return self.hash_batch_col(chunk, key_li);
    }
    let mut hash_li = Vec::with_capacity(chunk.row_len());
    if key_li.is_empty() {
      let hash = hash_key_bytes(&[]);
      hash_li.resize(chunk.row_len(), Some(hash));
      return Ok(hash_li);
    }
    if let [key] = key_li {
      let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
      let mut row_buf: DataRow = vec![OwnedDatum::Null; chunk.col_len()];
      for row in 0..chunk.row_len() {
        ctx.tick(row)?;
        let hash = match key {
          ScalarExpr::Col(col) => {
            let value = chunk.datum(row, *col).ok_or(Error::RowWidth)?;
            if self.exact_int_hash {
              direct_int_hash_datum(value)
            } else {
              canonical_hash_datum(value, key_ty)
            }
          }
          _ => {
            chunk.fill_row(row, &mut row_buf);
            let value = eval_row_async(ctx, |ctx| key.eval_in(&row_buf, ctx)).await?;
            if self.exact_int_hash {
              direct_int_hash_datum(value.as_datum())
            } else {
              canonical_hash_datum(value.as_datum(), key_ty)
            }
          }
        };
        hash_li.push(hash);
      }
      return Ok(hash_li);
    }
    let mut out: SmallVec<[u8; 64]> = SmallVec::new();
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    let mut row_buf: DataRow = vec![OwnedDatum::Null; chunk.col_len()];
    for row in 0..chunk.row_len() {
      ctx.tick(row)?;
      out.clear();
      let mut is_null = false;
      let mut row_ready = false;
      for (idx, key) in key_li.iter().enumerate() {
        let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
        raw.clear();
        let encoded = match key {
          ScalarExpr::Col(col) => {
            let value = chunk.datum(row, *col).ok_or(Error::RowWidth)?;
            if self.exact_int_hash {
              canonical_encode_datum_into_exact(value, key_ty, &mut raw)
            } else {
              canonical_encode_datum_into(value, key_ty, &mut raw)
            }
          }
          _ => {
            if !row_ready {
              chunk.fill_row(row, &mut row_buf);
              row_ready = true;
            }
            let value = eval_row_async(ctx, |ctx| key.eval_in(&row_buf, ctx)).await?;
            if self.exact_int_hash {
              canonical_encode_into_exact(&value, key_ty, &mut raw)
            } else {
              canonical_encode_into(&value, key_ty, &mut raw)
            }
          }
        };
        if encoded.is_none() {
          is_null = true;
          break;
        }
        if key_li.len() > 1 {
          out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        }
        out.extend_from_slice(&raw);
      }
      hash_li.push(if is_null {
        None
      } else {
        Some(hash_key_bytes(&out))
      });
    }
    Ok(hash_li)
  }

  /// Hashes a pure-column batch, pre-filtering multi-key probes on `key0` via
  /// the runtime filter so rejected rows skip reading and hashing `key1..`.
  fn hash_batch_col_filtered(
    &self,
    chunk: &DataChunk,
    key_li: &[ScalarExpr],
  ) -> Result<FilteredHashBatch> {
    let Some(filter) = &self.filter else {
      return Ok((self.hash_batch_col(chunk, key_li)?, false));
    };
    if !filter.is_enabled() || key_li.len() <= 1 {
      return Ok((self.hash_batch_col(chunk, key_li)?, false));
    }
    let Some(ScalarExpr::Col(key0_col)) = key_li.first() else {
      return Ok((self.hash_batch_col(chunk, key_li)?, false));
    };
    let row_len = chunk.row_len();
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_hashes = if self.exact_int_hash {
      hash_exact_int_col_batch(chunk, *key0_col)?
    } else {
      hash_unified_col_batch(chunk, *key0_col, key0_ty)?
    };
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if row_len <= rf_pass_buf.len() {
      filter.may_contain_opt_slice(&key0_hashes, &mut rf_pass_buf[..row_len]);
      &rf_pass_buf[..row_len]
    } else {
      rf_pass_vec.resize(row_len, true);
      filter.may_contain_opt_slice(&key0_hashes, &mut rf_pass_vec);
      rf_pass_vec.as_slice()
    };
    if self.exact_int_hash {
      let mut col_li: SmallVec<[usize; 8]> = SmallVec::with_capacity(key_li.len());
      for key in key_li {
        let ScalarExpr::Col(col) = key else {
          return Err(Error::RowWidth);
        };
        col_li.push(*col);
      }
      return Ok((
        hash_exact_int_multi_batch_filtered(chunk, &col_li, &key0_hashes, rf_pass)?,
        true,
      ));
    }
    let mut hash_li = Vec::with_capacity(row_len);
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    for row in 0..row_len {
      if !rf_pass[row] || key0_hashes[row].is_none() {
        hash_li.push(None);
        continue;
      }
      let mut hasher = IHasher::new();
      let mut is_null = false;
      for (idx, key) in key_li.iter().enumerate() {
        let ScalarExpr::Col(col) = key else {
          return Err(Error::RowWidth);
        };
        let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
        raw.clear();
        let value = chunk.datum(row, *col).ok_or(Error::RowWidth)?;
        if canonical_encode_datum_into(value, key_ty, &mut raw).is_none() {
          is_null = true;
          break;
        }
        hasher.write(&(raw.len() as u32).to_le_bytes());
        hasher.write(&raw);
      }
      hash_li.push((!is_null).then_some(hasher.finish()));
    }
    Ok((hash_li, true))
  }

  /// Hashes a whole column-keyed batch directly from typed lanes when possible.
  fn hash_batch_col(&self, chunk: &DataChunk, key_li: &[ScalarExpr]) -> Result<Vec<Option<u64>>> {
    if key_li.is_empty() {
      let hash = hash_key_bytes(&[]);
      return Ok(vec![Some(hash); chunk.row_len()]);
    }
    if let [ScalarExpr::Col(col)] = key_li {
      if self.exact_int_hash {
        return hash_exact_int_col_batch(chunk, *col);
      }
      let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
      return hash_unified_col_batch(chunk, *col, key_ty);
    }
    if self.exact_int_hash {
      let mut col_li: SmallVec<[usize; 8]> = SmallVec::with_capacity(key_li.len());
      for key in key_li {
        let ScalarExpr::Col(col) = key else {
          return Err(Error::RowWidth);
        };
        col_li.push(*col);
      }
      return hash_exact_int_multi_batch(chunk, &col_li);
    }
    let mut hash_li = Vec::with_capacity(chunk.row_len());
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    for row in 0..chunk.row_len() {
      let mut hasher = IHasher::new();
      let mut is_null = false;
      for (idx, key) in key_li.iter().enumerate() {
        let ScalarExpr::Col(col) = key else {
          return Err(Error::RowWidth);
        };
        let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
        raw.clear();
        let value = chunk.datum(row, *col).ok_or(Error::RowWidth)?;
        if canonical_encode_datum_into(value, key_ty, &mut raw).is_none() {
          is_null = true;
          break;
        }
        hasher.write(&(raw.len() as u32).to_le_bytes());
        hasher.write(&raw);
      }
      hash_li.push((!is_null).then_some(hasher.finish()));
    }
    Ok(hash_li)
  }

  /// Hashes one materialized row whose join keys are all plain columns.
  fn hash_of_col_slice(&self, row: &[OwnedDatum], key_li: &[ScalarExpr]) -> Result<Option<u64>> {
    if key_li.is_empty() {
      return Ok(Some(hash_key_bytes(&[])));
    }
    if let [ScalarExpr::Col(col)] = key_li {
      let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
      let value = row.get(*col).ok_or(Error::RowWidth)?.as_datum();
      return Ok(if self.exact_int_hash {
        direct_int_hash_datum(value)
      } else {
        canonical_hash_datum(value, key_ty)
      });
    }
    if self.exact_int_hash {
      let mut acc = 0_u64;
      for key in key_li {
        let ScalarExpr::Col(col) = key else {
          return Err(Error::RowWidth);
        };
        let value = row.get(*col).ok_or(Error::RowWidth)?.as_datum();
        let Some(elem_hash) = direct_int_hash_datum(value) else {
          return Ok(None);
        };
        acc = combine_int_hash(acc, elem_hash);
      }
      return Ok(Some(acc));
    }
    let mut hasher = IHasher::new();
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    for (idx, key) in key_li.iter().enumerate() {
      let ScalarExpr::Col(col) = key else {
        return Err(Error::RowWidth);
      };
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      raw.clear();
      let value = row.get(*col).ok_or(Error::RowWidth)?.as_datum();
      if canonical_encode_datum_into(value, key_ty, &mut raw).is_none() {
        return Ok(None);
      }
      hasher.write(&(raw.len() as u32).to_le_bytes());
      hasher.write(&raw);
    }
    Ok(Some(hasher.finish()))
  }

  /// Hashes the join key of one materialized row.
  async fn hash_of<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &[OwnedDatum],
    key_li: &[ScalarExpr],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<u64>> {
    if key_li_is_col(key_li) {
      return self.hash_of_col_slice(row, key_li);
    }
    if let [key] = key_li {
      let value = eval_row_async(ctx, |ctx| key.eval_in(row, ctx)).await?;
      if value.is_null() {
        return Ok(None);
      }
      let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
      return Ok(if self.exact_int_hash {
        direct_int_hash_datum(value.as_datum())
      } else {
        canonical_hash_datum(value.as_datum(), key_ty)
      });
    }
    let mut out: SmallVec<[u8; 64]> = SmallVec::new();
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    for (idx, key) in key_li.iter().enumerate() {
      let value = eval_row_async(ctx, |ctx| key.eval_in(row, ctx)).await?;
      if value.is_null() {
        return Ok(None);
      }
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      raw.clear();
      let encoded = if self.exact_int_hash {
        canonical_encode_into_exact(&value, key_ty, &mut raw)
      } else {
        canonical_encode_into(&value, key_ty, &mut raw)
      };
      if encoded.is_none() {
        return Ok(None);
      }
      if key_li.len() > 1 {
        out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      }
      out.extend_from_slice(&raw);
    }
    Ok(Some(hash_key_bytes(&out)))
  }
}

/// Mixes a 64-bit canonical join hash with a recursive repartition salt.
#[inline]
fn grace_salted_part(hash: u64, depth: u8) -> u16 {
  let mixed = if depth == 0 {
    hash
  } else {
    let rotated = hash.rotate_left((u32::from(depth).wrapping_mul(17)) & 63);
    splitmix64(rotated.wrapping_add(u64::from(depth).wrapping_mul(SPLITMIX_GAMMA)))
  };
  let mask = u64::from(GRACE_PART_CNT) - 1;
  (mixed & mask) as u16
}

/// Group rows in input order, reusing `rows` buffers, with a separate null partition.
fn grace_rows_into<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  hashes: &[Option<u64>],
  rows: &mut Vec<Vec<usize>>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let need = usize::from(GRACE_PART_CNT) + 1;
  if rows.len() != need {
    rows.resize_with(need, Vec::new);
  }
  for part in rows.iter_mut() {
    part.clear();
  }
  let mask = u64::from(GRACE_PART_CNT) - 1;
  for (index, hash) in hashes.iter().enumerate() {
    ctx.tick(index)?;
    let part = hash.map_or(GRACE_NULL_PART, |h| (h & mask) as u16);
    rows[usize::from(part)].push(index);
  }
  Ok(())
}
