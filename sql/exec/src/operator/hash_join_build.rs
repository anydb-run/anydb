use crate::runtime_filter::{
  IntSlice, canonical_encode_datum_into_exact, canonical_encode_into_exact, combine_int_hash,
  direct_int_hash_datum, hash_exact_int_col_batch, hash_exact_int_multi_batch,
  hash_exact_int_multi_batch_filtered, hash_unified_col_batch,
};

/// Pre-filtered column hash batch paired with whether the runtime filter ran.
type FilteredHashBatch = (Vec<Option<u64>>, bool);

/// Rows buffered per Grace partition before flushing one run file.
const GRACE_SPILL_BATCH_ROW_CNT: usize = 256;

/// Stages a partition slice and seals it once it reaches [`GRACE_SPILL_BATCH_ROW_CNT`].
async fn stage_grace_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  part_buf_li: &mut [Option<DataChunk>],
  part: u16,
  part_chunk: DataChunk,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let Some(slot) = part_buf_li.get_mut(usize::from(part)) else {
    return Ok(());
  };
  let flush = match slot.as_mut() {
    Some(existing) => {
      existing.append(&part_chunk)?;
      existing.row_len() >= GRACE_SPILL_BATCH_ROW_CNT
    }
    None => {
      let full = part_chunk.row_len() >= GRACE_SPILL_BATCH_ROW_CNT;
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
async fn flush_grace_part_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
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
    let Ok(part) = u16::try_from(part) else {
      continue;
    };
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}

impl<B: KvClient> HashJoinExec<B> {
  /// Uses a caller-provided device for Grace build partitions.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Uses a caller-provided device for Grace probe partitions.
  pub fn with_probe_spill(mut self, probe_spill: SpillManager<SpillBackend>) -> Self {
    self.probe_spill = Some(probe_spill);
    self
  }

  /// Attaches the non-equi `ON` conjuncts, evaluated on `probe || build`.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(Box::new(residual));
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
      if let Some(slot) = mark.get_mut(col) {
        *slot = true;
      }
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
      && !mark_pred_build_col(self.probe_width, residual, &mut mark)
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
    let build_ty_li = self.build.schema().to_vec();
    let mut col_map = vec![None; build_width];
    let mut proj_ty_li = Vec::with_capacity(keep_col_li.len());
    for (stored, &orig) in keep_col_li.iter().enumerate() {
      col_map[orig] = Some(stored);
      proj_ty_li.push(build_ty_li.get(orig).copied().unwrap_or(SqlType::Unknown));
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

  /// Projects one incoming build batch onto the retained build columns.
  fn project_build_chunk(&self, chunk: DataChunk) -> Result<DataChunk> {
    if !self.build_proj_active() {
      return Ok(chunk);
    }
    let row_len = chunk.row_len();
    let mut col_li = Vec::with_capacity(self.build_keep_col_li.len());
    for &orig in &self.build_keep_col_li {
      let mut values = Vec::with_capacity(row_len);
      for row in 0..row_len {
        values.push(chunk.owned(row, orig).ok_or(Error::RowWidth)?);
      }
      col_li.push(values);
    }
    DataChunk::from_column(self.build_proj_ty.clone(), col_li)
  }

  /// Copies one original build column value from a stored build chunk.
  fn build_owned(&self, chunk: &DataChunk, row: usize, col: usize) -> Option<OwnedDatum> {
    let stored = (*self.build_col_map.get(col)?)?;
    chunk.owned(row, stored)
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

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if !self.build_proj_ready {
      self.prepare_build_proj()?;
    }
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    self.work_mem = work_mem;
    let mut build_byte = 0usize;
    let mut grace_build: Option<SpillManager<SpillBackend>> = None;
    let mut build_part_buf_li: Vec<Option<DataChunk>> =
      (0..=usize::from(GRACE_PART_CNT)).map(|_| None).collect();
    while let Some(chunk) = next_boxed(&mut self.build, ctx).await? {
      ctx.checkpoint().await?;
      let chunk = self.project_build_chunk(chunk)?;
      let incoming_byte = estimate_chunk_byte(&chunk);
      if grace_build.is_none() {
        if build_byte.saturating_add(incoming_byte) <= work_mem
          && !ctx.mem_pressure().should_spill()
        {
          build_byte = build_byte.saturating_add(incoming_byte);
          self.absorb_build(chunk, ctx).await?;
          continue;
        }
        let mut manager = match self.spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        };
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated_li = take(&mut self.build_chunk_li);
        // Drop the partial in-memory bucket map before Grace partitioning.
        self.bucket.clear();
        self.null_build_idx_li.clear();
        self.build_handle_li.clear();
        for (index, accumulated) in accumulated_li.iter().enumerate() {
          ctx.tick(index)?;
          self
            .partition_build(&mut manager, &mut build_part_buf_li, accumulated, ctx)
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
      self.grace_state.grace = true;
      self.grace_state.grace_build = Some(build_spill);
      self.partition_probe(ctx).await?;
      self.initialized = true;
      return Ok(());
    }
    let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    // Single-column exact integer joins hash directly without byte encoding
    // and probe the flat open-addressing table without a redundant Bloom.
    let skip_bloom =
      self.exact_int_hash && self.build_key_li.len() == 1 && self.probe_key_li.len() == 1;
    // A plain column key streams straight from its lane into the filter; only
    // an expression key needs an owning value to evaluate per build row.
    let filter = if skip_bloom {
      None
    } else {
      Some(match self.build_key_li.first() {
        Some(ScalarExpr::Col(col)) => RuntimeFilter::build_from_col_chunks(
          &self.build_chunk_li,
          *col,
          key_ty,
          self.collation_is_binary,
          self.exact_int_hash,
          self.build_has_null,
        )?,
        Some(key) => {
          let mut key_li = Vec::with_capacity(self.build_handle_li.len());
          let mut row_buf = DataRow::new();
          for (index, handle) in self.build_handle_li.iter().enumerate() {
            ctx.tick(index)?;
            let chunk = self
              .build_chunk_li
              .get(handle.chunk as usize)
              .ok_or(Error::RowWidth)?;
            chunk.fill_row(handle.row as usize, &mut row_buf);
            let value = eval_row_async(ctx, |ctx| key.eval_in(&row_buf, ctx)).await?;
            if !value.is_null() {
              key_li.push(value);
            }
          }
          // Expression keys share the probe's exact-integer hash domain mode.
          if self.exact_int_hash {
            RuntimeFilter::build_with_null_datum_exact(
              key_li.iter().map(OwnedDatum::as_datum),
              key_ty,
              self.build_has_null,
            )?
          } else {
            RuntimeFilter::build_with_null(
              &key_li,
              key_ty,
              self.collation_is_binary,
              self.build_has_null,
            )?
          }
        }
        None => {
          RuntimeFilter::build_with_null(&[], key_ty, self.collation_is_binary, self.build_has_null)?
        }
      })
    };
    self.filter = filter.map(Box::new);
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
      self.matched = vec![false; self.build_handle_li.len()];
    }
    self.push_probe_runtime_filter();
    self.initialized = true;
    Ok(())
  }

  /// Absorbs one build batch into the exact in-memory bucket map.
  async fn absorb_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let chunk_idx = u32::try_from(self.build_chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    let row_len = chunk.row_len();
    let handle_base =
      u32::try_from(self.build_handle_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    let hash_li = self.hash_batch(&chunk, &self.build_key_li, ctx).await?;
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
    self.bucket.push_many(&hash_li);
    self.build_handle_li.reserve(row_len);
    for row in 0..row_len {
      self.build_handle_li.push(RowHandle {
        chunk: chunk_idx,
        row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
      });
    }
    self.build_chunk_li.push(chunk);
    Ok(())
  }

  /// Writes one build batch into its Grace partition buffers.
  async fn partition_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part_buf_li: &mut [Option<DataChunk>],
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    let hash_li = self.hash_batch(chunk, &self.build_key_li, ctx).await?;
    for (index, hash) in hash_li.iter().enumerate() {
      ctx.tick(index)?;
      let part = match hash {
        Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
        None => {
          self.build_has_null = true;
          GRACE_NULL_PART
        }
      };
      if let Some(slot) = part_li.get_mut(usize::from(part)) {
        slot.push(index);
      }
    }
    for (part, row_li) in part_li.iter().enumerate() {
      if row_li.is_empty() {
        continue;
      }
      let Ok(part) = u16::try_from(part) else {
        continue;
      };
      let part_chunk = chunk.select(row_li)?;
      stage_grace_part(manager, part_buf_li, part, part_chunk, ctx).await?;
    }
    Ok(())
  }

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
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
      let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
      for (index, hash) in hash_li.iter().enumerate() {
        ctx.tick(index)?;
        let part = match hash {
          Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
          None => GRACE_NULL_PART,
        };
        if let Some(slot) = part_li.get_mut(usize::from(part)) {
          slot.push(index);
        }
      }
      for (part, row_li) in part_li.iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let Ok(part) = u16::try_from(part) else {
          continue;
        };
        let part_chunk = chunk.select(row_li)?;
        stage_grace_part(&mut probe_spill, &mut probe_part_buf_li, part, part_chunk, ctx).await?;
      }
    }
    flush_grace_part_li(&mut probe_spill, &mut probe_part_buf_li, ctx).await?;
    self.grace_state.grace_probe_spill = Some(probe_spill);
    Ok(())
  }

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
              direct_int_hash(value)
            } else {
              canonical_hash_datum(value, key_ty)
            }
          }
          _ => {
            chunk.fill_row(row, &mut row_buf);
            let value = eval_row_async(ctx, |ctx| key.eval_in(&row_buf, ctx)).await?;
            if self.exact_int_hash {
              direct_int_hash(value.as_datum())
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
      if !rf_pass.get(row).copied().unwrap_or(true)
        || key0_hashes.get(row).copied().flatten().is_none()
      {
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
        direct_int_hash(value.as_datum())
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
