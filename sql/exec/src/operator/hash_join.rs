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
    let key_ty_li = key_type_li(&build_key_li, build.schema());
    Self {
      out_ty,
      build,
      probe,
      build_key_li,
      probe_key_li,
      kind,
      build_width,
      probe_width,
      key_ty_li,
      residual: None,
      collation_is_binary: true,
      work_mem: 64 * 1024 * 1024,
      build_row_li: Vec::new(),
      bucket_head: HashMap::default(),
      bucket_next: Vec::new(),
      filter: None,
      matched: Vec::new(),
      initialized: false,
      emitted_unmatched: false,
      build_has_null: false,
      null_build_idx_li: Vec::new(),
      grace_state: Box::new(GraceState::default()),
      spill: None,
      probe_spill: None,
    }
  }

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

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    self.work_mem = work_mem;
    let mut build_byte = 0usize;
    let mut grace_build: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.build, ctx).await? {
      ctx.checkpoint().await?;
      let incoming_byte = estimate_chunk_byte(&chunk);
      if grace_build.is_none() {
        if build_byte.saturating_add(incoming_byte) <= work_mem {
          build_byte = build_byte.saturating_add(incoming_byte);
          self.absorb_build(chunk_row_iter(&chunk), ctx)?;
          continue;
        }
        let mut manager = match self.spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        };
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated = take(&mut self.build_row_li);
        // Drop the partial in-memory bucket map before Grace partitioning.
        self.bucket_head.clear();
        self.bucket_next.clear();
        self.null_build_idx_li.clear();
        let accumulated_chunk =
          DataChunk::from_row_iter(self.build.schema().to_vec(), accumulated)?;
        self
          .partition_build(&mut manager, &accumulated_chunk, ctx)
          .await?;
        self.partition_build(&mut manager, &chunk, ctx).await?;
        grace_build = Some(manager);
        continue;
      }
      let manager = grace_build.as_mut().ok_or(Error::WorkMemExceeded)?;
      self.partition_build(manager, &chunk, ctx).await?;
    }
    if let Some(build_spill) = grace_build {
      self.grace_state.grace = true;
      self.grace_state.grace_build = Some(build_spill);
      self.partition_probe(ctx).await?;
      self.initialized = true;
      return Ok(());
    }
    let key_li: Vec<OwnedDatum> = self
      .build_row_li
      .iter()
      .filter_map(|row| {
        self
          .build_key_li
          .first()
          .and_then(|key| key.eval_in(row, ctx).ok())
          .filter(|value| !value.is_null())
      })
      .collect();
    self.filter = Some(Box::new(RuntimeFilter::build_with_null(
      &key_li,
      self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown),
      self.collation_is_binary,
      self.build_has_null,
    )?));
    self.matched = vec![false; self.build_row_li.len()];
    self.initialized = true;
    Ok(())
  }

  /// Absorbs build rows into the exact in-memory bucket map using intrusive flat chains.
  fn absorb_build<D: SqlDialect, P: SysViewHostSpi, I>(
    &mut self,
    rows: I,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()>
  where
    I: IntoIterator<Item = Result<DataRow>>,
  {
    for row in rows {
      let row = row?;
      let idx = u32::try_from(self.build_row_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      let hash = self.hash_of(&row, &self.build_key_li, ctx)?;
      match hash {
        Some(hash) => {
          push_hash_chain(&mut self.bucket_head, &mut self.bucket_next, hash, idx);
        }
        None => {
          self.build_has_null = true;
          self.null_build_idx_li.push(idx);
          self.bucket_next.push(EMPTY_CHAIN);
        }
      }
      self.build_row_li.push(row);
    }
    Ok(())
  }

  /// Writes build rows into their Grace partition.
  async fn partition_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    let mut row = vec![OwnedDatum::Null; chunk.col_len()];
    for index in 0..chunk.row_len() {
      fill_chunk_row(chunk, index, &mut row);
      let part = match self.hash_of(&row, &self.build_key_li, ctx)? {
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
      manager
        .write_run(part, &part_chunk, RunFilterKind::None, ctx)
        .await?;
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
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
      let mut row = vec![OwnedDatum::Null; chunk.col_len()];
      for index in 0..chunk.row_len() {
        fill_chunk_row(&chunk, index, &mut row);
        let part = match self.hash_of(&row, &self.probe_key_li, ctx)? {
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
        probe_spill
          .write_run(part, &part_chunk, RunFilterKind::None, ctx)
          .await?;
      }
    }
    self.grace_state.grace_probe_spill = Some(probe_spill);
    Ok(())
  }

  fn hash_of<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &[OwnedDatum],
    key_li: &[ScalarExpr],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Option<u64>> {
    let mut out: SmallVec<[u8; 64]> = SmallVec::new();
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    for (idx, key) in key_li.iter().enumerate() {
      let value = key.eval_in(row, ctx)?;
      if value.is_null() {
        return Ok(None);
      }
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      raw.clear();
      canonical_encode_into(&value, key_ty, &mut raw).unwrap_or_default();
      out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      out.extend_from_slice(&raw);
    }
    Ok(Some(ihash::hash64(&out)))
  }

  /// Restarts both inputs and clears the hash table and Grace state.
  pub fn reset(&mut self) -> Result<()> {
    self.build.reset()?;
    self.probe.reset()?;
    self.build_row_li.clear();
    self.bucket_head.clear();
    self.bucket_next.clear();
    self.filter = None;
    self.matched.clear();
    self.initialized = false;
    self.emitted_unmatched = false;
    self.build_has_null = false;
    self.null_build_idx_li.clear();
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
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let mut out: Vec<Vec<OwnedDatum>> = (0..self.out_ty.len()).map(|_| Vec::new()).collect();
      for row_index in 0..chunk.row_len() {
        let probe_row = chunk.row(row_index).ok_or(Error::RowWidth)?;
        let hash = self.hash_of(&probe_row, &self.probe_key_li, ctx)?;
        let Some(hash) = hash else {
          let null_ok = self.kind != JoinKind::AntiNullAware
            || !self.anti_probe_excluded(&probe_row, ctx)?;
          match self.kind {
            JoinKind::Left | JoinKind::Full => push_column_row(&mut out, self.join_row(&probe_row, None)),
            JoinKind::Anti => push_column_row(&mut out, probe_row),
            // A multi-column `NOT IN` probe with a `NULL` key still passes when
            // every build row has a definitely unequal non-null column.
            JoinKind::AntiNullAware if null_ok => push_column_row(&mut out, probe_row),
            _ => {}
          }
          continue;
        };
        if let Some(filter) = &self.filter
          && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
        {
          let probe_key = match self.probe_key_li.first() {
            Some(key) => key.eval_in(&probe_row, ctx)?,
            None => OwnedDatum::Null,
          };
          let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
          if !filter.may_contain(&probe_key, key0_ty) {
            match self.kind {
              JoinKind::Left | JoinKind::Full => push_column_row(&mut out, self.join_row(&probe_row, None)),
              JoinKind::Anti | JoinKind::AntiNullAware => push_column_row(&mut out, probe_row),
              _ => {}
            }
            continue;
          }
        }
        let mut found = false;
        if let Some(&(mut cursor, _)) = self.bucket_head.get(&hash) {
          while cursor != EMPTY_CHAIN {
            let index = cursor as usize;
            cursor = self.bucket_next.get(index).copied().unwrap_or(EMPTY_CHAIN);
            let Some(build_row) = self.build_row_li.get(index) else {
              continue;
            };
            if !self.key_eq(&probe_row, build_row, ctx)? {
              continue;
            }
            let joined = self.join_row(&probe_row, Some(build_row));
            if let Some(residual) = &self.residual
              && !residual.matches_in(&joined, ctx)?
            {
              continue;
            }
            found = true;
            if let Some(slot) = self.matched.get_mut(index) {
              *slot = true;
            }
            if matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              break;
            }
            push_column_row(&mut out, joined);
          }
        }
        match self.kind {
          JoinKind::Semi if found => push_column_row(&mut out, probe_row),
          JoinKind::Anti if !found => push_column_row(&mut out, probe_row),
          JoinKind::AntiNullAware if !found => {
            if !self.null_conflict_build(&probe_row, ctx)? {
              push_column_row(&mut out, probe_row);
            }
          }
          JoinKind::Left | JoinKind::Full if !found => {
            push_column_row(&mut out, self.join_row(&probe_row, None));
          }
          _ => {}
        }
      }
      if out.first().is_some_and(|col| !col.is_empty()) {
        return Ok(Some(DataChunk::from_column(self.out_ty.clone(), out)?));
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) && !self.emitted_unmatched {
      self.emitted_unmatched = true;
      let mut out: Vec<Vec<OwnedDatum>> =
        (0..self.out_ty.len()).map(|_| Vec::new()).collect();
      for (index, row) in self.build_row_li.iter().enumerate() {
        if !self.matched.get(index).copied().unwrap_or(false) {
          let mut joined = vec![OwnedDatum::Null; self.probe_width];
          joined.extend(row.iter().cloned());
          push_column_row(&mut out, joined);
        }
      }
      if out.first().is_some_and(|col| !col.is_empty()) {
        return Ok(Some(DataChunk::from_column(self.out_ty.clone(), out)?));
      }
    }
    Ok(None)
  }

  fn join_row(&self, probe_row: &[OwnedDatum], build_row: Option<&DataRow>) -> DataRow {
    // One allocation for both sides; `to_vec` followed by `extend` would
    // reallocate whenever the probe row's exact capacity is exceeded.
    let mut out = Vec::with_capacity(probe_row.len().saturating_add(self.build_width));
    out.extend_from_slice(probe_row);
    match build_row {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.build_width)),
    }
    out
  }

  /// Whether a `NOT IN` probe is UNKNOWN against one build row.
  ///
  /// A row comparison is `NULL` when some column pair is `NULL` and no column
  /// pair is unequal, so a multi-column build row containing `NULL` only
  /// constrains probes that equal every non-null column.
  fn null_unknown<D: SqlDialect, P: SysViewHostSpi>(&self, probe_row: &[OwnedDatum], build_row: &[OwnedDatum], ctx: &ExecContext<D, P, B>) -> Result<bool> {
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let left = probe_key.eval_in(probe_row, ctx)?;
      let right = build_key.eval_in(build_row, ctx)?;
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
  fn anti_probe_excluded<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    for build_row in &self.build_row_li {
      if self.null_unknown(probe_row, build_row, ctx)? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Whether any resident `NULL`-key build row makes `probe_row` UNKNOWN.
  fn null_conflict_build<D: SqlDialect, P: SysViewHostSpi>(&self, probe_row: &[OwnedDatum], ctx: &ExecContext<D, P, B>) -> Result<bool> {
    for index in &self.null_build_idx_li {
      if let Some(build_row) = self.build_row_li.get(*index as usize)
        && self.null_unknown(probe_row, build_row, ctx)?
      {
        return Ok(true);
      }
    }
    Ok(false)
  }

  fn key_eq<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    build_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let left = probe_key.eval_in(probe_row, ctx)?;
      let right = build_key.eval_in(build_row, ctx)?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }
}

/// Appends one materialized row into a column-major output batch.
fn push_column_row(out: &mut [Vec<OwnedDatum>], row: DataRow) {
  for (col, value) in out.iter_mut().zip(row) {
    col.push(value);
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

fn push_hash_chain(head: &mut HashMap<u64, (u32, u32)>, next: &mut Vec<u32>, hash: u64, idx: u32) {
  next.push(EMPTY_CHAIN);
  if let Some((_, tail)) = head.get_mut(&hash) {
    if let Some(slot) = next.get_mut(*tail as usize) {
      *slot = idx;
    }
    *tail = idx;
  } else {
    head.insert(hash, (idx, idx));
  }
}

/// Copies one live row of `chunk` into `row`.
fn fill_chunk_row(chunk: &DataChunk, index: usize, row: &mut [OwnedDatum]) {
  for (col, slot) in row.iter_mut().enumerate() {
    *slot = chunk.owned(index, col).unwrap_or(OwnedDatum::Null);
  }
}

/// Streams the live rows of one column batch without materializing it whole.
fn chunk_row_iter(chunk: &DataChunk) -> impl Iterator<Item = Result<DataRow>> + '_ {
  (0..chunk.row_len()).map(move |index| chunk.row(index).ok_or(Error::RowWidth))
}

/// Heap bytes retained by one column batch.
fn estimate_chunk_byte(chunk: &DataChunk) -> usize {
  let base = chunk.row_len().saturating_mul(
    chunk
      .col_len()
      .saturating_mul(size_of::<OwnedDatum>())
      .saturating_add(24),
  );
  let mut heap = 0usize;
  for row in 0..chunk.row_len() {
    for col in 0..chunk.col_len() {
      if let Some(value) = chunk.owned(row, col) {
        heap = heap.saturating_add(datum_heap_byte(&value));
      }
    }
  }
  base.saturating_add(heap)
}

fn key_type_li(key_li: &[ScalarExpr], schema: &[SqlType]) -> Vec<SqlType> {
  key_li
    .iter()
    .map(|key| match key {
      ScalarExpr::Col(col) => schema.get(*col).copied().unwrap_or(SqlType::Unknown),
      _ => SqlType::Unknown,
    })
    .collect()
}

/// Sort-merge join with duplicate-group mark and restore.
pub struct MergeJoinExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  left_key_li: Vec<ScalarExpr>,
  right_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  left_width: usize,
  right_width: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}
