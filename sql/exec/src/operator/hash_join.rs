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
      build_chunk_li: Vec::new(),
      build_handle_li: Vec::new(),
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
          self.absorb_build(chunk, ctx)?;
          continue;
        }
        let mut manager = match self.spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        };
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated_li = take(&mut self.build_chunk_li);
        // Drop the partial in-memory bucket map before Grace partitioning.
        self.bucket_head.clear();
        self.bucket_next.clear();
        self.null_build_idx_li.clear();
        self.build_handle_li.clear();
        for accumulated in &accumulated_li {
          self.partition_build(&mut manager, accumulated, ctx).await?;
        }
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
    let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    // A plain column key streams straight from its lane into the filter; only
    // an expression key needs an owning value to evaluate per build row.
    let filter = match self.build_key_li.first() {
      Some(ScalarExpr::Col(col)) => {
        let col = *col;
        let key_li = self.build_handle_li.iter().filter_map(|handle| {
          self
            .build_chunk_li
            .get(handle.chunk as usize)
            .and_then(|chunk| chunk.datum(handle.row as usize, col))
        });
        RuntimeFilter::build_with_null_datum(
          key_li.filter(|value| !value.is_null()),
          key_ty,
          self.collation_is_binary,
          self.build_has_null,
        )?
      }
      Some(key) => {
        let mut key_li = Vec::with_capacity(self.build_handle_li.len());
        for handle in &self.build_handle_li {
          let chunk = self
            .build_chunk_li
            .get(handle.chunk as usize)
            .ok_or(Error::RowWidth)?;
          let value = key.eval_in(&owned_row(chunk, handle.row as usize)?, ctx)?;
          if !value.is_null() {
            key_li.push(value);
          }
        }
        RuntimeFilter::build_with_null(
          &key_li,
          key_ty,
          self.collation_is_binary,
          self.build_has_null,
        )?
      }
      None => RuntimeFilter::build_with_null(
        &[],
        key_ty,
        self.collation_is_binary,
        self.build_has_null,
      )?,
    };
    self.filter = Some(Box::new(filter));
    self.matched = vec![false; self.build_handle_li.len()];
    self.initialized = true;
    Ok(())
  }

  /// Absorbs one build batch into the exact in-memory bucket map.
  fn absorb_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    let chunk_idx =
      u32::try_from(self.build_chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    for row in 0..chunk.row_len() {
      let idx = u32::try_from(self.build_handle_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      let hash = self.hash_of_chunk(&chunk, row, &self.build_key_li, ctx)?;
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
      self.build_handle_li.push(RowHandle {
        chunk: chunk_idx,
        row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
      });
    }
    self.build_chunk_li.push(chunk);
    Ok(())
  }

  /// Writes one build batch into its Grace partitions.
  async fn partition_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    for index in 0..chunk.row_len() {
      let part = match self.hash_of_chunk(chunk, index, &self.build_key_li, ctx)? {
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
      for index in 0..chunk.row_len() {
        let part = match self.hash_of_chunk(&chunk, index, &self.probe_key_li, ctx)? {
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

  /// Evaluates the join key of one selected row directly from its lanes.
  fn hash_of_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: &DataChunk,
    row: usize,
    key_li: &[ScalarExpr],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Option<u64>> {
    let mut out: SmallVec<[u8; 64]> = SmallVec::new();
    if !self.encode_key_chunk(chunk, row, key_li, ctx, &mut out)? {
      return Ok(None);
    }
    Ok(Some(ihash::hash64(&out)))
  }

  /// Encodes one join key from the column lanes into `out`.
  fn encode_key_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: &DataChunk,
    row: usize,
    key_li: &[ScalarExpr],
    ctx: &ExecContext<D, P, B>,
    out: &mut SmallVec<[u8; 64]>,
  ) -> Result<bool> {
    let mut raw: SmallVec<[u8; 64]> = SmallVec::new();
    let mut row_buf: Option<DataRow> = None;
    for (idx, key) in key_li.iter().enumerate() {
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      raw.clear();
      match key {
        ScalarExpr::Col(col) => {
          let value = chunk.datum(row, *col).ok_or(Error::RowWidth)?;
          if canonical_encode_datum_into(value, key_ty, &mut raw).is_none() {
            return Ok(false);
          }
        }
        _ => {
          if row_buf.is_none() {
            row_buf = Some(owned_row(chunk, row)?);
          }
          let value = key.eval_in(row_buf.as_ref().ok_or(Error::RowWidth)?, ctx)?;
          if canonical_encode_into(&value, key_ty, &mut raw).is_none() {
            return Ok(false);
          }
        }
      }
      out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      out.extend_from_slice(&raw);
    }
    Ok(true)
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
    self.build_chunk_li.clear();
    self.build_handle_li.clear();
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
      let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), chunk.row_len());
      let mut out_row_cnt = 0usize;
      for probe_row in 0..chunk.row_len() {
        let hash = self.hash_of_chunk(&chunk, probe_row, &self.probe_key_li, ctx)?;
        let Some(hash) = hash else {
          let null_ok = self.kind != JoinKind::AntiNullAware
            || !self.anti_probe_excluded_chunk(&chunk, probe_row, ctx)?;
          match self.kind {
            JoinKind::Left | JoinKind::Full => {
              self.push_joined(&mut out, &chunk, probe_row, None)?;
              out_row_cnt = out_row_cnt.saturating_add(1);
            }
            JoinKind::Anti => {
              self.push_probe_only(&mut out, &chunk, probe_row)?;
              out_row_cnt = out_row_cnt.saturating_add(1);
            }
            // A multi-column `NOT IN` probe with a `NULL` key still passes when
            // every build row has a definitely unequal non-null column.
            JoinKind::AntiNullAware if null_ok => {
              self.push_probe_only(&mut out, &chunk, probe_row)?;
              out_row_cnt = out_row_cnt.saturating_add(1);
            }
            _ => {}
          }
          continue;
        };
        if let Some(filter) = &self.filter
          && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
        {
          let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
          let may_contain = match self.probe_key_li.first() {
            Some(ScalarExpr::Col(col)) => chunk
              .datum(probe_row, *col)
              .is_none_or(|key| filter.may_contain_datum(key, key0_ty)),
            Some(key) => {
              filter.may_contain(&key.eval_in(&owned_row(&chunk, probe_row)?, ctx)?, key0_ty)
            }
            None => true,
          };
          if !may_contain {
            match self.kind {
              JoinKind::Left | JoinKind::Full => {
                self.push_joined(&mut out, &chunk, probe_row, None)?;
                out_row_cnt = out_row_cnt.saturating_add(1);
              }
              JoinKind::Anti | JoinKind::AntiNullAware => {
                self.push_probe_only(&mut out, &chunk, probe_row)?;
                out_row_cnt = out_row_cnt.saturating_add(1);
              }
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
            let Some(handle) = self.build_handle_li.get(index).copied() else {
              continue;
            };
            let build_chunk = self
              .build_chunk_li
              .get(handle.chunk as usize)
              .ok_or(Error::RowWidth)?;
            let build_row = handle.row as usize;
            if !self.key_eq_chunk(&chunk, probe_row, build_chunk, build_row, ctx)? {
              continue;
            }
            if let Some(residual) = &self.residual {
              let joined = self.joined_row(&chunk, probe_row, build_chunk, build_row)?;
              if !residual.matches_in(&joined, ctx)? {
                continue;
              }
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
            self.push_joined(
              &mut out,
              &chunk,
              probe_row,
              Some((build_chunk, build_row)),
            )?;
            out_row_cnt = out_row_cnt.saturating_add(1);
          }
        }
        match self.kind {
          JoinKind::Semi if found => {
            self.push_probe_only(&mut out, &chunk, probe_row)?;
            out_row_cnt = out_row_cnt.saturating_add(1);
          }
          JoinKind::Anti if !found => {
            self.push_probe_only(&mut out, &chunk, probe_row)?;
            out_row_cnt = out_row_cnt.saturating_add(1);
          }
          JoinKind::AntiNullAware if !found => {
            if !self.null_conflict_chunk(&chunk, probe_row, ctx)? {
              self.push_probe_only(&mut out, &chunk, probe_row)?;
              out_row_cnt = out_row_cnt.saturating_add(1);
            }
          }
          JoinKind::Left | JoinKind::Full if !found => {
            self.push_joined(&mut out, &chunk, probe_row, None)?;
            out_row_cnt = out_row_cnt.saturating_add(1);
          }
          _ => {}
        }
      }
      if out_row_cnt != 0 {
        out.finish_row_cnt(out_row_cnt);
        return Ok(Some(out));
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) && !self.emitted_unmatched {
      self.emitted_unmatched = true;
      let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), self.build_handle_li.len());
      let mut out_row_cnt = 0usize;
      for (index, handle) in self.build_handle_li.iter().copied().enumerate() {
        if self.matched.get(index).copied().unwrap_or(false) {
          continue;
        }
        let build_chunk = self
          .build_chunk_li
          .get(handle.chunk as usize)
          .ok_or(Error::RowWidth)?;
        self.push_unmatched_build(&mut out, build_chunk, handle.row as usize)?;
        out_row_cnt = out_row_cnt.saturating_add(1);
      }
      if out_row_cnt != 0 {
        out.finish_row_cnt(out_row_cnt);
        return Ok(Some(out));
      }
    }
    Ok(None)
  }

  /// Appends one probe row followed by the optional build row.
  fn push_joined(
    &self,
    out: &mut DataChunk,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build: Option<(&DataChunk, usize)>,
  ) -> Result<()> {
    for col in 0..self.probe_width {
      let value = probe_chunk.datum(probe_row, col).ok_or(Error::RowWidth)?;
      out.push_cell(col, value)?;
    }
    for col in 0..self.build_width {
      let value = match build {
        Some((chunk, row)) => chunk.datum(row, col).ok_or(Error::RowWidth)?,
        None => Datum::Null,
      };
      out.push_cell(self.probe_width.saturating_add(col), value)?;
    }
    Ok(())
  }

  /// Appends a probe-only row of a semi or anti join.
  fn push_probe_only(
    &self,
    out: &mut DataChunk,
    probe_chunk: &DataChunk,
    probe_row: usize,
  ) -> Result<()> {
    for col in 0..self.out_ty.len() {
      let value = probe_chunk.datum(probe_row, col).ok_or(Error::RowWidth)?;
      out.push_cell(col, value)?;
    }
    Ok(())
  }

  /// Appends an unmatched build row padded with `NULL` probe columns.
  fn push_unmatched_build(
    &self,
    out: &mut DataChunk,
    build_chunk: &DataChunk,
    build_row: usize,
  ) -> Result<()> {
    for col in 0..self.probe_width {
      out.push_cell(col, Datum::Null)?;
    }
    for col in 0..self.build_width {
      let value = build_chunk.datum(build_row, col).ok_or(Error::RowWidth)?;
      out.push_cell(self.probe_width.saturating_add(col), value)?;
    }
    Ok(())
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
      out.push(build_chunk.owned(build_row, col).ok_or(Error::RowWidth)?);
    }
    Ok(out)
  }

  /// Whether two join keys read from their lanes are exactly equal.
  ///
  /// The hash is a lossy bucket selector, so equality compares the evaluated
  /// values instead of their canonical hash encoding.
  fn key_eq_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build_chunk: &DataChunk,
    build_row: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let left = eval_key_chunk(probe_chunk, probe_row, probe_key, ctx)?;
      let right = eval_key_chunk(build_chunk, build_row, build_key, ctx)?;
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
  fn anti_probe_excluded_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    let probe = owned_row(probe_chunk, probe_row)?;
    for handle in &self.build_handle_li {
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx)? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Whether any resident `NULL`-key build row makes the probe UNKNOWN.
  fn null_conflict_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    if self.null_build_idx_li.is_empty() {
      return Ok(false);
    }
    let probe = owned_row(probe_chunk, probe_row)?;
    for index in &self.null_build_idx_li {
      let Some(handle) = self.build_handle_li.get(*index as usize) else {
        continue;
      };
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx)? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Materializes one joined row for the row-based Grace spill path.
  fn join_row(&self, probe_row: &[OwnedDatum], build_row: Option<&DataRow>) -> DataRow {
    let mut out = Vec::with_capacity(probe_row.len().saturating_add(self.build_width));
    out.extend_from_slice(probe_row);
    match build_row {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.build_width)),
    }
    out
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

/// Evaluates one join key of a selected row.
fn eval_key_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  chunk: &DataChunk,
  row: usize,
  key: &ScalarExpr,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match key {
    ScalarExpr::Col(col) => chunk.owned(row, *col).ok_or(Error::RowWidth),
    _ => key.eval_in(&owned_row(chunk, row)?, ctx),
  }
}

/// Materializes one owning row only for an expression that cannot read lanes.
fn owned_row(chunk: &DataChunk, row: usize) -> Result<DataRow> {
  let mut out = Vec::with_capacity(chunk.col_len());
  for col in 0..chunk.col_len() {
    out.push(chunk.owned(row, col).ok_or(Error::RowWidth)?);
  }
  Ok(out)
}

/// Heap bytes retained by one column batch.
fn estimate_chunk_byte(chunk: &DataChunk) -> usize {
  chunk.byte_len()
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
