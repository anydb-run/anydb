impl HashJoinExec {
  /// Creates the operator.
  pub fn new(
    build: Box<PhysExec>,
    probe: Box<PhysExec>,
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
      grace_output: Vec::new(),
      grace_cursor: 0,
      grace: false,
      grace_build: None,
      grace_probe_spill: None,
      grace_part: 0,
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
    self.residual = Some(residual);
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
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    self.work_mem = work_mem;
    let mut build_byte = 0usize;
    let mut grace_build: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.build, ctx).await? {
      ctx.checkpoint().await?;
      let row_li = chunk.into_row_li();
      if grace_build.is_none() {
        let incoming_byte: usize = row_li.iter().map(|row| estimate_row_byte(row)).sum();
        if build_byte.saturating_add(incoming_byte) <= work_mem {
          build_byte = build_byte.saturating_add(incoming_byte);
          self.absorb_build(row_li, ctx)?;
          continue;
        }
        let mut manager = self
          .spill
          .take()
          .unwrap_or_else(|| SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), work_mem));
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated = take(&mut self.build_row_li);
        // Drop the partial in-memory bucket map before Grace partitioning.
        self.bucket_head.clear();
        self.bucket_next.clear();
        self.partition_build(&mut manager, accumulated, ctx).await?;
        self.partition_build(&mut manager, row_li, ctx).await?;
        grace_build = Some(manager);
        continue;
      }
      let manager = grace_build.as_mut().ok_or(Error::WorkMemExceeded)?;
      self.partition_build(manager, row_li, ctx).await?;
    }
    if let Some(build_spill) = grace_build {
      self.grace = true;
      self.grace_build = Some(build_spill);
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
    self.filter = Some(RuntimeFilter::build_with_null(
      &key_li,
      self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown),
      self.collation_is_binary,
      self.build_has_null,
    ));
    self.matched = vec![false; self.build_row_li.len()];
    self.initialized = true;
    Ok(())
  }

  /// Absorbs build rows into the exact in-memory bucket map using intrusive flat chains.
  fn absorb_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    row_li: Vec<DataRow>,
    ctx: &ExecContext<D, P>,
  ) -> Result<()> {
    for row in row_li {
      let idx = u32::try_from(self.build_row_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      let hash = self.hash_of(&row, &self.build_key_li, ctx)?;
      match hash {
        Some(hash) => {
          push_hash_chain(&mut self.bucket_head, &mut self.bucket_next, hash, idx);
        }
        None => {
          self.build_has_null = true;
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
    row_li: Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    for row in row_li {
      let part = match self.hash_of(&row, &self.build_key_li, ctx)? {
        Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
        None => {
          self.build_has_null = true;
          GRACE_NULL_PART
        }
      };
      if let Some(slot) = part_li.get_mut(usize::from(part)) {
        slot.push(row);
      }
    }
    let schema = self.build.schema().to_vec();
    for (part, row_li) in part_li.into_iter().enumerate() {
      if row_li.is_empty() {
        continue;
      }
      let chunk = DataChunk::from_row_li(schema.clone(), row_li)?;
      if let Ok(part) = u16::try_from(part) {
        manager
          .write_run(part, &chunk, RunFilterKind::None, ctx)
          .await?;
      }
    }
    Ok(())
  }

  /// Partitions the probe side once; partitions are joined lazily by pull.
  async fn partition_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut probe_spill = self.probe_spill.take().unwrap_or_else(|| {
      SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), self.work_mem)
    });
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let row_li = chunk.into_row_li();
      let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
      for row in row_li {
        let part = match self.hash_of(&row, &self.probe_key_li, ctx)? {
          Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
          None => GRACE_NULL_PART,
        };
        if let Some(slot) = part_li.get_mut(usize::from(part)) {
          slot.push(row);
        }
      }
      let schema = self.probe.schema().to_vec();
      for (part, row_li) in part_li.into_iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let chunk = DataChunk::from_row_li(schema.clone(), row_li)?;
        if let Ok(part) = u16::try_from(part) {
          probe_spill
            .write_run(part, &chunk, RunFilterKind::None, ctx)
            .await?;
        }
      }
    }
    if self.kind == JoinKind::AntiNullAware && self.build_has_null {
      probe_spill.clear();
      self.grace_part = GRACE_NULL_PART.saturating_add(1);
    }
    self.grace_probe_spill = Some(probe_spill);
    Ok(())
  }

  /// Joins the next Grace partition on demand.
  async fn grace_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if self.grace_cursor < self.grace_output.len() {
        let end = (self.grace_cursor + DEFAULT_CHUNK_ROW_CNT).min(self.grace_output.len());
        let tail = self.grace_output.split_off(end);
        let mut row_li = replace(&mut self.grace_output, tail);
        row_li.drain(..self.grace_cursor);
        self.grace_cursor = 0;
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
      }
      self.grace_output.clear();
      if self.grace_part > GRACE_NULL_PART {
        self.grace_build = None;
        self.grace_probe_spill = None;
        return Ok(None);
      }
      let Some(mut build_spill) = self.grace_build.take() else {
        return Ok(None);
      };
      let Some(mut probe_spill) = self.grace_probe_spill.take() else {
        self.grace_build = Some(build_spill);
        return Ok(None);
      };
      let part = self.grace_part;
      self.grace_part = part.saturating_add(1);
      let build_schema = self.build.schema().to_vec();
      let probe_schema = self.probe.schema().to_vec();
      let build_chunk_li = build_spill
        .read_part(part, &build_schema, None, ctx)
        .await?;
      let probe_chunk_li = probe_spill
        .read_part(part, &probe_schema, None, ctx)
        .await?;
      self
        .join_part(part, build_chunk_li, probe_chunk_li, ctx)
        .await?;
      self.grace_build = Some(build_spill);
      self.grace_probe_spill = Some(probe_spill);
    }
  }

  /// Joins one Grace partition.  /// Joins one Grace partition.
  async fn join_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    build_chunk_li: Vec<DataChunk>,
    probe_chunk_li: Vec<DataChunk>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut build_row_li: Vec<DataRow> = Vec::new();
    let mut build_byte = 0usize;
    for chunk in build_chunk_li {
      for row in chunk.into_row_li() {
        build_byte = build_byte.saturating_add(estimate_row_byte(&row));
        build_row_li.push(row);
      }
    }
    let mut probe_row_li: Vec<DataRow> = Vec::new();
    for chunk in probe_chunk_li {
      probe_row_li.extend(chunk.into_row_li());
    }
    let mut matched = vec![false; build_row_li.len()];
    let fits = part != GRACE_NULL_PART && build_byte <= self.work_mem.max(1);
    let mut bucket_head: HashMap<u64, (u32, u32)> = HashMap::default();
    let mut bucket_next: Vec<u32> = Vec::with_capacity(if fits { build_row_li.len() } else { 0 });
    if fits {
      for (index, row) in build_row_li.iter().enumerate() {
        let idx = u32::try_from(index).unwrap_or(EMPTY_CHAIN - 1);
        if let Some(hash) = self.hash_of(row, &self.build_key_li, ctx)? {
          push_hash_chain(&mut bucket_head, &mut bucket_next, hash, idx);
        } else {
          bucket_next.push(EMPTY_CHAIN);
        }
      }
    }
    let mut probe_found = vec![false; probe_row_li.len()];
    let mut probe_null_li = vec![false; probe_row_li.len()];
    for (probe_index, probe_row) in probe_row_li.iter().enumerate() {
      if probe_index % DEFAULT_CHUNK_ROW_CNT == 0 {
        ctx.checkpoint().await?;
      }
      let hash = self.hash_of(probe_row, &self.probe_key_li, ctx)?;
      if part == GRACE_NULL_PART || hash.is_none() {
        // A `NULL` join key never matches; outer emission happens once below,
        // and an anti join must not treat it as a true `NOT IN`.
        if let Some(slot) = probe_null_li.get_mut(probe_index) {
          *slot = true;
        }
        continue;
      }
      let Some(hash) = hash else {
        continue;
      };
      if fits {
        if let Some(&(mut cursor, _)) = bucket_head.get(&hash) {
          while cursor != EMPTY_CHAIN {
            let index = cursor as usize;
            cursor = bucket_next.get(index).copied().unwrap_or(EMPTY_CHAIN);
            let Some(build_row) = build_row_li.get(index) else {
              continue;
            };
            if !self.key_eq(probe_row, build_row, ctx)? {
              continue;
            }
            let row = self.join_row(probe_row, Some(build_row));
            if let Some(residual) = &self.residual
              && !residual.matches_in(&row, ctx)?
            {
              continue;
            }
            if let Some(slot) = matched.get_mut(index) {
              *slot = true;
            }
            if let Some(slot) = probe_found.get_mut(probe_index) {
              *slot = true;
            }
            if !matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              self.grace_output.push(row);
            }
            if matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              break;
            }
          }
        }
      } else {
        // Skew guard: the partition did not shrink below `work_mem`, so stop
        // partitioning and use a block nested loop over the resident block.
        for (index, build_row) in build_row_li.iter().enumerate() {
          if index % DEFAULT_CHUNK_ROW_CNT == 0 {
            ctx.checkpoint().await?;
          }
          if !self.key_eq(probe_row, build_row, ctx)? {
            continue;
          }
          let row = self.join_row(probe_row, Some(build_row));
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          if let Some(slot) = matched.get_mut(index) {
            *slot = true;
          }
          if let Some(slot) = probe_found.get_mut(probe_index) {
            *slot = true;
          }
          if !matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
          ) {
            self.grace_output.push(row);
          }
          if matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
          ) {
            break;
          }
        }
      }
    }
    for (probe_index, probe_row) in probe_row_li.iter().enumerate() {
      let found = probe_found.get(probe_index).copied().unwrap_or(false);
      let is_null = probe_null_li.get(probe_index).copied().unwrap_or(false);
      match self.kind {
        JoinKind::Semi if found => self.grace_output.push(probe_row.clone()),
        JoinKind::Anti if !found => self.grace_output.push(probe_row.clone()),
        JoinKind::AntiNullAware if !found && !is_null => self.grace_output.push(probe_row.clone()),
        JoinKind::Left | JoinKind::Full if !found => {
          let row = self.join_row(probe_row, None);
          self.grace_output.push(row);
        }
        _ => {}
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
      for (index, row) in build_row_li.iter().enumerate() {
        if !matched.get(index).copied().unwrap_or(false) {
          let mut joined = vec![OwnedDatum::Null; self.probe_width];
          joined.extend(row.iter().cloned());
          self.grace_output.push(joined);
        }
      }
    }
    Ok(())
  }

  fn hash_of<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &[OwnedDatum],
    key_li: &[ScalarExpr],
    ctx: &ExecContext<D, P>,
  ) -> Result<Option<u64>> {
    let mut out = Vec::with_capacity(key_li.len() * 16);
    for (idx, key) in key_li.iter().enumerate() {
      let value = key.eval_in(row, ctx)?;
      if value.is_null() {
        return Ok(None);
      }
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      let raw = canonical_encode(&value, key_ty).unwrap_or_default();
      out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      out.extend_from_slice(&raw);
    }
    Ok(Some(ihash::hash64(&out)))
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.grace {
      return self.grace_next(ctx).await;
    }
    if self.kind == JoinKind::AntiNullAware && self.build_has_null {
      // `NOT IN` over a build side containing NULL is never TRUE.
      return Ok(None);
    }
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let mut out = Vec::new();
      for probe_row in chunk.into_row_li() {
        let hash = self.hash_of(&probe_row, &self.probe_key_li, ctx)?;
        let Some(hash) = hash else {
          match self.kind {
            JoinKind::Left | JoinKind::Full => out.push(self.join_row(&probe_row, None)),
            JoinKind::Anti => out.push(probe_row),
            // `NULL NOT IN (non-empty)` is UNKNOWN, not TRUE; only an empty
            // build lets a `NULL` probe pass an anti join.
            JoinKind::AntiNullAware if self.build_row_li.is_empty() => out.push(probe_row),
            _ => {}
          }
          continue;
        };
        if let Some(filter) = &self.filter
          && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
        {
          let probe_key = self.probe_key_li.first().map_or(OwnedDatum::Null, |key| {
            key.eval_in(&probe_row, ctx).unwrap_or(OwnedDatum::Null)
          });
          let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
          if !filter.may_contain(&probe_key, key0_ty) {
            match self.kind {
              JoinKind::Left | JoinKind::Full => out.push(self.join_row(&probe_row, None)),
              JoinKind::Anti | JoinKind::AntiNullAware => out.push(probe_row),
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
            out.push(joined);
          }
        }
        match self.kind {
          JoinKind::Semi if found => out.push(probe_row),
          JoinKind::Anti | JoinKind::AntiNullAware if !found => out.push(probe_row),
          JoinKind::Left | JoinKind::Full if !found => {
            out.push(self.join_row(&probe_row, None));
          }
          _ => {}
        }
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?));
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) && !self.emitted_unmatched {
      self.emitted_unmatched = true;
      let mut out = Vec::new();
      for (index, row) in self.build_row_li.iter().enumerate() {
        if !self.matched.get(index).copied().unwrap_or(false) {
          let mut joined = vec![OwnedDatum::Null; self.probe_width];
          joined.extend(row.iter().cloned());
          out.push(joined);
        }
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?));
      }
    }
    Ok(None)
  }

  fn join_row(&self, probe_row: &[OwnedDatum], build_row: Option<&DataRow>) -> DataRow {
    let mut out = probe_row.to_vec();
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
    ctx: &ExecContext<D, P>,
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

impl ExecutorMeta for HashJoinExec {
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
pub struct MergeJoinExec {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec>,
  right: Box<PhysExec>,
  left_key_li: Vec<ScalarExpr>,
  right_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  left_width: usize,
  right_width: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}
