// Set operation execution with exact duplicate handling.
include!("set_op_table.rs");
include!("set_op_spill.rs");

/// Set operation over two inputs with exact duplicate handling.
pub struct SetOpExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  kind: SetOpKind,
  all: bool,
  spill: Option<SpillManager<HioSpillDevice>>,
  work_mem: usize,
  spilling: bool,
  spill_state: Option<Box<SetOpSpillState>>,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
  left_done: bool,
}

impl<B: KvStore> SetOpExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    right: Box<PhysExec<B>>,
    kind: SetOpKind,
    all: bool,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      left,
      right,
      kind,
      all,
      spill: None,
      work_mem: usize::MAX,
      spilling: false,
      spill_state: None,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
      left_done: false,
    }
  }

  /// Uses a caller-provided device for hash-partitioned set operations.
  pub fn with_spill(mut self, spill: SpillManager<HioSpillDevice>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Replaces the memory budget before switching to hash-partitioned spill.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  fn can_spill<D: SqlDialect, P: SysViewHostSpi>(&self, ctx: &ExecContext<D, P, B>) -> bool {
    self.spill.is_some() || ctx.spill_dir.is_some()
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut mem_guard = ctx.reserve_mem(0)?;
    let mut left_row_li = Vec::new();
    let mut left_byte = 0usize;
    while let Some(chunk) = next_boxed(&mut self.left, ctx).await? {
      ctx.checkpoint().await?;
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        let Some(row) = chunk.row(row_idx) else {
          continue;
        };
        let row_byte = row_work_mem_byte(&row);
        let next_byte = left_byte.saturating_add(row_byte);
        if next_byte > budget
          || ctx.mem_pressure().should_spill()
          || mem_guard.grow(row_byte).is_err()
        {
          if !self.can_spill(ctx) {
            return Err(Error::WorkMemExceeded);
          }
          drop(mem_guard);
          left_row_li.push(row);
          return self
            .start_spill(
              SetOpSpillSeed {
                left_row_li,
                left_tail: Some((chunk, row_idx.saturating_add(1))),
                left_exhausted: false,
                right_row_li: Vec::new(),
                right_tail: None,
                right_exhausted: false,
              },
              ctx,
            )
            .await;
        }
        left_byte = next_byte;
        left_row_li.push(row);
      }
    }
    let mut right_row_li = Vec::new();
    let mut right_byte = 0usize;
    while let Some(chunk) = next_boxed(&mut self.right, ctx).await? {
      ctx.checkpoint().await?;
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        let Some(row) = chunk.row(row_idx) else {
          continue;
        };
        let row_byte = row_work_mem_byte(&row);
        let next_byte = left_byte
          .saturating_add(right_byte)
          .saturating_add(row_byte);
        if next_byte > budget
          || ctx.mem_pressure().should_spill()
          || mem_guard.grow(row_byte).is_err()
        {
          if !self.can_spill(ctx) {
            return Err(Error::WorkMemExceeded);
          }
          drop(mem_guard);
          right_row_li.push(row);
          return self
            .start_spill(
              SetOpSpillSeed {
                left_row_li,
                left_tail: None,
                left_exhausted: true,
                right_row_li,
                right_tail: Some((chunk, row_idx.saturating_add(1))),
                right_exhausted: false,
              },
              ctx,
            )
            .await;
        }
        right_byte = right_byte.saturating_add(row_byte);
        right_row_li.push(row);
      }
    }
    let total_input_byte = left_byte.saturating_add(right_byte);
    let width = self.out_ty.len();
    let key_li: Vec<usize> = (0..width).collect();
    let mut key_buf = Vec::new();
    let mut table = SetOpKeyTable::default();
    let mut seen_byte = 0usize;
    let left_bitmap_words = left_row_li.len().div_ceil(64);
    let right_bitmap_words = if self.kind == SetOpKind::Union && !self.all {
      right_row_li.len().div_ceil(64)
    } else {
      0
    };
    let bitmap_byte = left_bitmap_words
      .saturating_add(right_bitmap_words)
      .saturating_mul(size_of::<u64>());
    let mut spill_needed = if bitmap_byte > 0 {
      seen_byte = seen_byte.saturating_add(bitmap_byte);
      total_input_byte.saturating_add(seen_byte) > budget || mem_guard.grow(bitmap_byte).is_err()
    } else {
      false
    };
    let mut keep_left = if !spill_needed {
      vec![0_u64; left_bitmap_words]
    } else {
      Vec::new()
    };
    let mut keep_right = if !spill_needed && right_bitmap_words > 0 {
      vec![0_u64; right_bitmap_words]
    } else {
      Vec::new()
    };

    if self.kind != SetOpKind::Union {
      for (idx, row) in right_row_li.iter().enumerate() {
        ctx.tick(idx)?;
        encode_row_key_into(row, &key_li, &mut key_buf)?;
        let avail = budget.saturating_sub(total_input_byte.saturating_add(seen_byte));
        let Some(cost) = table.try_insert_right(&key_buf, avail, &mut mem_guard)? else {
          spill_needed = true;
          break;
        };
        seen_byte = seen_byte.saturating_add(cost);
      }
    }

    if !spill_needed {
      for (idx, row) in left_row_li.iter().enumerate() {
        ctx.tick(idx)?;
        encode_row_key_into(row, &key_li, &mut key_buf)?;
        let avail = budget.saturating_sub(total_input_byte.saturating_add(seen_byte));
        match table.try_probe_left(self.kind, self.all, &key_buf, avail, &mut mem_guard)? {
          SetOpProbe::Ok { emit, added } => {
            seen_byte = seen_byte.saturating_add(added);
            if emit {
              bitmap_set(&mut keep_left, idx);
            }
          }
          SetOpProbe::Overflow => {
            spill_needed = true;
            break;
          }
        }
      }
    }

    if !spill_needed && self.kind == SetOpKind::Union && !self.all {
      for (idx, row) in right_row_li.iter().enumerate() {
        ctx.tick(idx)?;
        encode_row_key_into(row, &key_li, &mut key_buf)?;
        let avail = budget.saturating_sub(total_input_byte.saturating_add(seen_byte));
        match table.try_probe_left(SetOpKind::Union, false, &key_buf, avail, &mut mem_guard)? {
          SetOpProbe::Ok { emit, added } => {
            seen_byte = seen_byte.saturating_add(added);
            if emit {
              bitmap_set(&mut keep_right, idx);
            }
          }
          SetOpProbe::Overflow => {
            spill_needed = true;
            break;
          }
        }
      }
    }

    if spill_needed {
      if !self.can_spill(ctx) {
        return Err(Error::WorkMemExceeded);
      }
      drop(table);
      drop(key_buf);
      drop(mem_guard);
      return self
        .start_spill(
          SetOpSpillSeed {
            left_row_li,
            left_tail: None,
            left_exhausted: true,
            right_row_li,
            right_tail: None,
            right_exhausted: true,
          },
          ctx,
        )
        .await;
    }

    drop(table);
    let keep_cnt = keep_left
      .iter()
      .chain(keep_right.iter())
      .map(|word| word.count_ones() as usize)
      .sum();
    let mut out = Vec::with_capacity(keep_cnt);
    for (idx, row) in left_row_li.into_iter().enumerate() {
      if bitmap_get(&keep_left, idx) {
        out.push(row);
      }
    }
    if self.kind == SetOpKind::Union && !self.all {
      for (idx, row) in right_row_li.into_iter().enumerate() {
        if bitmap_get(&keep_right, idx) {
          out.push(row);
        }
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  /// Restarts both inputs and clears the set-operation output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
    if let Some(spill) = self.spill.as_mut() {
      spill.clear();
    }
    if let Some(mut state) = self.spill_state.take() {
      state.drop_all_runs();
    }
    self.spilling = false;
    self.initialized = false;
    self.output_li.clear();
    self.cursor = 0;
    self.left_done = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    // `UNION ALL` streams both inputs in O(1) space; no dedup set is needed.
    if self.kind == SetOpKind::Union && self.all {
      loop {
        if !self.left_done {
          match next_boxed(&mut self.left, ctx).await? {
            Some(chunk) if !chunk.is_empty() => return Ok(Some(chunk)),
            Some(_) => continue,
            None => self.left_done = true,
          }
        }
        // The pull hands off through a box because the child future is
        // type-recursive through `PhysExec::next_chunk`.
        return Box::pin(self.right.next_chunk(ctx)).await;
      }
    }
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.spilling {
      return self.next_spill_chunk(ctx).await;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
    }
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvStore> ExecutorMeta for SetOpExec<B> {
  fn name(&self) -> &'static str {
    "SetOp"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
