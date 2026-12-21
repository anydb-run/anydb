// Set operation execution with exact duplicate handling.
include!("set_op_spill.rs");

/// Set operation over two inputs with exact duplicate handling.
pub struct SetOpExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  kind: SetOpKind,
  all: bool,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  spilling: bool,
  spill_state: Option<Box<SetOpSpillState>>,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
  left_done: bool,
}

impl<B: KvClient> SetOpExec<B> {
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
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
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
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut seen_byte = 0usize;
    let mut out_byte = 0usize;
    let mut out = Vec::new();
    let mut spill_needed = false;
    match self.kind {
      SetOpKind::Union => {
        for (idx, row) in left_row_li.iter().chain(right_row_li.iter()).enumerate() {
          ctx.tick(idx)?;
          let key = row_key(row, &key_li)?;
          let key_cost = distinct_key_byte(key.len());
          let row_byte = row_work_mem_byte(row);
          if self.all {
            let next_byte = total_input_byte
              .saturating_add(out_byte)
              .saturating_add(row_byte);
            if next_byte > budget || mem_guard.grow(row_byte).is_err() {
              spill_needed = true;
              break;
            }
            out_byte = out_byte.saturating_add(row_byte);
            out.push(row.clone());
          } else if seen.insert(key) {
            seen_byte = seen_byte.saturating_add(key_cost);
            let next_byte = total_input_byte
              .saturating_add(seen_byte)
              .saturating_add(out_byte)
              .saturating_add(row_byte);
            if next_byte > budget
              || mem_guard.grow(key_cost).is_err()
              || mem_guard.grow(row_byte).is_err()
            {
              spill_needed = true;
              break;
            }
            out_byte = out_byte.saturating_add(row_byte);
            out.push(row.clone());
          }
        }
      }
      SetOpKind::Intersect | SetOpKind::Except => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for (idx, row) in right_row_li.iter().enumerate() {
          ctx.tick(idx)?;
          let key = row_key(row, &key_li)?;
          let key_cost = setop_cnt_key_byte(key.len());
          match right_cnt.get_mut(&key) {
            Some(cnt) => *cnt = cnt.saturating_add(1),
            None => {
              seen_byte = seen_byte.saturating_add(key_cost);
              if total_input_byte.saturating_add(seen_byte) > budget
                || mem_guard.grow(key_cost).is_err()
              {
                spill_needed = true;
                break;
              }
              right_cnt.insert(key, 1);
            }
          }
        }
        if !spill_needed {
          for (idx, row) in left_row_li.iter().enumerate() {
            ctx.tick(idx)?;
            let key = row_key(row, &key_li)?;
            let row_byte = row_work_mem_byte(row);
            let distinct_key = if self.all {
              0
            } else {
              distinct_key_byte(key.len())
            };
            let mut emit = false;
            if self.kind == SetOpKind::Intersect {
              if self.all {
                if let Some(cnt) = right_cnt.get_mut(&key)
                  && *cnt > 0
                {
                  *cnt -= 1;
                  emit = true;
                }
              } else if right_cnt.contains_key(&key) && !seen.contains(key.as_slice()) {
                emit = true;
              }
            } else if self.all {
              if let Some(cnt) = right_cnt.get_mut(&key)
                && *cnt > 0
              {
                *cnt -= 1;
                continue;
              }
              emit = true;
            } else if !right_cnt.contains_key(&key) && !seen.contains(key.as_slice()) {
              emit = true;
            }
            if !emit {
              continue;
            }
            let next_seen = seen_byte.saturating_add(distinct_key);
            let next_byte = total_input_byte
              .saturating_add(next_seen)
              .saturating_add(out_byte)
              .saturating_add(row_byte);
            if next_byte > budget
              || mem_guard.grow(distinct_key).is_err()
              || mem_guard.grow(row_byte).is_err()
            {
              spill_needed = true;
              break;
            }
            if distinct_key != 0 {
              seen_byte = next_seen;
              seen.insert(key);
            }
            out_byte = out_byte.saturating_add(row_byte);
            out.push(row.clone());
          }
        }
      }
    }
    if spill_needed {
      if !self.can_spill(ctx) {
        return Err(Error::WorkMemExceeded);
      }
      drop(seen);
      drop(out);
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

impl<B: KvClient> ExecutorMeta for SetOpExec<B> {
  fn name(&self) -> &'static str {
    "SetOp"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
