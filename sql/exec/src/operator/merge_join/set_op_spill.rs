// External hash-partitioned spill path for `SetOpExec`.

/// Maximum recursive hash-partition depth before reporting `WorkMemExceeded`.
const SETOP_MAX_SPILL_DEPTH: u8 = 4;

/// Computes a depth-seeded hash partition in `0..DISTINCT_PART_CNT`.
#[inline]
fn setop_partition(key: &[u8], depth: u8) -> usize {
  salted_partition(key, depth, DISTINCT_PART_CNT)
}

/// One pending recursive partition frame for external set operations.
struct SetOpSpillFrame {
  depth: u8,
  left_spill: SpillManager<HioSpillDevice>,
  right_spill: Option<SpillManager<HioSpillDevice>>,
  part_cursor: u16,
}

/// Active external spill state owned by [`SetOpExec`].
struct SetOpSpillState {
  frame_li: Vec<SetOpSpillFrame>,
  key_buf: Vec<u8>,
  /// Whether the active partition is ready to emit rows.
  part_active: bool,
  part_depth: u8,
  part_id: u16,
  part_table: SetOpKeyTable,
  part_mem_byte: usize,
  part_reader_li: Vec<SpillRunReader<HioSpillDevice>>,
  part_reader_cursor: usize,
  /// Left-side row retention bitmap (`!all` deduplicated streaming path).
  keep_bitmap: Vec<u64>,
  keep_row_cursor: usize,
  keep_only: bool,
  /// Persistent query-level memory reservation covering `part_table` / `keep_bitmap`.
  mem_guard: Option<MemReservation>,
}

impl SetOpSpillState {
  fn new(frame: SetOpSpillFrame) -> Self {
    Self {
      frame_li: vec![frame],
      key_buf: Vec::new(),
      part_active: false,
      part_depth: 0,
      part_id: 0,
      part_table: SetOpKeyTable::default(),
      part_mem_byte: 0,
      part_reader_li: Vec::new(),
      part_reader_cursor: 0,
      keep_bitmap: Vec::new(),
      keep_row_cursor: 0,
      keep_only: false,
      mem_guard: None,
    }
  }

  fn clear_active(&mut self) {
    self.part_active = false;
    self.part_table.clear_release();
    self.part_mem_byte = 0;
    self.part_reader_li.clear();
    self.part_reader_cursor = 0;
    self.keep_bitmap = Vec::new();
    self.keep_row_cursor = 0;
    self.keep_only = false;
    self.mem_guard = None;
  }

  fn drop_all_runs(&mut self) {
    self.clear_active();
    for frame in &mut self.frame_li {
      frame.left_spill.clear();
      if let Some(right) = frame.right_spill.as_mut() {
        right.clear();
      }
    }
    self.frame_li.clear();
  }
}

/// Buffers rows per hash partition and flushes compact runs via `SpillManager`.
struct SetOpPartWriter {
  out_ty: Vec<SqlType>,
  key_col_li: Vec<usize>,
  key_buf: Vec<u8>,
  buf_li: Vec<Vec<DataRow>>,
  buf_byte_li: Vec<usize>,
  buf_byte: usize,
  budget: usize,
  depth: u8,
}

impl SetOpPartWriter {
  fn new(out_ty: Vec<SqlType>, depth: u8, budget: usize) -> Self {
    let key_col_li = (0..out_ty.len()).collect();
    let buf_li = (0..usize::from(DISTINCT_PART_CNT))
      .map(|_| Vec::new())
      .collect();
    Self {
      out_ty,
      key_col_li,
      key_buf: Vec::new(),
      buf_li,
      buf_byte_li: vec![0; usize::from(DISTINCT_PART_CNT)],
      buf_byte: 0,
      budget,
      depth,
    }
  }

  async fn push_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    row: DataRow,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let row_byte = row_work_mem_byte(&row);
    encode_row_key_into(&row, &self.key_col_li, &mut self.key_buf)?;
    let part = setop_partition(&self.key_buf, self.depth);
    if row_byte > self.budget {
      if let Ok(part_u16) = u16::try_from(part) {
        let chunk = DataChunk::from_owned_row_li(self.out_ty.clone(), vec![row])?;
        manager
          .write_run(part_u16, &chunk, RunFilterKind::None, ctx)
          .await?;
      }
      return Ok(());
    }
    if self.buf_byte.saturating_add(row_byte) > self.budget {
      self.flush_all(manager, ctx).await?;
    }
    let mut part_byte = self.buf_byte_li.get(part).copied().unwrap_or(0);
    let full = {
      let Some(buf) = self.buf_li.get_mut(part) else {
        return Ok(());
      };
      buf.push(row);
      part_byte = part_byte.saturating_add(row_byte);
      self.buf_byte = self.buf_byte.saturating_add(row_byte);
      buf.len() >= DISTINCT_SPILL_BATCH_ROW_CNT || part_byte > self.budget
    };
    if let Some(slot) = self.buf_byte_li.get_mut(part) {
      *slot = part_byte;
    }
    if full && let Ok(part_u16) = u16::try_from(part) {
      self.flush_part(manager, part_u16, ctx).await?;
    }
    Ok(())
  }

  async fn flush_part<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(buf) = self.buf_li.get_mut(usize::from(part)) else {
      return Ok(());
    };
    if buf.is_empty() {
      return Ok(());
    }
    let row_li = take(buf);
    let part_byte = self
      .buf_byte_li
      .get_mut(usize::from(part))
      .map(take)
      .unwrap_or(0);
    self.buf_byte = self.buf_byte.saturating_sub(part_byte);
    let chunk = DataChunk::from_owned_row_li(self.out_ty.clone(), row_li)?;
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
    Ok(())
  }

  async fn finish<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.flush_all(manager, ctx).await?;
    Ok(())
  }

  async fn flush_all<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..DISTINCT_PART_CNT {
      self.flush_part(manager, part, ctx).await?;
    }
    Ok(())
  }
}

/// Retained bytes of one buffered spill seed row list.
fn setop_row_li_byte(row_li: &[DataRow], capacity: usize) -> usize {
  row_li.iter().fold(
    capacity.saturating_mul(size_of::<DataRow>()),
    |used, row| used.saturating_add(row_work_mem_byte(row)),
  )
}

/// Retained bytes of a partially read input chunk.
fn setop_tail_byte(tail: Option<&(DataChunk, usize)>) -> usize {
  tail.map_or(0, |(chunk, _)| {
    chunk.byte_len().saturating_add(size_of::<DataChunk>())
  })
}

/// Remaining budget for a partition writer after retaining buffered seeds.
fn setop_writer_budget(budget: usize, retained_byte: usize) -> usize {
  budget.saturating_sub(retained_byte).max(1)
}

/// Inputs buffered when switching `SetOpExec` from memory to disk spill.
struct SetOpSpillSeed {
  left_row_li: Vec<DataRow>,
  left_tail: Option<(DataChunk, usize)>,
  left_exhausted: bool,
  right_row_li: Vec<DataRow>,
  right_tail: Option<(DataChunk, usize)>,
  right_exhausted: bool,
}

type SpillPair = (
  SpillManager<HioSpillDevice>,
  Option<SpillManager<HioSpillDevice>>,
);

impl<B: KvStore> SetOpExec<B> {
  fn acquire_spill_pair<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    need_right: bool,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<SpillPair> {
    let left = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let right = if need_right {
      let Some(fresh) = left.fresh() else {
        return Err(Error::WorkMemExceeded);
      };
      Some(fresh)
    } else {
      None
    };
    Ok((left, right))
  }

  async fn drain_into_writer<D: SqlDialect, P: SysViewHostSpi>(
    writer: &mut SetOpPartWriter,
    manager: &mut SpillManager<HioSpillDevice>,
    row_li: Vec<DataRow>,
    tail: Option<(DataChunk, usize)>,
    input: Option<&mut PhysExec<B>>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for (index, row) in row_li.into_iter().enumerate() {
      ctx.tick(index)?;
      writer.push_row(manager, row, ctx).await?;
    }
    if let Some((chunk, cursor)) = tail {
      for row_idx in cursor..chunk.row_len() {
        ctx.tick(row_idx)?;
        if let Some(row) = chunk.row(row_idx) {
          writer.push_row(manager, row, ctx).await?;
        }
      }
    }
    if let Some(exec) = input {
      while let Some(chunk) = next_boxed(exec, ctx).await? {
        ctx.checkpoint().await?;
        for row_idx in 0..chunk.row_len() {
          ctx.tick(row_idx)?;
          if let Some(row) = chunk.row(row_idx) {
            writer.push_row(manager, row, ctx).await?;
          }
        }
      }
    }
    Ok(())
  }

  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    seed: SetOpSpillSeed,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let need_right = self.kind != SetOpKind::Union;
    let (mut left_spill, mut right_spill) = self.acquire_spill_pair(need_right, ctx)?;
    let budget = effective_work_mem(self.work_mem, ctx);
    let left_retained = setop_row_li_byte(&seed.left_row_li, seed.left_row_li.capacity())
      .saturating_add(setop_tail_byte(seed.left_tail.as_ref()));
    let right_retained = setop_row_li_byte(&seed.right_row_li, seed.right_row_li.capacity())
      .saturating_add(setop_tail_byte(seed.right_tail.as_ref()));
    let total_retained = left_retained.saturating_add(right_retained);
    let mut left_writer = SetOpPartWriter::new(
      self.out_ty.clone(),
      0,
      setop_writer_budget(budget, total_retained),
    );
    let left_exec = (!seed.left_exhausted).then_some(self.left.as_mut());
    Self::drain_into_writer(
      &mut left_writer,
      &mut left_spill,
      seed.left_row_li,
      seed.left_tail,
      left_exec,
      ctx,
    )
    .await?;
    let right_exec = (!seed.right_exhausted).then_some(self.right.as_mut());
    if need_right {
      left_writer.finish(&mut left_spill, ctx).await?;
      let Some(right_mgr) = right_spill.as_mut() else {
        return Err(Error::WorkMemExceeded);
      };
      let right_budget = setop_writer_budget(budget, right_retained);
      let mut right_writer = SetOpPartWriter::new(self.out_ty.clone(), 0, right_budget);
      Self::drain_into_writer(
        &mut right_writer,
        right_mgr,
        seed.right_row_li,
        seed.right_tail,
        right_exec,
        ctx,
      )
      .await?;
      right_writer.finish(right_mgr, ctx).await?;
    } else {
      // `UNION` merges both inputs into the same hash partitions for dedup.
      left_writer.budget = setop_writer_budget(budget, right_retained);
      Self::drain_into_writer(
        &mut left_writer,
        &mut left_spill,
        seed.right_row_li,
        seed.right_tail,
        right_exec,
        ctx,
      )
      .await?;
      left_writer.finish(&mut left_spill, ctx).await?;
    }
    self.spill_state = Some(Box::new(SetOpSpillState::new(SetOpSpillFrame {
      depth: 0,
      left_spill,
      right_spill,
      part_cursor: 0,
    })));
    self.spilling = true;
    self.initialized = true;
    Ok(())
  }

  /// Repartitions an overflowing partition into `DISTINCT_PART_CNT` sub-partitions.
  async fn repartition_top_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    depth: u8,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if depth >= SETOP_MAX_SPILL_DEPTH {
      return Err(Error::WorkMemExceeded);
    }
    let next_depth = depth.saturating_add(1);
    let Some(state) = self.spill_state.as_mut() else {
      return Err(Error::WorkMemExceeded);
    };
    state.clear_active();
    let Some(frame) = state.frame_li.last_mut() else {
      return Err(Error::WorkMemExceeded);
    };
    let Some(mut new_left) = frame.left_spill.fresh() else {
      return Err(Error::WorkMemExceeded);
    };
    let mut new_right = if let Some(old_right) = frame.right_spill.as_ref() {
      let Some(mgr) = old_right.fresh() else {
        return Err(Error::WorkMemExceeded);
      };
      Some(mgr)
    } else {
      None
    };
    let mut left_reader_li = frame
      .left_spill
      .part_reader_li(part, &self.out_ty, None, ctx)
      .await?;
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut left_writer = SetOpPartWriter::new(self.out_ty.clone(), next_depth, budget);
    let mut left_tick = 0usize;
    for reader in &mut left_reader_li {
      while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        ctx.tick(left_tick)?;
        left_tick = left_tick.saturating_add(1);
        left_writer.push_row(&mut new_left, row, ctx).await?;
      }
    }
    drop(left_reader_li);
    left_writer.finish(&mut new_left, ctx).await?;
    drop(left_writer);
    frame.left_spill.drop_part(part);

    if let (Some(old_right), Some(new_right_mgr)) = (frame.right_spill.as_mut(), new_right.as_mut())
    {
      let mut right_reader_li = old_right
        .part_reader_li(part, &self.out_ty, None, ctx)
        .await?;
      let mut right_writer = SetOpPartWriter::new(self.out_ty.clone(), next_depth, budget);
      let mut right_tick = 0usize;
      for reader in &mut right_reader_li {
        while let Some(row) = reader.next_row(ctx).await? {
          ctx.checkpoint().await?;
          ctx.tick(right_tick)?;
          right_tick = right_tick.saturating_add(1);
          right_writer.push_row(new_right_mgr, row, ctx).await?;
        }
      }
      drop(right_reader_li);
      right_writer.finish(new_right_mgr, ctx).await?;
      drop(right_writer);
      old_right.drop_part(part);
    }

    state.frame_li.push(SetOpSpillFrame {
      depth: next_depth,
      left_spill: new_left,
      right_spill: new_right,
      part_cursor: 0,
    });
    Ok(())
  }

  /// Opens the next non-empty partition and pre-validates distinct key memory
  /// before emitting any row so an overflow can always repartition losslessly.
  async fn open_next_spill_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    budget: usize,
    key_col_li: &[usize],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    loop {
      let Some(state) = self.spill_state.as_mut() else {
        return Ok(false);
      };
      let Some(frame) = state.frame_li.last_mut() else {
        return Ok(false);
      };
      if frame.part_cursor >= DISTINCT_PART_CNT {
        if let Some(mut done_frame) = state.frame_li.pop() {
          done_frame.left_spill.clear();
          if let Some(r) = done_frame.right_spill.as_mut() {
            r.clear();
          }
        }
        continue;
      }
      let part = frame.part_cursor;
      let depth = frame.depth;
      frame.part_cursor = part.saturating_add(1);
      let left_cnt = frame.left_spill.part_row_cnt(part);
      let right_cnt = frame
        .right_spill
        .as_ref()
        .map_or(0, |r| r.part_row_cnt(part));
      if left_cnt == 0 && right_cnt == 0 {
        continue;
      }
      if left_cnt == 0 || (self.kind == SetOpKind::Intersect && right_cnt == 0) {
        frame.left_spill.drop_part(part);
        if let Some(right_mgr) = frame.right_spill.as_mut() {
          right_mgr.drop_part(part);
        }
        continue;
      }
      state.clear_active();
      let Some(frame) = state.frame_li.last_mut() else {
        return Ok(false);
      };
      let mut overflow = false;
      let mut mem_guard = ctx.reserve_mem(0)?;
      let mut table_byte = 0usize;
      if let Some(right_mgr) = frame.right_spill.as_mut() {
        let mut right_reader_li = right_mgr
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        'load_right: for reader in &mut right_reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            encode_row_key_into(&row, key_col_li, &mut state.key_buf)?;
            let avail = budget.saturating_sub(state.part_mem_byte);
            let Some(cost) =
              state
                .part_table
                .try_insert_right(&state.key_buf, avail, &mut mem_guard)?
            else {
              overflow = true;
              break 'load_right;
            };
            state.part_mem_byte = state.part_mem_byte.saturating_add(cost);
            table_byte = table_byte.saturating_add(cost);
          }
        }
        drop(right_reader_li);
      }
      if !overflow && !self.all {
        let words = left_cnt.div_ceil(64);
        let bitmap_byte = words.saturating_mul(size_of::<u64>());
        if bitmap_byte > 0 {
          let next_byte = state.part_mem_byte.saturating_add(bitmap_byte);
          if next_byte > budget || mem_guard.grow(bitmap_byte).is_err() {
            overflow = true;
          } else {
            state.part_mem_byte = next_byte;
          }
        }
        let mut keep_bitmap = if !overflow {
          vec![0_u64; words]
        } else {
          Vec::new()
        };
        if !overflow {
          let mut left_reader_li = frame
            .left_spill
            .part_reader_li(part, &self.out_ty, None, ctx)
            .await?;
          let mut row_idx = 0usize;
          'dedup_left: for reader in &mut left_reader_li {
            while let Some(row) = reader.next_row(ctx).await? {
              ctx.checkpoint().await?;
              encode_row_key_into(&row, key_col_li, &mut state.key_buf)?;
              let avail = budget.saturating_sub(state.part_mem_byte);
              let (keep, cost) = match state.part_table.try_probe_left(
                self.kind,
                false,
                &state.key_buf,
                avail,
                &mut mem_guard,
              )? {
                SetOpProbe::Ok { emit, added } => (emit, added),
                SetOpProbe::Overflow => {
                  overflow = true;
                  break 'dedup_left;
                }
              };
              state.part_mem_byte = state.part_mem_byte.saturating_add(cost);
              table_byte = table_byte.saturating_add(cost);
              if keep {
                bitmap_set(&mut keep_bitmap, row_idx);
              }
              row_idx = row_idx.saturating_add(1);
            }
          }
          drop(left_reader_li);
        }
        if !overflow {
          if let Some(right_mgr) = frame.right_spill.as_mut() {
            right_mgr.drop_part(part);
          }
          state.part_table.clear_release();
          mem_guard.shrink(table_byte);
          state.part_mem_byte = bitmap_byte;
          state.part_reader_li = frame
            .left_spill
            .part_reader_li(part, &self.out_ty, None, ctx)
            .await?;
          state.part_reader_cursor = 0;
          state.keep_bitmap = keep_bitmap;
          state.keep_row_cursor = 0;
          state.keep_only = true;
          state.part_depth = depth;
          state.part_id = part;
          state.part_active = true;
          state.mem_guard = Some(mem_guard);
          return Ok(true);
        }
        drop(keep_bitmap);
      } else if !overflow {
        if let Some(right_mgr) = frame.right_spill.as_mut() {
          right_mgr.drop_part(part);
        }
        state.part_reader_li = frame
          .left_spill
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        state.part_reader_cursor = 0;
        state.keep_bitmap = Vec::new();
        state.keep_row_cursor = 0;
        state.keep_only = false;
        state.part_depth = depth;
        state.part_id = part;
        state.part_active = true;
        state.mem_guard = Some(mem_guard);
        return Ok(true);
      }
      drop(mem_guard);
      self.repartition_top_part(part, depth, ctx).await?;
    }
  }

  /// Streams deduplicated / matched rows across spilled hash partitions.
  async fn next_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let key_col_li: Vec<usize> = (0..self.out_ty.len()).collect();
    loop {
      ctx.checkpoint().await?;
      let active = self.spill_state.as_ref().is_some_and(|s| s.part_active);
      if !active && !self.open_next_spill_part(budget, &key_col_li, ctx).await? {
        self.spill_state = None;
        return Ok(None);
      }
      let part = self.spill_state.as_ref().map_or(0, |s| s.part_id);
      let emit = {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        let mut out = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
        while out.len() < DEFAULT_CHUNK_ROW_CNT {
          ctx.tick(out.len())?;
          let mut next_row = None;
          while let Some(reader) = state.part_reader_li.get_mut(state.part_reader_cursor) {
            if let Some(row) = reader.next_row(ctx).await? {
              next_row = Some(row);
              break;
            }
            state.part_reader_cursor = state.part_reader_cursor.saturating_add(1);
          }
          let Some(row) = next_row else {
            break;
          };
          if state.keep_only {
            let row_idx = state.keep_row_cursor;
            state.keep_row_cursor = row_idx.saturating_add(1);
            if bitmap_get(&state.keep_bitmap, row_idx) {
              out.push(row);
            }
          } else {
            encode_row_key_into(&row, &key_col_li, &mut state.key_buf)?;
            let emit_row = state.part_table.probe_left_all(self.kind, &state.key_buf);
            if emit_row {
              out.push(row);
            }
          }
        }
        out
      };
      if !emit.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), emit)?));
      }
      if let Some(state) = self.spill_state.as_mut() {
        state.clear_active();
        if let Some(frame) = state.frame_li.last_mut() {
          frame.left_spill.drop_part(part);
        }
      }
    }
  }
}
