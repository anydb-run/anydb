// External hash-partitioned spill path for `SetOpExec`.

/// Maximum recursive hash-partition depth before reporting `WorkMemExceeded`.
const SETOP_MAX_SPILL_DEPTH: u8 = 4;
const SETOP_EMPTY_SLOT: u32 = u32::MAX;
const SETOP_INIT_CAP: usize = 16;

#[derive(Clone, Copy)]
struct SetOpEntry {
  off: u32,
  len: u32,
  hash: u64,
  next: u32,
  right_cnt: usize,
  seen: bool,
}

/// Arena-backed single-probe hash table shared by in-memory and spilled `SetOpExec` paths.
#[derive(Default)]
struct SetOpKeyTable {
  arena: Vec<u8>,
  entry_li: Vec<SetOpEntry>,
  slot_li: Vec<u32>,
  mask: usize,
}

impl SetOpKeyTable {
  fn clear(&mut self) {
    self.arena.clear();
    self.entry_li.clear();
    self.slot_li.fill(SETOP_EMPTY_SLOT);
  }

  fn ensure_capacity(&mut self, extra_key_len: usize) -> Result<usize> {
    let mut slot_growth = 0usize;
    if self.slot_li.is_empty() {
      self.slot_li.resize(SETOP_INIT_CAP, SETOP_EMPTY_SLOT);
      self.mask = SETOP_INIT_CAP - 1;
      slot_growth = SETOP_INIT_CAP.saturating_mul(size_of::<u32>());
    } else if self.entry_li.len().saturating_add(1).saturating_mul(2) > self.slot_li.len() {
      let prev_cap = self.slot_li.len();
      let next_cap = prev_cap.saturating_mul(2);
      let next_mask = next_cap - 1;
      let mut next_slots = vec![SETOP_EMPTY_SLOT; next_cap];
      for (idx, entry) in self.entry_li.iter_mut().enumerate() {
        let bucket = (entry.hash as usize) & next_mask;
        entry.next = next_slots[bucket];
        next_slots[bucket] = idx as u32;
      }
      self.slot_li = next_slots;
      self.mask = next_mask;
      slot_growth = next_cap
        .saturating_sub(prev_cap)
        .saturating_mul(size_of::<u32>());
    }
    if u32::try_from(self.arena.len().saturating_add(extra_key_len)).is_err()
      || u32::try_from(self.entry_li.len()).is_err()
    {
      return Err(Error::WorkMemExceeded);
    }
    Ok(slot_growth)
  }

  fn find_idx(&self, hash: u64, key: &[u8]) -> Option<usize> {
    if self.slot_li.is_empty() {
      return None;
    }
    let mut cur = self.slot_li[(hash as usize) & self.mask];
    while cur != SETOP_EMPTY_SLOT {
      let idx = cur as usize;
      let entry = self.entry_li[idx];
      if entry.hash == hash {
        let start = entry.off as usize;
        let end = start + entry.len as usize;
        if self.arena.get(start..end) == Some(key) {
          return Some(idx);
        }
      }
      cur = entry.next;
    }
    None
  }

  fn insert_entry(
    &mut self,
    hash: u64,
    key: &[u8],
    right_cnt: usize,
    seen: bool,
  ) -> Result<usize> {
    let slot_growth = self.ensure_capacity(key.len())?;
    let off = self.arena.len() as u32;
    let len = u32::try_from(key.len()).map_err(|_| Error::WorkMemExceeded)?;
    self.arena.extend_from_slice(key);
    let idx = self.entry_li.len() as u32;
    let bucket = (hash as usize) & self.mask;
    let next = self.slot_li[bucket];
    self.slot_li[bucket] = idx;
    self.entry_li.push(SetOpEntry {
      off,
      len,
      hash,
      next,
      right_cnt,
      seen,
    });
    Ok(
      slot_growth
        .saturating_add(key.len())
        .saturating_add(size_of::<SetOpEntry>()),
    )
  }

  /// Inserts one right-side key in a single lookup, returning newly retained bytes (`0` on duplicate).
  fn insert_right(&mut self, key: &[u8]) -> Result<usize> {
    let hash = ihash::hash64(key);
    if let Some(idx) = self.find_idx(hash, key) {
      let slot = &mut self.entry_li[idx];
      slot.right_cnt = slot.right_cnt.saturating_add(1);
      return Ok(0);
    }
    self.insert_entry(hash, key, 1, false)
  }

  /// Evaluates and updates one left-side row in a single lookup (`emit`, `added_bytes`).
  fn probe_left(&mut self, kind: SetOpKind, all: bool, key: &[u8]) -> Result<(bool, usize)> {
    let hash = ihash::hash64(key);
    match kind {
      SetOpKind::Union => {
        if self.find_idx(hash, key).is_some() {
          return Ok((false, 0));
        }
        let added = self.insert_entry(hash, key, 0, true)?;
        Ok((true, added))
      }
      SetOpKind::Intersect => {
        let Some(idx) = self.find_idx(hash, key) else {
          return Ok((false, 0));
        };
        let entry = &mut self.entry_li[idx];
        if all {
          if entry.right_cnt > 0 {
            entry.right_cnt -= 1;
            return Ok((true, 0));
          }
          Ok((false, 0))
        } else if entry.right_cnt > 0 && !entry.seen {
          entry.seen = true;
          Ok((true, 0))
        } else {
          Ok((false, 0))
        }
      }
      SetOpKind::Except => {
        if let Some(idx) = self.find_idx(hash, key) {
          let entry = &mut self.entry_li[idx];
          if all {
            if entry.right_cnt > 0 {
              entry.right_cnt -= 1;
              return Ok((false, 0));
            }
            return Ok((true, 0));
          }
          if entry.right_cnt > 0 || entry.seen {
            return Ok((false, 0));
          }
          entry.seen = true;
          return Ok((true, 0));
        }
        if all {
          Ok((true, 0))
        } else {
          let added = self.insert_entry(hash, key, 0, true)?;
          Ok((true, added))
        }
      }
    }
  }
}

/// Computes a depth-seeded hash partition in `0..DISTINCT_PART_CNT`.
#[inline]
fn setop_partition(key: &[u8], depth: u8) -> usize {
  salted_partition(key, depth, DISTINCT_PART_CNT)
}

/// One pending recursive partition frame for external set operations.
struct SetOpSpillFrame {
  depth: u8,
  left_spill: SpillManager<SpillBackend>,
  right_spill: Option<SpillManager<SpillBackend>>,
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
  part_reader_li: Vec<SpillRunReader<SpillBackend>>,
  part_reader_cursor: usize,
  /// Pre-computed output rows for distinct partitions validated against `work_mem`.
  out_li: Vec<DataRow>,
  out_cursor: usize,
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
      out_li: Vec::new(),
      out_cursor: 0,
    }
  }

  fn clear_active(&mut self) {
    self.part_active = false;
    self.part_table.clear();
    self.part_mem_byte = 0;
    self.part_reader_li.clear();
    self.part_reader_cursor = 0;
    self.out_li.clear();
    self.out_cursor = 0;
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
    manager: &mut SpillManager<SpillBackend>,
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
    manager: &mut SpillManager<SpillBackend>,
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
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.flush_all(manager, ctx).await?;
    Ok(())
  }

  async fn flush_all<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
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
  SpillManager<SpillBackend>,
  Option<SpillManager<SpillBackend>>,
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
    manager: &mut SpillManager<SpillBackend>,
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
    let mut new_right = if frame.right_spill.is_some() {
      let Some(mgr) = frame.left_spill.fresh() else {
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
    for reader in &mut left_reader_li {
      while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        left_writer.push_row(&mut new_left, row, ctx).await?;
      }
    }
    drop(left_reader_li);
    left_writer.finish(&mut new_left, ctx).await?;
    frame.left_spill.drop_part(part);

    if let (Some(old_right), Some(new_right_mgr)) = (frame.right_spill.as_mut(), new_right.as_mut())
    {
      let mut right_reader_li = old_right
        .part_reader_li(part, &self.out_ty, None, ctx)
        .await?;
      let mut right_writer = SetOpPartWriter::new(self.out_ty.clone(), next_depth, budget);
      for reader in &mut right_reader_li {
        while let Some(row) = reader.next_row(ctx).await? {
          ctx.checkpoint().await?;
          right_writer.push_row(new_right_mgr, row, ctx).await?;
        }
      }
      drop(right_reader_li);
      right_writer.finish(new_right_mgr, ctx).await?;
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
      if self.kind == SetOpKind::Intersect && right_cnt == 0 {
        frame.left_spill.drop_part(part);
        continue;
      }
      state.clear_active();
      let Some(frame) = state.frame_li.last_mut() else {
        return Ok(false);
      };
      let mut overflow = false;
      let mut mem_guard = ctx.reserve_mem(0)?;
      if let Some(right_mgr) = frame.right_spill.as_mut() {
        let mut right_reader_li = right_mgr
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        'load_right: for reader in &mut right_reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            encode_row_key_into(&row, key_col_li, &mut state.key_buf)?;
            let cost = state.part_table.insert_right(&state.key_buf)?;
            if cost > 0 {
              let next_byte = state.part_mem_byte.saturating_add(cost);
              if next_byte > budget || mem_guard.grow(cost).is_err() {
                overflow = true;
                break 'load_right;
              }
              state.part_mem_byte = next_byte;
            }
          }
        }
        drop(right_reader_li);
      }
      if !overflow && !self.all {
        // Deduplicate all unique keys of this partition before emitting so an
        // oversized key set can still repartition without duplicating rows.
        let mut left_reader_li = frame
          .left_spill
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        'dedup_left: for reader in &mut left_reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            encode_row_key_into(&row, key_col_li, &mut state.key_buf)?;
            let (keep, cost) = state.part_table.probe_left(self.kind, false, &state.key_buf)?;
            if keep {
              if cost > 0 {
                let next_byte = state.part_mem_byte.saturating_add(cost);
                if next_byte > budget || mem_guard.grow(cost).is_err() {
                  overflow = true;
                  break 'dedup_left;
                }
                state.part_mem_byte = next_byte;
              }
              let row_byte = row_work_mem_byte(&row);
              let next_row_byte = state.part_mem_byte.saturating_add(row_byte);
              if next_row_byte > budget || mem_guard.grow(row_byte).is_err() {
                overflow = true;
                break 'dedup_left;
              }
              state.part_mem_byte = next_row_byte;
              state.out_li.push(row);
            }
          }
        }
        drop(left_reader_li);
        if !overflow {
          if let Some(right_mgr) = frame.right_spill.as_mut() {
            right_mgr.drop_part(part);
          }
          frame.left_spill.drop_part(part);
          state.part_table.clear();
          state.part_mem_byte = 0;
          state.part_depth = depth;
          state.part_id = part;
          state.part_active = true;
          return Ok(true);
        }
      } else if !overflow {
        if let Some(right_mgr) = frame.right_spill.as_mut() {
          right_mgr.drop_part(part);
        }
        state.part_reader_li = frame
          .left_spill
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        state.part_reader_cursor = 0;
        state.part_depth = depth;
        state.part_id = part;
        state.part_active = true;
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
      if !self.all {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        if let Some(row_li) = take_row_slice(&mut state.out_li, &mut state.out_cursor) {
          return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
        }
        state.clear_active();
        continue;
      }
      // `INTERSECT ALL` / `EXCEPT ALL` stream left rows against resident `part_right_cnt`.
      let part = self.spill_state.as_ref().map_or(0, |s| s.part_id);
      let emit = {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        let _mem_guard = ctx.reserve_mem(state.part_mem_byte)?;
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
          encode_row_key_into(&row, &key_col_li, &mut state.key_buf)?;
          let (emit_row, _) = state.part_table.probe_left(self.kind, true, &state.key_buf)?;
          if emit_row {
            out.push(row);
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

