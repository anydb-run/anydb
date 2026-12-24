/// Estimated bytes of one key entry stored in `HashSet<SmallVec<[u8; 32]>>`.
/// Keys `<= 32` bytes stay inline inside the bucket with zero heap allocation.
#[inline]
const fn distinct_key_byte(key_len: usize) -> usize {
  let heap_len = if key_len > 32 { key_len } else { 0 };
  heap_len
    .saturating_add(size_of::<SmallVec<[u8; 32]>>())
    .saturating_add(8)
}

/// Grace partition count of an external duplicate removal.
const DISTINCT_PART_CNT: u16 = 16;

/// Rows accumulated per hash partition before one spill batch is sealed.
const DISTINCT_SPILL_BATCH_ROW_CNT: usize = 256;

/// Effective memory budget shared by every blocking operator.
///
/// The operator's own budget, the executor `work_mem` and the configured
/// spill threshold all apply; the smallest non-zero value wins.
pub(crate) fn effective_work_mem<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  work_mem: usize,
  ctx: &ExecContext<D, P, B>,
) -> usize {
  work_mem.min(ctx.work_mem).min(ctx.spill_budget()).max(1)
}

/// Hash partition of one encoded key.
#[inline]
fn distinct_partition(key: &[u8]) -> usize {
  (ihash::hash64(key) % u64::from(DISTINCT_PART_CNT)) as usize
}

/// Inline small key buffer (`<= 32` bytes stays stack/bucket-inline without heap alloc).
type DistinctKey = SmallVec<[u8; 32]>;

/// Exact duplicate removal over the key columns.
///
/// `xor_filter` is never used here: a false positive would delete a unique row.
/// Once the resident key set would cross `work_mem`, the operator partitions
/// both the already seen keys and every later row by key hash, then dedups one
/// partition at a time with streaming readers.
pub struct DistinctExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  key_col_li: Vec<usize>,
  seen: HashSet<DistinctKey>,
  /// Encoded bytes retained by `seen`, accumulated across every pull.
  seen_byte: usize,
  /// Columnar output batch accumulated across sparse input batches.
  pending_out: Option<DataChunk>,
  /// Input chunk partially drained across output batches.
  chunk: Option<DataChunk>,
  /// Next row of `chunk` still to consume.
  chunk_cursor: usize,
  /// Reused encoding buffer for every key comparison and partition hash.
  key_buf: DistinctKey,
  /// Columnar batches waiting in each hash partition for one compact spill run.
  part_chunk_li: Vec<Option<DataChunk>>,
  /// Bytes retained by all pending partition batches.
  part_buf_byte: usize,
  /// Bytes retained by the per-partition seed key sets.
  seed_byte: usize,
  done: bool,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  spilling: bool,
  part_cursor: u16,
  seed_part_li: Vec<HashSet<DistinctKey>>,
  part_seen: HashSet<DistinctKey>,
  part_reader_li: Vec<SpillRunReader<SpillBackend>>,
  part_reader_cursor: usize,
  part_chunk: Option<DataChunk>,
  part_chunk_cursor: usize,
}

impl<B: KvStore> DistinctExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, out_ty: Vec<SqlType>, key_col_li: Vec<usize>) -> Self {
    Self {
      out_ty,
      input,
      key_col_li,
      seen: HashSet::default(),
      seen_byte: 0,
      pending_out: None,
      chunk: None,
      chunk_cursor: 0,
      key_buf: DistinctKey::new(),
      part_chunk_li: (0..usize::from(DISTINCT_PART_CNT))
        .map(|_| None)
        .collect(),
      part_buf_byte: 0,
      seed_byte: 0,
      done: false,
      spill: None,
      work_mem: 64 * 1024 * 1024,
      spilling: false,
      part_cursor: 0,
      seed_part_li: Vec::new(),
      part_seen: HashSet::default(),
      part_reader_li: Vec::new(),
      part_reader_cursor: 0,
      part_chunk: None,
      part_chunk_cursor: 0,
    }
  }

  /// Uses a caller-provided device for partitioned duplicate removal.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Replaces the memory budget of the resident key set.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Restarts the input scan and clears the duplicate set.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    // A previous round may have been interrupted before every spilled run was
    // consumed; dropping them keeps stale rows out of the next round.
    if let Some(spill) = self.spill.as_mut() {
      spill.clear();
    }
    self.seen.clear();
    self.seen_byte = 0;
    self.pending_out = None;
    self.chunk = None;
    self.chunk_cursor = 0;
    self.key_buf.clear();
    for slot in &mut self.part_chunk_li {
      *slot = None;
    }
    self.part_buf_byte = 0;
    self.seed_byte = 0;
    self.done = false;
    self.spilling = false;
    self.part_cursor = 0;
    self.seed_part_li.clear();
    self.part_seen.clear();
    self.part_reader_li.clear();
    self.part_reader_cursor = 0;
    self.part_chunk = None;
    self.part_chunk_cursor = 0;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.spilling {
      return self.next_spill_chunk(ctx).await;
    }
    let work_mem = effective_work_mem(self.work_mem, ctx);
    let mut keep_li = Vec::new();
    while !self.done {
      ctx.checkpoint().await?;
      if self.chunk.is_none() {
        let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
          self.done = true;
          break;
        };
        if chunk.is_empty() {
          continue;
        }
        self.chunk = Some(chunk);
        self.chunk_cursor = 0;
      }
      let Some(chunk) = self.chunk.take() else {
        continue;
      };
      let row_cnt = chunk.row_len();
      let start_cursor = self.chunk_cursor;
      if start_cursor >= row_cnt {
        self.chunk_cursor = 0;
        continue;
      }
      let pending_len = self.pending_out.as_ref().map_or(0, DataChunk::row_len);
      keep_li.clear();
      let mut spill_at: Option<usize> = None;
      let mut emit_at: Option<usize> = None;
      {
        let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
        for row_idx in start_cursor..row_cnt {
          ctx.tick(row_idx)?;
          chunk.datum_li_into(row_idx, &mut col_buf)?;
          encode_eq_key_col_li(&col_buf, &self.key_col_li, &mut self.key_buf)?;
          // Only unique keys are retained by `seen`; duplicate input rows must
          // not count against the memory budget.
          if !self.seen.contains(self.key_buf.as_slice()) {
            let key_byte = distinct_key_byte(self.key_buf.len());
            self.seen.insert(self.key_buf.clone());
            self.seen_byte = self.seen_byte.saturating_add(key_byte);
            keep_li.push(row_idx);
          }
          if self.seen_byte > work_mem || ctx.mem_pressure().should_spill() {
            spill_at = Some(row_idx.saturating_add(1));
            break;
          }
          if pending_len.saturating_add(keep_li.len()) >= DEFAULT_CHUNK_ROW_CNT {
            emit_at = Some(row_idx.saturating_add(1));
            break;
          }
        }
      }
      if let Some(next_cursor) = spill_at {
        self.append_keep_rows(&chunk, start_cursor, &keep_li)?;
        self.chunk_cursor = 0;
        self.start_spill(chunk, next_cursor, ctx).await?;
        return self.next_spill_chunk(ctx).await;
      }
      if let Some(next_cursor) = emit_at {
        if next_cursor < row_cnt {
          self.chunk_cursor = next_cursor;
          let emitted = if self.pending_out.is_none() {
            chunk.select(&keep_li)?
          } else {
            self.append_keep_rows(&chunk, start_cursor, &keep_li)?;
            self
              .pending_out
              .take()
              .ok_or(Error::Invalid("distinct pending output is missing"))?
          };
          self.chunk = Some(chunk);
          return Ok(Some(emitted));
        }
        self.chunk_cursor = 0;
        let emitted = if self.pending_out.is_none() && start_cursor == 0 && keep_li.len() == row_cnt
        {
          chunk
        } else if self.pending_out.is_none() {
          chunk.select(&keep_li)?
        } else {
          self.append_keep_rows(&chunk, start_cursor, &keep_li)?;
          self
            .pending_out
            .take()
            .ok_or(Error::Invalid("distinct pending output is missing"))?
        };
        return Ok(Some(emitted));
      }
      self.chunk_cursor = 0;
      if !keep_li.is_empty() {
        if self.pending_out.is_none() && start_cursor == 0 && keep_li.len() == row_cnt {
          self.pending_out = Some(chunk);
        } else {
          self.append_keep_rows(&chunk, start_cursor, &keep_li)?;
        }
      }
    }
    Ok(self.pending_out.take().filter(|chunk| !chunk.is_empty()))
  }

  fn append_keep_rows(
    &mut self,
    chunk: &DataChunk,
    start_cursor: usize,
    keep_li: &[usize],
  ) -> Result<()> {
    if keep_li.is_empty() {
      return Ok(());
    }
    let full_chunk = start_cursor == 0 && keep_li.len() == chunk.row_len();
    match self.pending_out.as_mut() {
      Some(out) if full_chunk => out.append(chunk)?,
      Some(out) => {
        let selected = chunk.select(keep_li)?;
        out.append(&selected)?;
      }
      None if full_chunk => {
        self.pending_out = Some(chunk.clone());
      }
      None => {
        self.pending_out = Some(chunk.select(keep_li)?);
      }
    }
    Ok(())
  }

  /// Partitions every seen key and buffered row by key hash, then drains the
  /// remaining input into per-shard spill batches.
  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    row_cursor: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut manager = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let mut seed_part_li: Vec<HashSet<DistinctKey>> = (0..usize::from(DISTINCT_PART_CNT))
      .map(|_| HashSet::default())
      .collect();
    let mut seed_byte = 0usize;
    let seen = take(&mut self.seen);
    for (index, key) in seen.into_iter().enumerate() {
      ctx.tick(index)?;
      seed_byte = seed_byte.saturating_add(distinct_key_byte(key.len()));
      let part = distinct_partition(&key);
      if let Some(slot) = seed_part_li.get_mut(part) {
        slot.insert(key);
      }
    }
    self.seed_byte = seed_byte;
    let pending_out = self.pending_out.take();
    // Pending rows were never emitted, so their keys are not part of the seed
    // set that suppresses duplicates against already returned rows.
    if let Some(pending_chunk) = pending_out {
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(pending_chunk.col_len());
      for index in 0..pending_chunk.row_len() {
        ctx.tick(index)?;
        pending_chunk.datum_li_into(index, &mut col_buf)?;
        encode_eq_key_col_li(&col_buf, &self.key_col_li, &mut self.key_buf)?;
        let part = distinct_partition(self.key_buf.as_slice());
        if let Some(slot) = seed_part_li.get_mut(part) {
          slot.remove(self.key_buf.as_slice());
        }
      }
      self
        .stage_spill_chunk(&mut manager, &pending_chunk, 0, budget, ctx)
        .await?;
    }
    if row_cursor < chunk.row_len() {
      self
        .stage_spill_chunk(&mut manager, &chunk, row_cursor, budget, ctx)
        .await?;
    }
    drop(chunk);
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      self
        .stage_spill_chunk(&mut manager, &chunk, 0, budget, ctx)
        .await?;
    }
    self.flush_all_spill_parts(&mut manager, ctx).await?;
    self.done = true;
    self.spill = Some(manager);
    self.seed_part_li = seed_part_li;
    self.spilling = true;
    self.seen_byte = 0;
    self.part_cursor = 0;
    Ok(())
  }

  /// Partitions rows in `chunk[start..]` directly by hash into columnar shard batches.
  async fn stage_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    chunk: &DataChunk,
    start: usize,
    budget: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if start >= chunk.row_len() {
      return Ok(());
    }
    let part_cnt = usize::from(DISTINCT_PART_CNT);
    let mut part_idx_li: Vec<Vec<usize>> = (0..part_cnt).map(|_| Vec::new()).collect();
    {
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for index in start..chunk.row_len() {
        ctx.tick(index)?;
        chunk.datum_li_into(index, &mut col_buf)?;
        encode_eq_key_col_li(&col_buf, &self.key_col_li, &mut self.key_buf)?;
        let part = distinct_partition(self.key_buf.as_slice());
        if let Some(slot) = part_idx_li.get_mut(part) {
          slot.push(index);
        }
      }
    }
    for (part, idx_li) in part_idx_li.into_iter().enumerate() {
      if idx_li.is_empty() {
        continue;
      }
      let slice_chunk = chunk.select(&idx_li)?;
      let slice_byte = slice_chunk.byte_len();
      if self
        .seed_byte
        .saturating_add(self.part_buf_byte)
        .saturating_add(slice_byte)
        > budget
      {
        self.flush_all_spill_parts(manager, ctx).await?;
      }
      let full = {
        let Some(slot) = self.part_chunk_li.get_mut(part) else {
          continue;
        };
        let before = slot.as_ref().map_or(0, DataChunk::byte_len);
        match slot.as_mut() {
          Some(existing) => existing.append(&slice_chunk)?,
          None => *slot = Some(slice_chunk),
        }
        let after = slot.as_ref().map_or(0, DataChunk::byte_len);
        self.part_buf_byte = self
          .part_buf_byte
          .saturating_sub(before)
          .saturating_add(after);
        slot
          .as_ref()
          .is_some_and(|c| c.row_len() >= DISTINCT_SPILL_BATCH_ROW_CNT)
          || self.seed_byte.saturating_add(self.part_buf_byte) > budget
      };
      if full && let Ok(part_u16) = u16::try_from(part) {
        self.flush_spill_part(manager, part_u16, ctx).await?;
      }
    }
    Ok(())
  }

  async fn flush_all_spill_parts<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..DISTINCT_PART_CNT {
      self.flush_spill_part(manager, part, ctx).await?;
    }
    Ok(())
  }

  /// Seals one shard's buffered columnar batch into a single spill run.
  async fn flush_spill_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(slot) = self.part_chunk_li.get_mut(usize::from(part)) else {
      return Ok(());
    };
    let Some(chunk) = slot.take() else {
      return Ok(());
    };
    self.part_buf_byte = self.part_buf_byte.saturating_sub(chunk.byte_len());
    if chunk.is_empty() {
      return Ok(());
    }
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
    Ok(())
  }

  /// Streams one spilled partition at a time, deduplicating against its seed.
  async fn next_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut keep_li = Vec::new();
    let mut out_chunk: Option<DataChunk> = None;
    loop {
      if self.part_cursor >= DISTINCT_PART_CNT {
        self.spill = None;
        self.seed_part_li.clear();
        self.seed_byte = 0;
        self.part_seen.clear();
        self.part_reader_li.clear();
        self.part_chunk = None;
        self.part_chunk_cursor = 0;
        return Ok(out_chunk.filter(|c| !c.is_empty()));
      }
      if self.part_reader_li.is_empty() && self.part_reader_cursor == 0 && self.part_chunk.is_none()
      {
        let part = self.part_cursor;
        let part_index = usize::from(part);
        self.part_seen = self
          .seed_part_li
          .get_mut(part_index)
          .map(take)
          .unwrap_or_default();
        self.seen_byte = self.part_seen.iter().fold(0usize, |acc, key| {
          acc.saturating_add(distinct_key_byte(key.len()))
        });
        self.seed_byte = self.seed_byte.saturating_sub(self.seen_byte);
        if usize::from(part).saturating_add(1) >= usize::from(DISTINCT_PART_CNT) {
          self.seed_part_li.clear();
          self.seed_part_li.shrink_to_fit();
          self.seed_byte = 0;
        }
        let Some(mut manager) = self.spill.take() else {
          return Ok(out_chunk.filter(|c| !c.is_empty()));
        };
        self.part_reader_li = manager
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        self.spill = Some(manager);
        self.part_reader_cursor = 0;
        self.part_chunk = None;
        self.part_chunk_cursor = 0;
      }
      loop {
        if self.part_chunk.is_none() {
          self.part_chunk = self.next_part_chunk(ctx).await?;
          self.part_chunk_cursor = 0;
        }
        let Some(chunk) = self.part_chunk.take() else {
          break;
        };
        let row_cnt = chunk.row_len();
        let start_cursor = self.part_chunk_cursor;
        let cur_out_len = out_chunk.as_ref().map_or(0, DataChunk::row_len);
        keep_li.clear();
        let mut emit_at: Option<usize> = None;
        {
          let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
          for row_idx in start_cursor..row_cnt {
            ctx.tick(row_idx)?;
            chunk.datum_li_into(row_idx, &mut col_buf)?;
            encode_eq_key_col_li(&col_buf, &self.key_col_li, &mut self.key_buf)?;
            if !self.part_seen.contains(self.key_buf.as_slice()) {
              let key_byte = distinct_key_byte(self.key_buf.len());
              self.part_seen.insert(self.key_buf.clone());
              self.seen_byte = self.seen_byte.saturating_add(key_byte);
              ensure_work_mem(self.seen_byte, budget)?;
              keep_li.push(row_idx);
              if cur_out_len.saturating_add(keep_li.len()) >= DEFAULT_CHUNK_ROW_CNT {
                emit_at = Some(row_idx.saturating_add(1));
                break;
              }
            }
          }
        }
        if !keep_li.is_empty() {
          let full_chunk = start_cursor == 0 && keep_li.len() == row_cnt;
          match out_chunk.as_mut() {
            Some(out) if full_chunk => out.append(&chunk)?,
            Some(out) => {
              let selected = chunk.select(&keep_li)?;
              out.append(&selected)?;
            }
            None if full_chunk => out_chunk = Some(chunk.clone()),
            None => out_chunk = Some(chunk.select(&keep_li)?),
          }
        }
        if let Some(next_cursor) = emit_at {
          if next_cursor < row_cnt {
            self.part_chunk = Some(chunk);
            self.part_chunk_cursor = next_cursor;
          } else {
            self.part_chunk_cursor = 0;
          }
          return Ok(out_chunk);
        }
        self.part_chunk_cursor = 0;
      }
      self.part_reader_li.clear();
      self.part_reader_cursor = 0;
      self.part_chunk = None;
      self.part_chunk_cursor = 0;
      self.part_seen.clear();
      self.seen_byte = 0;
      if let Some(manager) = self.spill.as_mut() {
        manager.drop_part(self.part_cursor);
      }
      self.part_cursor = self.part_cursor.saturating_add(1);
      if let Some(chunk) = out_chunk.take().filter(|c| !c.is_empty()) {
        return Ok(Some(chunk));
      }
    }
  }

  async fn next_part_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    while let Some(reader) = self.part_reader_li.get_mut(self.part_reader_cursor) {
      if let Some(chunk) = reader.next_chunk(ctx).await? {
        return Ok(Some(chunk));
      }
      self.part_reader_cursor = self.part_reader_cursor.saturating_add(1);
    }
    Ok(None)
  }
}

impl<B: KvStore> ExecutorMeta for DistinctExec<B> {
  fn name(&self) -> &'static str {
    "Distinct"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
