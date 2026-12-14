/// Grace partition count of an external duplicate removal.
const DISTINCT_PART_CNT: u16 = 16;

/// Exact duplicate removal over the key columns.
///
/// `xor_filter` is never used here: a false positive would delete a unique row.
/// Once the resident key set would cross `work_mem`, the operator partitions
/// both the already seen keys and every later row by key hash, then dedups one
/// partition at a time with streaming readers.
pub struct DistinctExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  key_col_li: Vec<usize>,
  seen: HashSet<Vec<u8>>,
  /// Encoded bytes retained by `seen`, accumulated across every pull.
  seen_byte: usize,
  pending: Vec<DataRow>,
  done: bool,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  spilling: bool,
  part_cursor: u16,
  seed_part_li: Vec<HashSet<Vec<u8>>>,
  part_seen: HashSet<Vec<u8>>,
  part_reader_li: Vec<SpillRunReader<SpillBackend>>,
  part_reader_cursor: usize,
}

impl<B: KvClient> DistinctExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, out_ty: Vec<SqlType>, key_col_li: Vec<usize>) -> Self {
    Self {
      out_ty,
      input,
      key_col_li,
      seen: HashSet::default(),
      seen_byte: 0,
      pending: Vec::new(),
      done: false,
      spill: None,
      work_mem: 64 * 1024 * 1024,
      spilling: false,
      part_cursor: 0,
      seed_part_li: Vec::new(),
      part_seen: HashSet::default(),
      part_reader_li: Vec::new(),
      part_reader_cursor: 0,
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
    self.pending.clear();
    self.done = false;
    self.spilling = false;
    self.part_cursor = 0;
    self.seed_part_li.clear();
    self.part_seen.clear();
    self.part_reader_li.clear();
    self.part_reader_cursor = 0;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.spilling {
      return self.next_spill_chunk(ctx).await;
    }
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    while !self.done {
      ctx.checkpoint().await?;
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        self.done = true;
        break;
      };
      let mut row_iter = chunk.row_iter();
      while let Some(row) = row_iter.next() {
        let key = row_key(&row, &self.key_col_li)?;
        let key_byte = key.len();
        // Only unique keys are retained by `seen`; duplicate input rows must
        // not count against the memory budget.
        if self.seen.insert(key) {
          self.seen_byte = self.seen_byte.saturating_add(key_byte);
          self.pending.push(row);
        }
        if self.seen_byte > work_mem {
          let rest: Vec<DataRow> = row_iter.collect();
          self.start_spill(rest, ctx).await?;
          return self.next_spill_chunk(ctx).await;
        }
        if self.pending.len() >= DEFAULT_CHUNK_ROW_CNT {
          let row_li = take(&mut self.pending);
          return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
        }
      }
    }
    if self.pending.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.pending);
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }

  /// Partitions every seen key and buffered row by key hash, then drains the
  /// remaining input into the same partitions.
  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    rest: Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut manager = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let mut seed_part_li: Vec<HashSet<Vec<u8>>> =
      (0..usize::from(DISTINCT_PART_CNT)).map(|_| HashSet::default()).collect();
    for key in self.seen.drain() {
      let part = (ihash::hash64(key.as_slice()) % u64::from(DISTINCT_PART_CNT)) as usize;
      if let Some(slot) = seed_part_li.get_mut(part) {
        slot.insert(key);
      }
    }
    let pending = take(&mut self.pending);
    // Pending row_li were never emitted, so their keys are not part of the seed
    // set that suppresses duplicates against already returned row_li.
    for row in &pending {
      let key = row_key(row, &self.key_col_li)?;
      let part = (ihash::hash64(key.as_slice()) % u64::from(DISTINCT_PART_CNT)) as usize;
      if let Some(slot) = seed_part_li.get_mut(part) {
        slot.remove(&key);
      }
    }
    self
      .write_distinct_part_li(&mut manager, pending, ctx)
      .await?;
    self
      .write_distinct_part_li(&mut manager, rest, ctx)
      .await?;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      self
        .write_distinct_part_li(&mut manager, chunk.row_iter().collect(), ctx)
        .await?;
    }
    self.done = true;
    self.spill = Some(manager);
    self.seed_part_li = seed_part_li;
    self.spilling = true;
    self.seen_byte = 0;
    self.part_cursor = 0;
    Ok(())
  }

  /// Writes one batch of row_li into their key-hash partitions.
  async fn write_distinct_part_li<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<SpillBackend>,
    row_li: Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<DataRow>> =
      (0..usize::from(DISTINCT_PART_CNT)).map(|_| Vec::new()).collect();
    for row in row_li {
      let key = row_key(&row, &self.key_col_li)?;
      let part = (ihash::hash64(key.as_slice()) % u64::from(DISTINCT_PART_CNT)) as usize;
      if let Some(slot) = part_li.get_mut(part) {
        slot.push(row);
      }
    }
    for (part, row_li) in part_li.into_iter().enumerate() {
      if row_li.is_empty() {
        continue;
      }
      let Ok(part) = u16::try_from(part) else {
        continue;
      };
      let chunk = DataChunk::from_row_iter(self.out_ty.clone(), row_li)?;
      manager
        .write_run(part, &chunk, RunFilterKind::None, ctx)
        .await?;
    }
    Ok(())
  }

  /// Streams one spilled partition at a time, deduplicating against its seed.
  async fn next_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if self.part_cursor >= DISTINCT_PART_CNT {
        self.spill = None;
        self.seed_part_li.clear();
        self.part_seen.clear();
        self.part_reader_li.clear();
        return Ok(None);
      }
      if self.part_reader_li.is_empty() && self.part_reader_cursor == 0 {
        let part = self.part_cursor;
        let part_index = usize::from(part);
        self.part_seen = self
          .seed_part_li
          .get_mut(part_index)
          .map(take)
          .unwrap_or_default();
        let Some(mut manager) = self.spill.take() else {
          return Ok(None);
        };
        self.part_reader_li = manager
          .part_reader_li(part, &self.out_ty, None, ctx)
          .await?;
        self.spill = Some(manager);
        self.part_reader_cursor = 0;
      }
      let mut out = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
      while out.len() < DEFAULT_CHUNK_ROW_CNT {
        let Some(row) = self.next_part_row(ctx).await? else {
          break;
        };
        let key = row_key(&row, &self.key_col_li)?;
        if self.part_seen.insert(key.clone()) {
          self.seen_byte = self.seen_byte.saturating_add(key.len());
          ensure_work_mem(self.seen_byte, ctx.work_mem)?;
          out.push(row);
        }
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out)?));
      }
      self.part_reader_li.clear();
      self.part_reader_cursor = 0;
      self.part_seen.clear();
      self.seen_byte = 0;
      self.part_cursor = self.part_cursor.saturating_add(1);
    }
  }

  async fn next_part_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    while let Some(reader) = self.part_reader_li.get_mut(self.part_reader_cursor) {
      if let Some(row) = reader.next_row(ctx).await? {
        return Ok(Some(row));
      }
      self.part_reader_cursor = self.part_reader_cursor.saturating_add(1);
    }
    Ok(None)
  }
}

impl<B: KvClient> ExecutorMeta for DistinctExec<B> {
  fn name(&self) -> &'static str {
    "Distinct"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

