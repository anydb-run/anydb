/// Estimated heap bytes of one key entry stored in `HashSet<Vec<u8>>`.
#[inline]
const fn distinct_key_byte(key_len: usize) -> usize {
  key_len
    .saturating_add(size_of::<Vec<u8>>())
    .saturating_add(32)
}

/// Grace partition count of an external duplicate removal.
const DISTINCT_PART_CNT: u16 = 16;

/// Rows accumulated per hash partition before one spill batch is sealed.
const DISTINCT_SPILL_BATCH_ROW_CNT: usize = 256;

/// Hash partition of one encoded key.
#[inline]
fn distinct_partition(key: &[u8]) -> usize {
  (ihash::hash64(key) % u64::from(DISTINCT_PART_CNT)) as usize
}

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
  /// Input chunk partially drained across output batches.
  chunk: Option<DataChunk>,
  /// Next row of `chunk` still to consume.
  chunk_cursor: usize,
  /// Reused encoding buffer for every key comparison and partition hash.
  key_buf: Vec<u8>,
  /// Rows waiting in each hash partition for one compact spill batch.
  part_buf_li: Vec<Vec<DataRow>>,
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
      chunk: None,
      chunk_cursor: 0,
      key_buf: Vec::new(),
      part_buf_li: (0..usize::from(DISTINCT_PART_CNT))
        .map(|_| Vec::new())
        .collect(),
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
    self.chunk = None;
    self.chunk_cursor = 0;
    self.key_buf.clear();
    for buf in &mut self.part_buf_li {
      buf.clear();
    }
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
      let row_cnt = self.chunk.as_ref().map_or(0, DataChunk::row_len);
      if self.chunk_cursor >= row_cnt {
        self.chunk = None;
        self.chunk_cursor = 0;
        continue;
      }
      ctx.tick(self.chunk_cursor)?;
      let row = self
        .chunk
        .as_ref()
        .and_then(|chunk| chunk.row(self.chunk_cursor))
        .ok_or(Error::Invalid("distinct input row is missing"))?;
      self.chunk_cursor = self.chunk_cursor.saturating_add(1);
      encode_row_key_into(&row, &self.key_col_li, &mut self.key_buf)?;
      // Only unique keys are retained by `seen`; duplicate input rows must
      // not count against the memory budget.
      if !self.seen.contains(self.key_buf.as_slice()) {
        let key_byte = distinct_key_byte(self.key_buf.len());
        let key = self.key_buf.clone();
        self.seen.insert(key);
        self.seen_byte = self.seen_byte.saturating_add(key_byte);
        self.pending.push(row);
      }
      if self.seen_byte > work_mem || ctx.mem_pressure().should_spill() {
        let chunk = self
          .chunk
          .take()
          .ok_or(Error::Invalid("distinct input chunk is missing"))?;
        let row_cursor = self.chunk_cursor;
        self.chunk_cursor = 0;
        self.start_spill(chunk, row_cursor, ctx).await?;
        return self.next_spill_chunk(ctx).await;
      }
      if self.pending.len() >= DEFAULT_CHUNK_ROW_CNT {
        let row_li = take(&mut self.pending);
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
      }
    }
    if self.pending.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.pending);
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }

  /// Partitions every seen key and buffered row by key hash, then drains the
  /// remaining input into per-shard spill batches.
  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    row_cursor: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut manager = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let mut seed_part_li: Vec<HashSet<Vec<u8>>> = (0..usize::from(DISTINCT_PART_CNT))
      .map(|_| HashSet::default())
      .collect();
    let seen = take(&mut self.seen);
    for (index, key) in seen.into_iter().enumerate() {
      ctx.tick(index)?;
      let part = distinct_partition(&key);
      if let Some(slot) = seed_part_li.get_mut(part) {
        slot.insert(key);
      }
    }
    let pending = take(&mut self.pending);
    // Pending rows were never emitted, so their keys are not part of the seed
    // set that suppresses duplicates against already returned rows.
    for (index, row) in pending.iter().enumerate() {
      ctx.tick(index)?;
      encode_row_key_into(row, &self.key_col_li, &mut self.key_buf)?;
      let part = distinct_partition(&self.key_buf);
      if let Some(slot) = seed_part_li.get_mut(part) {
        slot.remove(&self.key_buf);
      }
    }
    for (index, row) in pending.into_iter().enumerate() {
      ctx.tick(index)?;
      self.stage_spill_row(&mut manager, row, ctx).await?;
    }
    for index in row_cursor..chunk.row_len() {
      ctx.tick(index)?;
      let row = chunk
        .row(index)
        .ok_or(Error::Invalid("distinct input row is missing"))?;
      self.stage_spill_row(&mut manager, row, ctx).await?;
    }
    drop(chunk);
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for index in 0..chunk.row_len() {
        ctx.tick(index)?;
        let row = chunk
          .row(index)
          .ok_or(Error::Invalid("distinct input row is missing"))?;
        self.stage_spill_row(&mut manager, row, ctx).await?;
      }
    }
    for part in 0..DISTINCT_PART_CNT {
      self.flush_spill_part(&mut manager, part, ctx).await?;
    }
    self.done = true;
    self.spill = Some(manager);
    self.seed_part_li = seed_part_li;
    self.spilling = true;
    self.seen_byte = 0;
    self.part_cursor = 0;
    Ok(())
  }

  /// Stages one row into its hash partition, sealing the shard batch when full.
  async fn stage_spill_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    row: DataRow,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    encode_row_key_into(&row, &self.key_col_li, &mut self.key_buf)?;
    let part = distinct_partition(&self.key_buf);
    let full = {
      let Some(buf) = self.part_buf_li.get_mut(part) else {
        return Ok(());
      };
      buf.push(row);
      buf.len() >= DISTINCT_SPILL_BATCH_ROW_CNT
    };
    if full {
      let Ok(part_u16) = u16::try_from(part) else {
        return Ok(());
      };
      self.flush_spill_part(manager, part_u16, ctx).await?;
    }
    Ok(())
  }

  /// Seals one shard's buffered rows into a single spill run.
  async fn flush_spill_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let out_ty = self.out_ty.clone();
    let Some(buf) = self.part_buf_li.get_mut(usize::from(part)) else {
      return Ok(());
    };
    if buf.is_empty() {
      return Ok(());
    }
    let row_li = take(buf);
    let chunk = DataChunk::from_owned_row_li(out_ty, row_li)?;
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
        self.seen_byte = self
          .part_seen
          .iter()
          .fold(0usize, |acc, key| acc.saturating_add(distinct_key_byte(key.len())));
        if usize::from(part).saturating_add(1) >= usize::from(DISTINCT_PART_CNT) {
          self.seed_part_li.clear();
          self.seed_part_li.shrink_to_fit();
        }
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
        ctx.tick(out.len())?;
        let Some(row) = self.next_part_row(ctx).await? else {
          break;
        };
        encode_row_key_into(&row, &self.key_col_li, &mut self.key_buf)?;
        if !self.part_seen.contains(self.key_buf.as_slice()) {
          let key_byte = distinct_key_byte(self.key_buf.len());
          let key = self.key_buf.clone();
          self.part_seen.insert(key);
          self.seen_byte = self.seen_byte.saturating_add(key_byte);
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
      if let Some(manager) = self.spill.as_mut() {
        manager.drop_part(self.part_cursor);
      }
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
