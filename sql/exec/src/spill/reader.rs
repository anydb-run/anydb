/// Reads one byte range of `id` while restoring the device on cancellation.
async fn fetch_range<D: SpillDevice, E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  core: &RefCell<SpillCore<D>>,
  id: u64,
  offset: usize,
  len: usize,
  ctx: &mut ExecContext<E, P, B>,
) -> Result<Vec<u8>> {
  ctx.checkpoint().await?;
  let mut guard = DeviceGuard::take(core)?;
  let result = ctx
    .race(guard.device_mut()?.read_range(id, offset, len))
    .await;
  drop(guard);
  result?
}

/// Reads one already bounds-checked byte range of `id` without redundant metadata checks.
async fn fetch_range_verified<D: SpillDevice, E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  core: &RefCell<SpillCore<D>>,
  id: u64,
  offset: usize,
  len: usize,
  ctx: &mut ExecContext<E, P, B>,
) -> Result<Vec<u8>> {
  ctx.checkpoint().await?;
  let mut guard = DeviceGuard::take(core)?;
  let result = ctx
    .race(guard.device_mut()?.read_range_verified(id, offset, len))
    .await;
  drop(guard);
  result?
}

/// Reads the physical byte length of `id` while restoring the device on cancellation.
async fn fetch_run_len<D: SpillDevice, E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  core: &RefCell<SpillCore<D>>,
  id: u64,
  ctx: &mut ExecContext<E, P, B>,
) -> Result<usize> {
  ctx.checkpoint().await?;
  let mut guard = DeviceGuard::take(core)?;
  let result = ctx.race(guard.device_mut()?.run_len(id)).await;
  drop(guard);
  result?
}

/// Streaming block reader of one sealed run.
///
/// The reader holds only the run metadata and one decompressed columnar block,
/// so a K-way merge never materializes every row of every run at once.
pub struct SpillRunReader<D: SpillDevice + 'static> {
  core: Rc<RefCell<SpillCore<D>>>,
  id: u64,
  col_ty: Vec<SqlType>,
  row_cnt: usize,
  block_off: usize,
  block_len_li: Vec<u32>,
  block_idx: usize,
  block_chunk: Option<DataChunk>,
  block_cursor: usize,
}

impl<D: SpillDevice + 'static> SpillRunReader<D> {
  /// Opens one run, applying its static filter before any block is read.
  pub async fn open<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    manager: &SpillManager<D>,
    id: u64,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<Self>> {
    Self::open_core(Rc::clone(&manager.core), id, col_ty, probe, ctx).await
  }

  async fn open_core<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    core: Rc<RefCell<SpillCore<D>>>,
    id: u64,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<Self>> {
    let run_len = fetch_run_len(&core, id, ctx).await?;
    if run_len < RUN_HEADER_LEN {
      return Err(Error::CorruptSpill("run header is truncated"));
    }
    let header = fetch_range(&core, id, 0, RUN_HEADER_LEN, ctx).await?;
    if header.get(..4) != Some(RUN_MAGIC.as_slice()) || header.get(4).copied() != Some(RUN_VERSION)
    {
      return Err(Error::CorruptSpill("run header is invalid"));
    }
    let flag = header
      .get(5)
      .copied()
      .ok_or(Error::CorruptSpill("run header is invalid"))?;
    let filter_tag = header
      .get(6)
      .copied()
      .ok_or(Error::CorruptSpill("run header is invalid"))?;
    let reserved = header
      .get(7)
      .copied()
      .ok_or(Error::CorruptSpill("run header is invalid"))?;
    if flag & !FLAG_FILTER != 0 || reserved != 0 {
      return Err(Error::CorruptSpill("run header flags are invalid"));
    }
    let filter_crc = read_u32(&header, 8)?;
    let filter_len = read_u32(&header, 12)? as usize;
    let row_cnt = read_u32(&header, 16)? as usize;
    let block_cnt = read_u32(&header, 20)? as usize;
    let has_filter = flag & FLAG_FILTER != 0;
    if has_filter {
      if filter_tag != 1 || filter_len == 0 {
        return Err(Error::CorruptSpill("run filter metadata is invalid"));
      }
    } else if filter_tag != 0 || filter_len != 0 || filter_crc != 0 {
      return Err(Error::CorruptSpill(
        "unfiltered run carries filter metadata",
      ));
    }
    if filter_len > MAX_SPILL_FILTER_BYTES {
      return Err(Error::CorruptSpill("run filter exceeds maximum size"));
    }
    if block_cnt > MAX_SPILL_BLOCK_CNT {
      return Err(Error::CorruptSpill("run block count exceeds maximum"));
    }
    let expected_blocks = row_cnt.div_ceil(SPILL_BLOCK_ROW_CNT.max(1));
    if block_cnt != expected_blocks {
      return Err(Error::CorruptSpill(
        "run block count does not match row count",
      ));
    }
    let filter_off = RUN_HEADER_LEN;
    let index_off = filter_off
      .checked_add(filter_len)
      .ok_or(Error::CorruptSpill("run filter overflows"))?;
    let index_byte = block_cnt
      .checked_mul(size_of::<u32>())
      .ok_or(Error::CorruptSpill("run index overflows"))?;
    let block_off = index_off
      .checked_add(index_byte)
      .ok_or(Error::CorruptSpill("run index overflows"))?;
    if block_off > run_len {
      return Err(Error::CorruptSpill("run header exceeds file length"));
    }
    if has_filter && let Some(probe) = probe {
      let filter = fetch_range_verified(&core, id, filter_off, filter_len, ctx).await?;
      if crc32c(&filter) != filter_crc {
        return Err(Error::CorruptSpill("run filter checksum mismatch"));
      }
      if filter_reject(&filter, probe)? {
        return Ok(None);
      }
    }
    let index_raw = fetch_range_verified(&core, id, index_off, index_byte, ctx).await?;
    let max_block_bytes = DEFAULT_MAX_FRAME_RAW_BYTES
      .saturating_mul(col_ty.len().max(1))
      .min(MAX_SPILL_READ_PREALLOC as usize)
      .saturating_add(MAX_SPILL_BLOCK_SLACK);
    let mut block_len_li = Vec::with_capacity(block_cnt);
    let mut total_block_bytes = 0usize;
    for chunk in index_raw.as_chunks::<4>().0 {
      let len_u32 = u32::from_le_bytes(*chunk);
      let len = usize::try_from(len_u32).map_err(|_| Error::CorruptSpill("run block overflows"))?;
      if len > max_block_bytes {
        return Err(Error::CorruptSpill("run block exceeds maximum size"));
      }
      total_block_bytes = total_block_bytes
        .checked_add(len)
        .ok_or(Error::CorruptSpill("run block lengths overflow"))?;
      block_len_li.push(len_u32);
    }
    if block_len_li.len() != block_cnt {
      return Err(Error::CorruptSpill("run index is truncated"));
    }
    if block_off.checked_add(total_block_bytes) != Some(run_len) {
      return Err(Error::CorruptSpill("run length does not match block index"));
    }
    Ok(Some(Self {
      core,
      id,
      col_ty: col_ty.to_vec(),
      row_cnt,
      block_off,
      block_len_li,
      block_idx: 0,
      block_chunk: None,
      block_cursor: 0,
    }))
  }

  /// Reads the next row, decompressing one columnar block at a time.
  pub async fn next_row<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<DataRow>> {
    loop {
      if let Some(chunk) = self.block_chunk.as_ref() {
        if self.block_cursor < chunk.row_len() {
          let pos = self.block_cursor;
          self.block_cursor = self.block_cursor.saturating_add(1);
          let row = chunk.row(pos);
          if self.block_cursor >= chunk.row_len() {
            self.block_chunk = None;
            self.block_cursor = 0;
          }
          if let Some(row) = row {
            return Ok(Some(row));
          }
        } else {
          self.block_chunk = None;
          self.block_cursor = 0;
        }
      }
      if self.block_idx >= self.block_len_li.len() {
        return Ok(None);
      }
      self.load_block(ctx).await?;
    }
  }

  /// Reads the next decompressed block directly as one column batch.
  ///
  /// A merge or pass-through consumer can gather a whole block without
  /// transposing rows into per-row vectors.
  pub async fn next_chunk<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<DataChunk>> {
    if let Some(mut chunk) = self.block_chunk.take() {
      let cursor = self.block_cursor;
      self.block_cursor = 0;
      if cursor == 0 {
        return if chunk.is_empty() {
          Ok(None)
        } else {
          Ok(Some(chunk))
        };
      }
      if cursor < chunk.row_len() {
        let _ = chunk.split_off_front(cursor)?;
        if !chunk.is_empty() {
          return Ok(Some(chunk));
        }
      }
    }
    if self.block_idx >= self.block_len_li.len() {
      return Ok(None);
    }
    self.load_block(ctx).await?;
    let chunk = self.block_chunk.take();
    self.block_cursor = 0;
    Ok(chunk.filter(|c| !c.is_empty()))
  }

  async fn load_block<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<()> {
    let Some(&len) = self.block_len_li.get(self.block_idx) else {
      return Ok(());
    };
    let raw = fetch_range_verified(&self.core, self.id, self.block_off, len as usize, ctx).await?;
    let skip = self.block_idx.saturating_mul(SPILL_BLOCK_ROW_CNT);
    let expected = self.row_cnt.saturating_sub(skip).min(SPILL_BLOCK_ROW_CNT);
    let chunk = unpack_spill_block(&self.col_ty, &raw, expected)?;
    self.block_chunk = Some(chunk);
    self.block_cursor = 0;
    self.block_idx = self.block_idx.saturating_add(1);
    self.block_off = self.block_off.saturating_add(len as usize);
    Ok(())
  }
}

/// Sequential reader over every live run of one partition in write order.
///
/// Only one run reader stays active: the next run is opened after the current
/// one is exhausted, so a partition with many runs does not read every run
/// header and index before the first row.
pub struct SpillPartReader<D: SpillDevice + 'static> {
  core: Rc<RefCell<SpillCore<D>>>,
  part: u16,
  col_ty: Vec<SqlType>,
  probe: Option<RunProbe>,
  next_id: u64,
  reader: Option<SpillRunReader<D>>,
}

impl<D: SpillDevice + 'static> SpillPartReader<D> {
  fn new(
    core: Rc<RefCell<SpillCore<D>>>,
    part: u16,
    col_ty: &[SqlType],
    probe: Option<RunProbe>,
  ) -> Self {
    Self {
      core,
      part,
      col_ty: col_ty.to_vec(),
      probe,
      next_id: 0,
      reader: None,
    }
  }

  /// Releases the active run reader without touching any later run.
  pub fn close(&mut self) {
    self.reader = None;
  }

  fn find_next_run_id(&self) -> Option<u64> {
    let next_id = self.next_id;
    let part = self.part;
    let core = self.core.borrow();
    let start = core.run_li.partition_point(|run| run.id < next_id);
    core
      .run_li
      .get(start..)?
      .iter()
      .find(|run| run.part == part && !core.dead.contains(&run.id))
      .map(|run| run.id)
  }

  async fn open_next<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<bool> {
    loop {
      let Some(id) = self.find_next_run_id() else {
        return Ok(false);
      };
      if let Some(reader) = SpillRunReader::open_core(
        Rc::clone(&self.core),
        id,
        &self.col_ty,
        self.probe.as_ref(),
        ctx,
      )
      .await?
      {
        self.next_id = id.saturating_add(1);
        self.reader = Some(reader);
        return Ok(true);
      }
      // Filtered runs are consumed and the next one opens on demand.
      self.next_id = id.saturating_add(1);
    }
  }

  /// Reads the next row, opening the next run only when the active one ends.
  pub async fn next_row<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<DataRow>> {
    loop {
      if let Some(reader) = self.reader.as_mut() {
        if let Some(row) = reader.next_row(ctx).await? {
          return Ok(Some(row));
        }
        self.reader = None;
      }
      if !self.open_next(ctx).await? {
        return Ok(None);
      }
    }
  }

  /// Reads the next block, opening the next run only when the active one ends.
  pub async fn next_chunk<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if let Some(reader) = self.reader.as_mut() {
        if let Some(chunk) = reader.next_chunk(ctx).await? {
          return Ok(Some(chunk));
        }
        self.reader = None;
      }
      if !self.open_next(ctx).await? {
        return Ok(None);
      }
    }
  }
}

/// Applies a static filter probe.
fn filter_reject(filter: &[u8], probe: &RunProbe) -> Result<bool> {
  match probe {
    RunProbe::Hash { key, ty } => {
      let Some(hash) = canonical_hash(key, *ty) else {
        return Ok(false);
      };
      Ok(matches!(probe_blob(filter, hash), Some(false)))
    }
  }
}
