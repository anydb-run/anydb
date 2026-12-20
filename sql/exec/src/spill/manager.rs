/// Spill state of one manager.
struct SpillCore<D> {
  device: Option<D>,
  run_li: Vec<SpillRun>,
  next_id: u64,
  used_byte: usize,
}

impl<D: SpillDevice> SpillCore<D> {
  fn clear(&mut self) {
    let id_li: Vec<u64> = self.run_li.iter().map(|run| run.id).collect();
    if let Some(device) = self.device.as_mut() {
      for id in id_li {
        device.discard(id);
      }
    }
    self.run_li.clear();
    self.used_byte = 0;
  }
}

/// Restores the device even when the awaiting future is cancelled mid-transfer.
///
/// `SpillDevice::{write,read}` mutate or borrow the device across an `await`.
/// Taking it out of the `RefCell` avoids a long-lived borrow; the guard puts it
/// back on every exit path, including a dropped future.
struct DeviceGuard<'a, D: SpillDevice> {
  core: &'a RefCell<SpillCore<D>>,
  device: Option<D>,
}

impl<'a, D: SpillDevice> DeviceGuard<'a, D> {
  fn take(core: &'a RefCell<SpillCore<D>>) -> Result<Self> {
    let device = core
      .borrow_mut()
      .device
      .take()
      .ok_or(Error::CorruptSpill("spill device is busy"))?;
    Ok(Self {
      core,
      device: Some(device),
    })
  }

  fn device_mut(&mut self) -> Result<&mut D> {
    self
      .device
      .as_mut()
      .ok_or(Error::CorruptSpill("spill device is unavailable"))
  }
}

impl<D: SpillDevice> Drop for DeviceGuard<'_, D> {
  fn drop(&mut self) {
    if let Some(device) = self.device.take()
      && let Ok(mut core) = self.core.try_borrow_mut()
    {
      core.device = Some(device);
    }
  }
}

/// Per-operator spill manager.
pub struct SpillManager<D: SpillDevice + 'static> {
  core: Rc<RefCell<SpillCore<D>>>,
  work_mem: usize,
  collation_is_binary: bool,
}

/// Builds a file-backed spill manager, or reports the missing directory.
pub fn context_spill<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &ExecContext<E, P, B>,
) -> Result<SpillManager<SpillBackend>> {
  let Some(dir) = ctx.spill_dir.clone() else {
    return Err(Error::WorkMemExceeded);
  };
  Ok(SpillManager::from_context(
    SpillBackend::Hio(HioSpillDevice::new(dir)),
    ctx,
  ))
}

impl SpillManager<SpillBackend> {
  /// Builds an independent empty manager over the same device configuration.
  pub fn fresh(&self) -> Option<Self> {
    let device = self.device()?.fresh();
    Some(
      Self::new(device, self.work_mem)
        .with_collation_is_binary(self.collation_is_binary),
    )
  }
}

impl<D: SpillDevice + 'static> SpillManager<D> {
  /// Wraps one device with the operator's memory budget.
  pub fn new(device: D, work_mem: usize) -> Self {
    let core = Rc::new(RefCell::new(SpillCore {
      device: Some(device),
      run_li: Vec::new(),
      next_id: 1,
      used_byte: 0,
    }));
    Self {
      core,
      work_mem,
      collation_is_binary: true,
    }
  }

  /// Wraps a context's memory budget around a device.
  pub fn from_context<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    device: D,
    ctx: &ExecContext<E, P, B>,
  ) -> Self {
    Self::new(device, ctx.work_mem)
  }

  /// Disables hash-run filters when the join key uses a non-binary collation.
  pub const fn with_collation_is_binary(mut self, collation_is_binary: bool) -> Self {
    self.collation_is_binary = collation_is_binary;
    self
  }

  /// Borrows the device, or `None` while an async transfer owns it.
  pub fn device(&self) -> Option<Ref<'_, D>> {
    Ref::filter_map(self.core.borrow(), |core| core.device.as_ref()).ok()
  }

  /// Mutably borrows the device, or `None` while an async transfer owns it.
  pub fn device_mut(&mut self) -> Option<RefMut<'_, D>> {
    RefMut::filter_map(self.core.borrow_mut(), |core| core.device.as_mut()).ok()
  }

  /// Sealed runs in write order.
  pub fn run_li(&self) -> Ref<'_, [SpillRun]> {
    Ref::map(self.core.borrow(), |core| core.run_li.as_slice())
  }

  /// Whether admitting `extra` more bytes would cross `work_mem`.
  pub fn should_spill(&self, extra: usize) -> bool {
    let used = self.core.borrow().used_byte;
    used.saturating_add(extra) > self.work_mem
  }

  /// Bytes currently held by sealed runs.
  pub fn used_byte(&self) -> usize {
    self.core.borrow().used_byte
  }

  /// Number of sealed runs.
  pub fn run_cnt(&self) -> usize {
    self.core.borrow().run_li.len()
  }

  /// Run identifiers of one partition, in write order.
  pub fn part_run_li(&self, part: u16) -> Vec<u64> {
    self
      .core
      .borrow()
      .run_li
      .iter()
      .filter(|run| run.part == part)
      .map(|run| run.id)
      .collect()
  }

  /// Sealed bytes of one partition.
  pub fn part_byte(&self, part: u16) -> usize {
    self
      .core
      .borrow()
      .run_li
      .iter()
      .filter(|run| run.part == part)
      .map(|run| run.byte_len)
      .sum()
  }

  /// Sealed row count of one partition.
  pub fn part_row_cnt(&self, part: u16) -> usize {
    self
      .core
      .borrow()
      .run_li
      .iter()
      .filter(|run| run.part == part)
      .map(|run| run.row_cnt)
      .sum()
  }

  /// Seals one chunk into a run and attaches the requested filter.
  pub async fn write_run<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    part: u16,
    chunk: &DataChunk,
    filter_kind: RunFilterKind,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<u64> {
    ctx.checkpoint().await?;
    let col_ty = chunk.col_ty();
    let (filter_raw, filter_tag) = match &filter_kind {
      RunFilterKind::None => (None, 0),
      RunFilterKind::Hash { key_col, ty } => {
        if !self.collation_is_binary {
          (None, 0)
        } else {
          // Read the key column straight from the columnar batch.
          RuntimeFilter::build_datum(
            (0..chunk.row_len()).map(|row| chunk.datum(row, *key_col).unwrap_or(Datum::Null)),
            *ty,
            true,
          )?
          .to_blob()
          .map_or((None, 0), |blob| (Some(blob), 1))
        }
      }
    };
    // Each block carries an independent frame so a reader can decompress one
    // block at a time instead of materializing every row of the run.
    let row_cnt = chunk.row_len();
    let mut block_len_li: Vec<u32> = Vec::new();
    let mut block_li: Vec<Vec<u8>> = Vec::new();
    let block_size = SPILL_BLOCK_ROW_CNT.max(1);
    let mut start = 0usize;
    while start < row_cnt {
      let end = start.saturating_add(block_size).min(row_cnt);
      let payload = encode_chunk_range(col_ty, chunk, start, end)?;
      let frame = Frame::pack_adaptive(&payload)?;
      block_len_li.push(
        u32::try_from(frame.len()).map_err(|_| Error::CorruptSpill("spill block is too large"))?,
      );
      block_li.push(frame);
      start = end;
    }
    let filter_byte = filter_raw.as_ref().map_or(0, Vec::len);
    let index_byte = block_len_li
      .len()
      .checked_mul(size_of::<u32>())
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let block_byte: usize = block_li.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(
      RUN_HEADER_LEN
        .saturating_add(filter_byte)
        .saturating_add(index_byte)
        .saturating_add(block_byte),
    );
    out.extend_from_slice(&RUN_MAGIC);
    out.push(RUN_VERSION);
    out.push(if filter_raw.is_some() { FLAG_FILTER } else { 0 });
    out.push(filter_tag);
    out.push(0);
    let filter_crc = filter_raw.as_deref().map_or(0, crc32);
    out.extend_from_slice(&filter_crc.to_le_bytes());
    out.extend_from_slice(
      &u32::try_from(filter_byte)
        .map_err(|_| Error::CorruptSpill("spill filter is too large"))?
        .to_le_bytes(),
    );
    out.extend_from_slice(&(row_cnt as u32).to_le_bytes());
    out.extend_from_slice(&(block_len_li.len() as u32).to_le_bytes());
    if let Some(filter) = &filter_raw {
      out.extend_from_slice(filter);
    }
    for len in &block_len_li {
      out.extend_from_slice(&len.to_le_bytes());
    }
    for block in &block_li {
      out.extend_from_slice(block);
    }
    let byte_len = out.len();
    let id = {
      let mut core = self.core.borrow_mut();
      let id = core.next_id;
      core.next_id += 1;
      id
    };
    let mut guard = DeviceGuard::take(&self.core)?;
    let result = ctx.race(guard.device_mut()?.write_owned(id, out)).await;
    drop(guard);
    result??;
    let mut core = self.core.borrow_mut();
    core.used_byte = core.used_byte.saturating_add(byte_len);
    core.run_li.push(SpillRun {
      id,
      part,
      has_filter: filter_raw.is_some(),
      filter_tag,
      row_cnt,
      byte_len,
    });
    Ok(id)
  }

  /// Reads one run, pruning it when the static filter rejects the probe.
  pub async fn read_run<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    id: u64,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Option<DataChunk>> {
    let Some(mut reader) = SpillRunReader::open(self, id, col_ty, probe, ctx).await? else {
      return Ok(None);
    };
    let mut out: Option<DataChunk> = None;
    while let Some(chunk) = reader.next_chunk(ctx).await? {
      match out.as_mut() {
        Some(acc) => acc.append(&chunk)?,
        None => out = Some(chunk),
      }
    }
    Ok(Some(out.unwrap_or_else(|| DataChunk::new(col_ty.to_vec()))))
  }

  /// Reads every run of one partition.
  pub async fn read_part<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    part: u16,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Vec<DataChunk>> {
    let id_li = self.part_run_li(part);
    let mut out = Vec::new();
    for id in id_li {
      if let Some(chunk) = self.read_run(id, col_ty, probe, ctx).await? {
        out.push(chunk);
      }
    }
    Ok(out)
  }

  /// Opens a streaming reader for every run of one partition.
  pub async fn part_reader_li<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    part: u16,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<Vec<SpillRunReader<D>>> {
    let id_li = self.part_run_li(part);
    let mut out = Vec::with_capacity(id_li.len());
    for id in id_li {
      if let Some(reader) = SpillRunReader::open(self, id, col_ty, probe, ctx).await? {
        out.push(reader);
      }
    }
    Ok(out)
  }

  /// Seals pre-compressed block frames into one run without materializing all rows at once.
  pub async fn write_block_run<E: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    part: u16,
    row_cnt: usize,
    block_len_li: &[u32],
    block_li: &[Vec<u8>],
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<u64> {
    ctx.checkpoint().await?;
    let index_byte = block_len_li
      .len()
      .checked_mul(size_of::<u32>())
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let block_byte: usize = block_li.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(
      RUN_HEADER_LEN
        .saturating_add(index_byte)
        .saturating_add(block_byte),
    );
    out.extend_from_slice(&RUN_MAGIC);
    out.push(RUN_VERSION);
    out.push(0);
    out.push(0);
    out.push(0);
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&(row_cnt as u32).to_le_bytes());
    out.extend_from_slice(&(block_len_li.len() as u32).to_le_bytes());
    for len in block_len_li {
      out.extend_from_slice(&len.to_le_bytes());
    }
    for block in block_li {
      out.extend_from_slice(block);
    }
    let byte_len = out.len();
    let id = {
      let mut core = self.core.borrow_mut();
      let id = core.next_id;
      core.next_id += 1;
      id
    };
    let mut guard = DeviceGuard::take(&self.core)?;
    let result = ctx.race(guard.device_mut()?.write_owned(id, out)).await;
    drop(guard);
    result??;
    let mut core = self.core.borrow_mut();
    core.used_byte = core.used_byte.saturating_add(byte_len);
    core.run_li.push(SpillRun {
      id,
      part,
      has_filter: false,
      filter_tag: 0,
      row_cnt,
      byte_len,
    });
    Ok(id)
  }

  /// Drops one sealed run and its device bytes.
  pub fn drop_run(&mut self, id: u64) {
    let mut core = self.core.borrow_mut();
    if let Some(device) = core.device.as_mut() {
      device.discard(id);
    }
    if let Some(index) = core.run_li.iter().position(|run| run.id == id) {
      let run = core.run_li.remove(index);
      core.used_byte = core.used_byte.saturating_sub(run.byte_len);
    }
  }

  /// Drops every sealed run belonging to one partition.
  pub fn drop_part(&mut self, part: u16) {
    let id_li = self.part_run_li(part);
    for id in id_li {
      self.drop_run(id);
    }
  }

  /// Drops every run, used on cancellation, timeout and operator teardown.
  pub fn clear(&mut self) {
    self.core.borrow_mut().clear();
  }
}

impl<D: SpillDevice + 'static> Drop for SpillManager<D> {
  fn drop(&mut self) {
    if let Ok(mut core) = self.core.try_borrow_mut() {
      core.clear();
    }
  }
}
