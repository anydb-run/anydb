/// Spill state of one manager.
struct SpillCore<D> {
  device: Option<D>,
  run_li: Vec<SpillRun>,
  id_index: HashMap<u64, usize>,
  dead: HashSet<u64>,
  next_id: u64,
  used_byte: usize,
}

impl<D: SpillDevice> SpillCore<D> {
  /// Drops tombstoned runs in one pass and rebuilds the id index.
  fn compact(&mut self) {
    if self.dead.is_empty() {
      return;
    }
    let dead = take(&mut self.dead);
    let old_li = take(&mut self.run_li);
    let cap = old_li.len().saturating_sub(dead.len());
    let mut kept = Vec::with_capacity(cap);
    let mut id_index = HashMap::with_capacity(cap);
    for run in old_li {
      if dead.contains(&run.id) {
        continue;
      }
      id_index.insert(run.id, kept.len());
      kept.push(run);
    }
    self.run_li = kept;
    self.id_index = id_index;
  }

  /// Compacts once tombstoned entries outnumber live runs, keeping drops amortized O(1).
  fn maybe_compact(&mut self) {
    let live = self.run_li.len().saturating_sub(self.dead.len());
    if self.dead.len() > live {
      self.compact();
    }
  }

  fn clear(&mut self) {
    let SpillCore {
      device,
      run_li,
      id_index,
      dead,
      used_byte,
      ..
    } = self;
    if let Some(device) = device.as_mut() {
      for run in run_li.iter() {
        if !dead.contains(&run.id) {
          device.discard(run.id);
        }
      }
    }
    run_li.clear();
    id_index.clear();
    dead.clear();
    *used_byte = 0;
  }
}

/// Assembles one run container in a single output buffer.
///
/// Header, filter, and index slots are reserved upfront so encoded block
/// frames append once instead of being staged in a second run-sized buffer.
pub(crate) struct SpillRunBuilder {
  out: Vec<u8>,
  index_off: usize,
  block_cnt: usize,
  block_idx: usize,
}

impl SpillRunBuilder {
  /// Creates a builder whose index reserves `block_cnt` frame lengths.
  pub(crate) fn new(
    row_cnt: usize,
    block_cnt: usize,
    filter_raw: Option<&[u8]>,
    filter_tag: u8,
  ) -> Result<Self> {
    let filter_byte = filter_raw.map_or(0, |filter| filter.len());
    let filter_len_u32 =
      u32::try_from(filter_byte).map_err(|_| Error::CorruptSpill("spill filter is too large"))?;
    let row_cnt_u32 =
      u32::try_from(row_cnt).map_err(|_| Error::CorruptSpill("spill row count overflows"))?;
    let block_cnt_u32 =
      u32::try_from(block_cnt).map_err(|_| Error::CorruptSpill("spill block count overflows"))?;
    let index_byte = block_cnt
      .checked_mul(size_of::<u32>())
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let mut out = Vec::with_capacity(
      RUN_HEADER_LEN
        .saturating_add(filter_byte)
        .saturating_add(index_byte),
    );
    out.extend_from_slice(&RUN_MAGIC);
    out.push(RUN_VERSION);
    out.push(if filter_raw.is_some() { FLAG_FILTER } else { 0 });
    out.push(filter_tag);
    out.push(0);
    let filter_crc = filter_raw.map_or(0, crc32c);
    out.extend_from_slice(&filter_crc.to_le_bytes());
    out.extend_from_slice(&filter_len_u32.to_le_bytes());
    out.extend_from_slice(&row_cnt_u32.to_le_bytes());
    out.extend_from_slice(&block_cnt_u32.to_le_bytes());
    if let Some(filter) = filter_raw {
      out.extend_from_slice(filter);
    }
    let index_off = out.len();
    out.resize(index_off.saturating_add(index_byte), 0);
    Ok(Self {
      out,
      index_off,
      block_cnt,
      block_idx: 0,
    })
  }

  /// Appends one pre-encoded frame with its declared index length.
  pub(crate) fn push_block(&mut self, frame_len: u32, frame: &[u8]) -> Result<()> {
    if self.block_idx >= self.block_cnt {
      return Err(Error::CorruptSpill("spill block count overflows"));
    }
    let offset = self
      .block_idx
      .checked_mul(size_of::<u32>())
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let slot = self
      .index_off
      .checked_add(offset)
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let slot_end = slot
      .checked_add(size_of::<u32>())
      .ok_or(Error::CorruptSpill("spill index overflows"))?;
    let Some(target) = self.out.get_mut(slot..slot_end) else {
      return Err(Error::CorruptSpill("spill index is truncated"));
    };
    target.copy_from_slice(&frame_len.to_le_bytes());
    self.out.extend_from_slice(frame);
    self.block_idx += 1;
    Ok(())
  }

  /// Appends one pre-encoded frame whose length is derived from its bytes.
  pub(crate) fn push_frame(&mut self, frame: &[u8]) -> Result<()> {
    let frame_len =
      u32::try_from(frame.len()).map_err(|_| Error::CorruptSpill("spill block is too large"))?;
    self.push_block(frame_len, frame)
  }

  /// Reserves room for frames appended after the header and index.
  pub(crate) fn reserve_blocks(&mut self, byte_len: usize) {
    self.out.reserve(byte_len);
  }

  /// Finishes the run buffer after every index slot was filled.
  pub(crate) fn finish(self) -> Result<Vec<u8>> {
    if self.block_idx != self.block_cnt {
      return Err(Error::CorruptSpill(
        "spill block count does not match the index",
      ));
    }
    Ok(self.out)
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
  uncommitted_id: Option<u64>,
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
      uncommitted_id: None,
    })
  }

  fn take_for_write(core: &'a RefCell<SpillCore<D>>, id: u64) -> Result<Self> {
    let mut guard = Self::take(core)?;
    guard.uncommitted_id = Some(id);
    Ok(guard)
  }

  fn commit(&mut self) {
    self.uncommitted_id = None;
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
    if let Some(mut device) = self.device.take() {
      if let Some(id) = self.uncommitted_id.take() {
        device.discard(id);
      }
      if let Ok(mut core) = self.core.try_borrow_mut() {
        core.device = Some(device);
      }
    }
  }
}

struct SealRunMeta {
  part: u16,
  row_cnt: usize,
  has_filter: bool,
  filter_tag: u8,
}

/// Per-operator spill manager.
pub struct SpillManager<D: SpillDevice + 'static> {
  core: Rc<RefCell<SpillCore<D>>>,
  work_mem: usize,
  collation_is_binary: bool,
}

/// Builds a file-backed spill manager, or reports the missing directory.
pub fn context_spill<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  ctx: &ExecContext<E, P, B>,
) -> Result<SpillManager<HioSpillDevice>> {
  let Some(dir) = ctx.spill_dir.clone() else {
    return Err(Error::WorkMemExceeded);
  };
  Ok(SpillManager::from_context(HioSpillDevice::new(dir), ctx))
}

impl SpillManager<HioSpillDevice> {
  /// Builds an independent empty manager over the same device configuration.
  pub fn fresh(&self) -> Option<Self> {
    let device = self.device()?.fresh();
    Some(Self::new(device, self.work_mem).with_collation_is_binary(self.collation_is_binary))
  }

  /// Waits until all asynchronously discarded run files have finished unlinking.
  pub(crate) async fn drain_discards(&self) {
    let tracker = self.device().map(|device| device.discard_tracker().clone());
    if let Some(tracker) = tracker {
      tracker.wait_empty().await;
    }
  }
}

impl<D: SpillDevice + 'static> SpillManager<D> {
  /// Wraps one device with the operator's memory budget.
  pub fn new(device: D, work_mem: usize) -> Self {
    let core = Rc::new(RefCell::new(SpillCore {
      device: Some(device),
      run_li: Vec::new(),
      id_index: HashMap::default(),
      dead: HashSet::default(),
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
  pub fn from_context<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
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
    {
      let mut core = self.core.borrow_mut();
      if !core.dead.is_empty() {
        core.compact();
      }
    }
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
    let core = self.core.borrow();
    core.run_li.len().saturating_sub(core.dead.len())
  }

  /// Sealed row count of one live run.
  pub fn run_row_cnt(&self, id: u64) -> Option<usize> {
    let core = self.core.borrow();
    let index = *core.id_index.get(&id)?;
    core.run_li.get(index).map(|run| run.row_cnt)
  }

  /// Run identifiers of one partition, in write order.
  pub fn part_run_li(&self, part: u16) -> Vec<u64> {
    let core = self.core.borrow();
    core
      .run_li
      .iter()
      .filter(|run| !core.dead.contains(&run.id))
      .filter(|run| run.part == part)
      .map(|run| run.id)
      .collect()
  }

  /// Sealed bytes of one partition.
  pub fn part_byte(&self, part: u16) -> usize {
    let core = self.core.borrow();
    core
      .run_li
      .iter()
      .filter(|run| !core.dead.contains(&run.id))
      .filter(|run| run.part == part)
      .map(|run| run.byte_len)
      .sum()
  }

  /// Sealed row count of one partition.
  pub fn part_row_cnt(&self, part: u16) -> usize {
    let core = self.core.borrow();
    core
      .run_li
      .iter()
      .filter(|run| !core.dead.contains(&run.id))
      .filter(|run| run.part == part)
      .map(|run| run.row_cnt)
      .sum()
  }

  /// Seals one chunk into a run and attaches the requested filter.
  pub async fn write_run<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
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
          let key_li = (0..chunk.row_len())
            .map(|row| chunk.datum(row, *key_col).ok_or(Error::RowWidth))
            .collect::<Result<Vec<_>>>()?;
          RuntimeFilter::build_datum(key_li, *ty, true)?
            .to_blob()
            .map_or((None, 0), |blob| (Some(blob), 1))
        }
      }
    };
    // Each block carries an independent frame so a reader can decompress one
    // block at a time instead of materializing every row of the run. Write the
    // header, filter, and reserved index slots upfront so frames append once.
    let row_cnt = chunk.row_len();
    let block_size = SPILL_BLOCK_ROW_CNT.max(1);
    let block_cnt = row_cnt.div_ceil(block_size);
    let mut builder = SpillRunBuilder::new(row_cnt, block_cnt, filter_raw.as_deref(), filter_tag)?;
    let mut start = 0usize;
    while start < row_cnt {
      let end = start.saturating_add(block_size).min(row_cnt);
      let payload = encode_chunk_range(col_ty, chunk, start, end)?;
      let frame = pack_spill_frame(&payload)?;
      builder.push_frame(&frame)?;
      start = end;
    }
    let out = builder.finish()?;
    self
      .seal_run(
        SealRunMeta {
          part,
          row_cnt,
          has_filter: filter_raw.is_some(),
          filter_tag,
        },
        out,
        ctx,
      )
      .await
  }

  /// Reads one run, pruning it when the static filter rejects the probe.
  pub async fn read_run<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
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

  /// Opens a streaming reader for every run of one partition.
  pub async fn part_reader_li<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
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

  /// Opens a sequential reader over one partition's live runs in write order.
  ///
  /// Each run is opened only after the previous one is exhausted, so the
  /// reader never holds or pre-reads the whole partition.
  pub fn part_reader(
    &self,
    part: u16,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
  ) -> SpillPartReader<D> {
    SpillPartReader::new(Rc::clone(&self.core), part, col_ty, probe.cloned())
  }

  /// Seals pre-compressed block frames into one run without materializing all rows at once.
  pub async fn write_block_run<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    part: u16,
    row_cnt: usize,
    block_len_li: &[u32],
    block_li: &[Vec<u8>],
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<u64> {
    ctx.checkpoint().await?;
    let mut builder = SpillRunBuilder::new(row_cnt, block_len_li.len(), None, 0)?;
    let block_byte = block_li.iter().map(Vec::len).sum::<usize>();
    builder.reserve_blocks(block_byte);
    for (idx, &len) in block_len_li.iter().enumerate() {
      let block = block_li
        .get(idx)
        .ok_or(Error::CorruptSpill("spill block is missing"))?;
      builder.push_block(len, block)?;
    }
    let out = builder.finish()?;
    self
      .seal_run(
        SealRunMeta {
          part,
          row_cnt,
          has_filter: false,
          filter_tag: 0,
        },
        out,
        ctx,
      )
      .await
  }

  /// Seals an already assembled run buffer without copying it again.
  pub(crate) async fn write_prebuilt_run<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    part: u16,
    row_cnt: usize,
    out: Vec<u8>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<u64> {
    ctx.checkpoint().await?;
    self
      .seal_run(
        SealRunMeta {
          part,
          row_cnt,
          has_filter: false,
          filter_tag: 0,
        },
        out,
        ctx,
      )
      .await
  }

  /// Transfers one finished run buffer and publishes its metadata.
  async fn seal_run<E: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    meta: SealRunMeta,
    out: Vec<u8>,
    ctx: &mut ExecContext<E, P, B>,
  ) -> Result<u64> {
    let SealRunMeta {
      part,
      row_cnt,
      has_filter,
      filter_tag,
    } = meta;
    let byte_len = out.len();
    let id = {
      let mut core = self.core.borrow_mut();
      let id = core.next_id;
      core.next_id += 1;
      id
    };
    let mut guard = DeviceGuard::take_for_write(&self.core, id)?;
    let result = ctx.race(guard.device_mut()?.write_owned(id, out)).await;
    if matches!(result, Ok(Ok(()))) {
      guard.commit();
    }
    drop(guard);
    result??;
    let mut core = self.core.borrow_mut();
    core.used_byte = core.used_byte.saturating_add(byte_len);
    let index = core.run_li.len();
    core.run_li.push(SpillRun {
      id,
      part,
      has_filter,
      filter_tag,
      row_cnt,
      byte_len,
    });
    core.id_index.insert(id, index);
    Ok(id)
  }

  /// Drops one sealed run and its device bytes.
  pub fn drop_run(&mut self, id: u64) {
    let mut core = self.core.borrow_mut();
    let Some(index) = core.id_index.remove(&id) else {
      return;
    };
    let Some(byte_len) = core.run_li.get(index).map(|run| run.byte_len) else {
      return;
    };
    core.dead.insert(id);
    core.used_byte = core.used_byte.saturating_sub(byte_len);
    if let Some(device) = core.device.as_mut() {
      device.discard(id);
    }
    core.maybe_compact();
  }

  /// Drops every sealed run belonging to one partition in a single pass.
  pub fn drop_part(&mut self, part: u16) {
    let mut core = self.core.borrow_mut();
    core.compact();
    let SpillCore {
      device,
      run_li,
      id_index,
      used_byte,
      ..
    } = &mut *core;
    let old_li = take(run_li);
    let mut kept = Vec::with_capacity(old_li.len());
    let mut dropped_bytes = 0_usize;
    for run in old_li {
      if run.part == part {
        if let Some(dev) = device.as_mut() {
          dev.discard(run.id);
        }
        dropped_bytes = dropped_bytes.saturating_add(run.byte_len);
        id_index.remove(&run.id);
      } else {
        id_index.insert(run.id, kept.len());
        kept.push(run);
      }
    }
    *run_li = kept;
    *used_byte = used_byte.saturating_sub(dropped_bytes);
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
