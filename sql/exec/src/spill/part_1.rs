/// Container magic of one sealed run.
const RUN_MAGIC: [u8; 4] = *b"PSPR";
/// Container version.
const RUN_VERSION: u8 = 1;
/// Header size of the run container.
const RUN_HEADER_LEN: usize = 24;
/// Flag bit marking an attached filter.
const FLAG_FILTER: u8 = 1;

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_I8: u8 = 2;
const TAG_I16: u8 = 3;
const TAG_I32: u8 = 4;
const TAG_I64: u8 = 5;
const TAG_U8: u8 = 6;
const TAG_U16: u8 = 7;
const TAG_U32: u8 = 8;
const TAG_U64: u8 = 9;
const TAG_I128: u8 = 10;
const TAG_U128: u8 = 11;
const TAG_F32: u8 = 12;
const TAG_F64: u8 = 13;
const TAG_TEXT: u8 = 14;
const TAG_BYTEA: u8 = 15;
const TAG_UUID: u8 = 16;
const TAG_TIMESTAMP: u8 = 17;
const TAG_DATE: u8 = 18;
const TAG_TIME: u8 = 19;
const TAG_TIMETZ: u8 = 20;
const TAG_INTERVAL: u8 = 21;
const TAG_VECTOR: u8 = 22;
const TAG_OID: u8 = 23;
const TAG_JSONB: u8 = 24;
const TAG_INET: u8 = 25;
const TAG_NUMERIC: u8 = 26;
const TAG_ARRAY: u8 = 27;

/// Selects the static filter attached to a sealed run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunFilterKind {
  /// No filter; every read scans the run.
  None,
  /// Hash-partition filter over one join key.
  Hash {
    /// Key column.
    key_col: usize,
    /// Common join type.
    ty: SqlType,
  },
  /// Sorted-run digest over memcomparable keys.
  Sorted {
    /// Leading sort-key columns.
    key_col_li: Vec<usize>,
  },
}

/// One probe passed to a sealed run.
#[derive(Debug, Clone, PartialEq)]
pub enum RunProbe {
  /// Canonical hash probe of a hash-partition run.
  Hash {
    /// Probe key.
    key: OwnedDatum,
    /// Common join type.
    ty: SqlType,
  },
  /// Memcomparable prefix probe of a sorted run.
  Sorted {
    /// Probe key bytes.
    key: Vec<u8>,
  },
}

/// One sealed run tracked by the manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillRun {
  /// Device-local run identifier.
  pub id: u64,
  /// Hash partition this run belongs to.
  pub part: u16,
  /// Whether the run carries a filter.
  pub has_filter: bool,
  /// Filter blob tag, or zero when absent.
  pub filter_tag: u8,
  /// Rows in the run.
  pub row_cnt: usize,
  /// Encoded run bytes, including filtering overhead.
  pub byte_len: usize,
}

/// Synchronous discard plus asynchronous transfer contract of one spill device.
pub trait SpillDevice {
  /// Writes one sealed run.
  fn write(&mut self, id: u64, raw: &[u8]) -> impl Future<Output = Result<()>>;

  /// Reads one sealed run.
  fn read(&self, id: u64) -> impl Future<Output = Result<Vec<u8>>>;

  /// Drops one run without awaiting, used by `Drop` cleanup.
  fn discard(&mut self, id: u64);

  /// Encoded bytes currently held.
  fn byte_cnt(&self) -> usize;
}

/// In-memory device used by tests and embedded runs.
#[derive(Debug, Default)]
pub struct MemSpillDevice {
  run: ihash::HashMap<u64, Vec<u8>>,
  byte_cnt: usize,
}

impl MemSpillDevice {
  /// Creates an empty device.
  pub fn new() -> Self {
    Self::default()
  }

  /// Encoded bytes currently held.
  pub const fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }

  /// Overwrites one raw run body; tests use this to corrupt a filter checksum.
  pub fn overwrite(&mut self, id: u64, raw: Vec<u8>) {
    let previous = self.run.insert(id, raw);
    self.byte_cnt -= previous.as_ref().map_or(0, Vec::len);
    self.byte_cnt += self.run.get(&id).map_or(0, Vec::len);
  }

  /// Reads one raw run body.
  pub fn raw(&self, id: u64) -> Option<&[u8]> {
    self.run.get(&id).map(Vec::as_slice)
  }

  /// Number of retained runs.
  pub fn run_cnt(&self) -> usize {
    self.run.len()
  }
}

impl SpillDevice for MemSpillDevice {
  async fn write(&mut self, id: u64, raw: &[u8]) -> Result<()> {
    let previous = self.run.insert(id, raw.to_vec());
    self.byte_cnt -= previous.as_ref().map_or(0, Vec::len);
    self.byte_cnt += self.run.get(&id).map_or(0, Vec::len);
    Ok(())
  }

  async fn read(&self, id: u64) -> Result<Vec<u8>> {
    self
      .run
      .get(&id)
      .cloned()
      .ok_or(Error::CorruptSpill("run is missing"))
  }

  fn discard(&mut self, id: u64) {
    if let Some(raw) = self.run.remove(&id) {
      self.byte_cnt = self.byte_cnt.saturating_sub(raw.len());
    }
  }

  fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }
}

/// `hio::fs` device writing each run under one temporary directory.
///
/// Writes go through [`AlignedBuf`] so a direct-I/O driver receives a
/// sector-aligned source buffer, and `discard` removes the physical
/// `spill-{id}.run` file instead of only forgetting its accounting.
pub struct HioSpillDevice {
  root: PathBuf,
  path_li: HashMap<u64, PathBuf>,
  byte_map: HashMap<u64, usize>,
  byte_cnt: usize,
}

impl HioSpillDevice {
  /// Creates a device rooted at an existing temporary directory.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      path_li: HashMap::default(),
      byte_map: HashMap::default(),
      byte_cnt: 0,
    }
  }

  /// Device root.
  pub fn root(&self) -> &PathBuf {
    &self.root
  }

  fn path_of(&self, id: u64) -> PathBuf {
    self.root.join(format!("spill-{id}.run"))
  }
}

impl SpillDevice for HioSpillDevice {
  fn write(&mut self, id: u64, raw: &[u8]) -> impl Future<Output = Result<()>> {
    let path = self.path_of(id);
    let len = raw.len();
    // Register the path before the write so a cancelled or failed write still
    // has a teardown record and never leaks a file.
    self.path_li.insert(id, path.clone());
    async move {
      write_owned(&path, AlignedBuf::from_slice(raw)).await?;
      if let Some(previous) = self.byte_map.insert(id, len) {
        self.byte_cnt = self.byte_cnt.saturating_sub(previous);
      }
      self.byte_cnt = self.byte_cnt.saturating_add(len);
      Ok(())
    }
  }

  fn read(&self, id: u64) -> impl Future<Output = Result<Vec<u8>>> {
    let path = self.path_of(id);
    async move { Ok(read(path).await?) }
  }

  fn discard(&mut self, id: u64) {
    if let Some(path) = self.path_li.remove(&id) {
      let len = self.byte_map.remove(&id).unwrap_or_default();
      self.byte_cnt = self.byte_cnt.saturating_sub(len);
      let spawn_path = path.clone();
      if let Ok(handle) = hio::try_spawn_local(async move {
        let _ = remove_file(spawn_path).await;
      }) {
        drop(handle);
      } else {
        // Outside a `hio` runtime the local spawn cannot own the deletion, so
        // fall back to the synchronous removal instead of leaking the file.
        let _ = fs::remove_file(path);
      }
    }
  }

  fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }
}

impl Drop for HioSpillDevice {
  fn drop(&mut self) {
    let id_li: Vec<u64> = self.path_li.keys().copied().collect();
    for id in id_li {
      self.discard(id);
    }
  }
}

/// Device selected by an operator.
pub enum SpillBackend {
  /// In-memory device.
  Mem(MemSpillDevice),
  /// `hio::fs` device.
  Hio(HioSpillDevice),
}

impl SpillDevice for SpillBackend {
  async fn write(&mut self, id: u64, raw: &[u8]) -> Result<()> {
    match self {
      Self::Mem(device) => device.write(id, raw).await,
      Self::Hio(device) => device.write(id, raw).await,
    }
  }

  async fn read(&self, id: u64) -> Result<Vec<u8>> {
    match self {
      Self::Mem(device) => device.read(id).await,
      Self::Hio(device) => device.read(id).await,
    }
  }

  fn discard(&mut self, id: u64) {
    match self {
      Self::Mem(device) => device.discard(id),
      Self::Hio(device) => device.discard(id),
    }
  }

  fn byte_cnt(&self) -> usize {
    match self {
      Self::Mem(device) => device.byte_cnt(),
      Self::Hio(device) => device.byte_cnt(),
    }
  }
}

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

/// Per-operator spill manager.
pub struct SpillManager<D: SpillDevice + 'static> {
  core: Rc<RefCell<SpillCore<D>>>,
  work_mem: usize,
  collation_is_binary: bool,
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
  pub fn from_context<E: SqlDialect, P: SysViewHostSpi>(
    device: D,
    ctx: &ExecContext<E, P>,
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
  ///
  /// `RunFilterKind::Sorted` assumes the caller already ordered the rows under
  /// its `SortKeySpec`; the manager never reorders a sorted run.
  pub async fn write_run<E: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    chunk: &DataChunk,
    filter_kind: RunFilterKind,
    ctx: &mut ExecContext<E, P>,
  ) -> Result<u64> {
    ctx.checkpoint().await?;
    let col_ty = &chunk.col_ty;
    let row_li = chunk.row_slice();
    let (filter_raw, filter_tag) = match &filter_kind {
      RunFilterKind::None => (None, 0),
      RunFilterKind::Hash { key_col, ty } => {
        if !self.collation_is_binary {
          (None, 0)
        } else {
          let key_li: Vec<OwnedDatum> = row_li
            .iter()
            .filter_map(|row| row.get(*key_col).cloned())
            .collect();
          RuntimeFilter::build(&key_li, *ty, true)
            .to_blob()
            .map_or((None, 0), |blob| (Some(blob), 1))
        }
      }
      RunFilterKind::Sorted { key_col_li } => {
        let mut hash_li = Vec::with_capacity(row_li.len().saturating_mul(2));
        let mut previous: Option<Vec<u8>> = None;
        for row in row_li {
          let key = sorted_key(row, key_col_li)?;
          push_prefix_hash_after(previous.as_deref(), &key, DEFAULT_MAX_LEN, &mut hash_li);
          previous = Some(key);
        }
        if hash_li.is_empty() {
          (None, 0)
        } else {
          let digest = RangeDigest::from_unique_prefix_hash_li(&hash_li, DEFAULT_MAX_LEN)
            .map_err(|_| Error::CorruptSpill("sorted digest build failed"))?;
          (Some(range_blob(&digest)), 1)
        }
      }
    };
    let payload = encode_row_li(col_ty, row_li)?;
    let frame = Frame::pack_adaptive(&payload)?;
    let mut out = Vec::with_capacity(RUN_HEADER_LEN + frame.len() + 512);
    out.extend_from_slice(&RUN_MAGIC);
    out.push(RUN_VERSION);
    out.push(if filter_raw.is_some() { FLAG_FILTER } else { 0 });
    out.push(filter_tag);
    out.push(0);
    let filter_crc = filter_raw.as_deref().map_or(0, crc32);
    out.extend_from_slice(&filter_crc.to_le_bytes());
    out.extend_from_slice(&(filter_raw.as_ref().map_or(0, Vec::len) as u32).to_le_bytes());
    out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
    out.extend_from_slice(&(row_li.len() as u32).to_le_bytes());
    if let Some(filter) = &filter_raw {
      out.extend_from_slice(filter);
    }
    out.extend_from_slice(&frame);
    let byte_len = out.len();
    let id = {
      let mut core = self.core.borrow_mut();
      let id = core.next_id;
      core.next_id += 1;
      id
    };
    let mut device = self
      .core
      .borrow_mut()
      .device
      .take()
      .ok_or(Error::CorruptSpill("spill device is busy"))?;
    let result = ctx.race(device.write(id, &out)).await;
    self.core.borrow_mut().device = Some(device);
    result??;
    let mut core = self.core.borrow_mut();
    core.used_byte = core.used_byte.saturating_add(byte_len);
    core.run_li.push(SpillRun {
      id,
      part,
      has_filter: filter_raw.is_some(),
      filter_tag,
      row_cnt: row_li.len(),
      byte_len,
    });
    Ok(id)
  }

  /// Reads one run, pruning it when the static filter rejects the probe.
  pub async fn read_run<E: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    id: u64,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let device = self
      .core
      .borrow_mut()
      .device
      .take()
      .ok_or(Error::CorruptSpill("spill device is busy"))?;
    let result = ctx.race(device.read(id)).await;
    self.core.borrow_mut().device = Some(device);
    let raw = result??;
    let header = raw
      .get(..RUN_HEADER_LEN)
      .ok_or(Error::CorruptSpill("run header is truncated"))?;
    if header.get(..4) != Some(RUN_MAGIC.as_slice()) || header.get(4).copied() != Some(RUN_VERSION)
    {
      return Err(Error::CorruptSpill("run header is invalid"));
    }
    let flag = header.get(5).copied().unwrap_or(0);
    let filter_crc = read_u32(header, 8)?;
    let filter_len = read_u32(header, 12)? as usize;
    let frame_len = read_u32(header, 16)? as usize;
    let row_cnt = read_u32(header, 20)? as usize;
    let filter_end = RUN_HEADER_LEN.saturating_add(filter_len);
    let filter_raw = raw.get(RUN_HEADER_LEN..filter_end);
    let frame_raw = raw
      .get(filter_end..filter_end.saturating_add(frame_len))
      .ok_or(Error::CorruptSpill("frame is truncated"))?;
    // Check the CRC32-verified static filter before decompressing the frame.
    if flag & FLAG_FILTER != 0
      && let Some(filter) = filter_raw
      && crc32(filter) == filter_crc
      && let Some(probe) = probe
      && filter_reject(filter, probe)?
    {
      return Ok(None);
    }
    let body = Frame::unpack(frame_raw)?;
    let payload: &[u8] = body.as_ref();
    let row_li = decode_row_li(payload, row_cnt)?;
    Ok(Some(DataChunk::from_row_li(col_ty.to_vec(), row_li)?))
  }

  /// Reads every run of one partition.
  pub async fn read_part<E: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    col_ty: &[SqlType],
    probe: Option<&RunProbe>,
    ctx: &mut ExecContext<E, P>,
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

/// Applies a static filter probe.
fn filter_reject(filter: &[u8], probe: &RunProbe) -> Result<bool> {
  match probe {
    RunProbe::Hash { key, ty } => {
      let Some(hash) = canonical_hash(key, *ty) else {
        return Ok(false);
      };
      Ok(matches!(probe_blob(filter, hash), Some(false)))
    }
    RunProbe::Sorted { key } => Ok(matches!(probe_range_blob(filter, key), Some(false))),
  }
}

/// Memcomparable key of the leading sort columns.
pub fn sorted_key(row: &[OwnedDatum], key_col_li: &[usize]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  for col in key_col_li {
    let value = row.get(*col).unwrap_or(&OwnedDatum::Null);
    let key = key_datum(value);
    encode_key_li(&[key], &mut out).map_err(|_| Error::CorruptSpill("key encoding failed"))?;
  }
  Ok(out)
}

fn key_datum(value: &OwnedDatum) -> KeyDatum<'_> {
  match value {
    OwnedDatum::Null => KeyDatum::Null,
    OwnedDatum::Int1(v) => KeyDatum::Int(i64::from(*v)),
    OwnedDatum::Int2(v) => KeyDatum::Int(i64::from(*v)),
    OwnedDatum::Int4(v) => KeyDatum::Int(i64::from(*v)),
    OwnedDatum::Int8(v) => KeyDatum::Int(*v),
    OwnedDatum::Uint1(v) => KeyDatum::Uint(u64::from(*v)),
    OwnedDatum::Uint2(v) => KeyDatum::Uint(u64::from(*v)),
    OwnedDatum::Uint4(v) => KeyDatum::Uint(u64::from(*v)),
    OwnedDatum::Uint8(v) => KeyDatum::Uint(*v),
    OwnedDatum::Float4(v) => KeyDatum::Float(f64::from(*v)),
    OwnedDatum::Float8(v) => KeyDatum::Float(*v),
    OwnedDatum::Bool(v) => KeyDatum::Int(i64::from(*v)),
    OwnedDatum::Text(v) => KeyDatum::Bytea(Cow::Borrowed(v.as_bytes())),
    OwnedDatum::Bytea(v) => KeyDatum::Bytea(Cow::Borrowed(v)),
    other => {
      let raw = canonical_encode(other, SqlType::Unknown).unwrap_or_default();
      KeyDatum::Bytea(Cow::Owned(raw))
    }
  }
}

/// Encodes rows without the outer frame.
pub fn encode_row_li(col_ty: &[SqlType], row_li: &[DataRow]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(row_li.len().saturating_mul(32));
  out.extend_from_slice(&(col_ty.len() as u32).to_le_bytes());
  out.extend_from_slice(&(row_li.len() as u32).to_le_bytes());
  for row in row_li {
    if row.len() != col_ty.len() {
      return Err(Error::RowWidth);
    }
    for value in row {
      encode_value(value, &mut out);
    }
  }
  Ok(out)
}

/// Decodes rows previously written by [`encode_row_li`].
pub fn decode_row_li(raw: &[u8], expected_row_cnt: usize) -> Result<Vec<DataRow>> {
  let col_len = read_u32(raw, 0)? as usize;
  let row_len = read_u32(raw, 4)? as usize;
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  let payload_byte = raw.len().saturating_sub(8);
  // Every value carries at least its one-byte tag, so a corrupt header cannot
  // force a capacity larger than the remaining payload.
  if col_len == 0 || row_len.saturating_mul(col_len) > payload_byte {
    return Err(Error::CorruptSpill("row shape exceeds the payload"));
  }
  let mut row_li = Vec::with_capacity(row_len.min(payload_byte));
  let mut offset = 8;
  for _ in 0..row_len {
    let mut row = Vec::with_capacity(col_len.min(payload_byte));
    for _ in 0..col_len {
      let (value, used) = decode_value(raw, offset)?;
      row.push(value);
      offset = offset.saturating_add(used);
    }
    row_li.push(row);
  }
  Ok(row_li)
}
