/// Container magic of one sealed run.
const RUN_MAGIC: [u8; 4] = *b"PSPR";
/// Container version.
const RUN_VERSION: u8 = 2;
/// Header size of the run container.
const RUN_HEADER_LEN: usize = 24;
/// Flag bit marking an attached filter.
const FLAG_FILTER: u8 = 1;
/// Rows encoded into one independently compressed block.
pub(crate) const SPILL_BLOCK_ROW_CNT: usize = 1024;

thread_local! {
  /// Monotonic tag separating spill files of concurrent managers.
  static SPILL_DEVICE_TAG: Cell<u64> = const { Cell::new(0) };
}

/// Allocates a device tag unique on this core.
fn next_device_tag() -> u64 {
  SPILL_DEVICE_TAG.with(|tag| {
    let next = tag.get().saturating_add(1);
    tag.set(next);
    next
  })
}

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

  /// Reads one byte range of a sealed run without loading the whole run.
  fn read_range(
    &self,
    id: u64,
    offset: usize,
    len: usize,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    async move {
      let raw = self.read(id).await?;
      let end = offset
        .checked_add(len)
        .ok_or(Error::CorruptSpill("run range overflows"))?;
      raw
        .get(offset..end)
        .map(<[u8]>::to_vec)
        .ok_or(Error::CorruptSpill("run range is truncated"))
    }
  }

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

  fn read_range(
    &self,
    id: u64,
    offset: usize,
    len: usize,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    let range = self
      .run
      .get(&id)
      .and_then(|raw| offset.checked_add(len).and_then(|end| raw.get(offset..end)))
      .map(<[u8]>::to_vec);
    async move { range.ok_or(Error::CorruptSpill("run range is truncated")) }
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
  tag: u64,
  path_li: HashMap<u64, PathBuf>,
  byte_map: HashMap<u64, usize>,
  byte_cnt: usize,
}

impl HioSpillDevice {
  /// Creates a device rooted at an existing temporary directory.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      // Two managers may share one directory; the tag keeps their run
      // identifiers from colliding on the same physical file.
      tag: next_device_tag(),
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
    self.root.join(format!("spill-{}-{id}.run", self.tag))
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

  fn read_range(
    &self,
    id: u64,
    offset: usize,
    len: usize,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    let path = self.path_of(id);
    async move {
      let offset_u64 =
        u64::try_from(offset).map_err(|_| Error::CorruptSpill("run range overflows"))?;
      let file = open(path).await?;
      let buf = vec![0u8; len];
      let (result, buf) = file.read_exact_at(buf, offset_u64).await;
      result?;
      Ok(buf)
    }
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

impl SpillBackend {
  /// Builds an independent empty device over the same storage configuration.
  ///
  /// Recursive overflow stages need a fresh manager; an in-memory test device
  /// and a file-backed device both describe how to clone their configuration
  /// without sharing sealed runs.
  pub fn fresh(&self) -> Self {
    match self {
      Self::Mem(_) => Self::Mem(MemSpillDevice::new()),
      Self::Hio(device) => Self::Hio(HioSpillDevice::new(device.root().clone())),
    }
  }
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

  async fn read_range(&self, id: u64, offset: usize, len: usize) -> Result<Vec<u8>> {
    match self {
      Self::Mem(device) => device.read_range(id, offset, len).await,
      Self::Hio(device) => device.read_range(id, offset, len).await,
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

