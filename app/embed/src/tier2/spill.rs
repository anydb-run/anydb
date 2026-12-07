//! Disk-backed transition spill device.

use super::*;

thread_local! {
  /// Monotonic tag separating spill files of instances on one core.
  static SPILL_TAG: Cell<u64> = const { Cell::new(1) };
}

/// Allocates one instance tag unique on this core.
fn next_spill_tag() -> u64 {
  SPILL_TAG.with(|tag| {
    let next = tag.get() & u64::from(u32::MAX);
    tag.set(next.saturating_add(1));
    next
  })
}

/// One sealed transition segment stored in RAM or on disk.
enum SpillLoc {
  /// Segment kept below the transition buffer's `work_mem`.
  Memory(Vec<u8>),
  /// Segment written under the spill root.
  Disk(PathBuf),
}

/// Disk-backed transition spill used by statement triggers.
///
/// `TransitionBuffer` keeps rows in RAM until its `work_mem` is reached and
/// only then seals a segment, so every segment handed to this device is already
/// above the budget. A segment goes to a real file under the spill root when an
/// `hio` runtime is active; outside a runtime, or without a spill root, it
/// stays in memory. A handle carries the writer's instance tag and its local
/// sequence, so a reader on the same core derives the file name even when the
/// capture writer and the trigger reader are distinct instances.
pub struct HioSpill {
  /// Root directory of spill files; `None` keeps every segment in RAM.
  dir: Option<PathBuf>,
  /// Instance tag embedded in every handle.
  tag: u64,
  /// Next local segment index.
  next: u64,
  /// Segments written by this instance.
  page_map: HashMap<u64, SpillLoc>,
}

impl Default for HioSpill {
  fn default() -> Self {
    Self::new(default_spill_dir())
  }
}

impl HioSpill {
  /// Creates a spill device rooted at `dir`; `None` keeps segments in RAM.
  ///
  /// A driver that cannot reach the file system (the deterministic mock
  /// runtime and a caller outside any runtime) also falls back to RAM instead
  /// of panicking inside `hio::fs`.
  pub fn new(dir: Option<PathBuf>) -> Self {
    Self {
      dir: dir.filter(|_| hio::try_current_driver().is_some()),
      tag: next_spill_tag(),
      next: 0,
      page_map: HashMap::default(),
    }
  }

  /// Number of segments written by this instance.
  pub fn segment_cnt(&self) -> usize {
    self.page_map.len()
  }

  /// Allocates the next handle of this instance.
  fn next_handle(&mut self) -> u64 {
    let local = self.next & u64::from(u32::MAX);
    self.next = self.next.saturating_add(1);
    (self.tag << 32) | local
  }

  /// File holding one sealed segment, when a spill root is configured.
  fn path_of(&self, handle: u64) -> Option<PathBuf> {
    let dir = self.dir.as_ref()?;
    let tag = handle >> 32;
    let local = handle & u64::from(u32::MAX);
    Some(dir.join(format!(
      "transition-{}-{:?}-{tag}-{local}.spill",
      process::id(),
      thread::current().id()
    )))
  }
}

impl TransitionSpill for HioSpill {
  type Error = Tier2Error;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, Self::Error> {
    let handle = self.next_handle();
    match self.path_of(handle) {
      Some(path) => {
        if let Some(dir) = path.parent() {
          hio_fs::create_dir_all(dir)
            .await
            .map_err(|err| Tier2Error::message(err.to_string()))?;
        }
        hio_fs::write(&path, &raw)
          .await
          .map_err(|err| Tier2Error::message(err.to_string()))?;
        self.page_map.insert(handle, SpillLoc::Disk(path));
      }
      None => {
        self.page_map.insert(handle, SpillLoc::Memory(raw));
      }
    }
    Ok(SpillHandle(handle))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      return hio_fs::read(path)
        .await
        .map_err(|err| Tier2Error::message(err.to_string()));
    }
    match self.page_map.get(&handle.0) {
      Some(SpillLoc::Memory(raw)) => Ok(raw.clone()),
      Some(SpillLoc::Disk(path)) => hio_fs::read(path)
        .await
        .map_err(|err| Tier2Error::message(err.to_string())),
      None => Err(Tier2Error::message("unknown transition spill segment")),
    }
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      // Cleanup is best-effort: the original trigger failure is more useful
      // than a removal error.
      let _ = hio_fs::remove_file(path).await;
    }
    self.page_map.remove(&handle.0);
    Ok(())
  }
}

impl Drop for HioSpill {
  fn drop(&mut self) {
    for loc in self.page_map.values() {
      if let SpillLoc::Disk(path) = loc {
        // The async removal may not have run for an aborted statement; a
        // synchronous best-effort sweep keeps the spill root clean.
        let _ = std_fs::remove_file(path);
      }
    }
  }
}

/// Spill root of this process, or `None` outside an `hio` runtime.
fn default_spill_dir() -> Option<PathBuf> {
  let _ = hio::try_current_driver()?;
  Some(env::temp_dir().join("anydb-spill"))
}
