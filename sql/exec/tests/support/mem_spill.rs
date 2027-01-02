//! Test-only spill devices.
//!
//! Production exposes only the file-backed [`anydb_exec::HioSpillDevice`]; the
//! in-memory device lives here so a corrupted run can be rewritten without
//! touching real files.

use std::future::Future;

use anydb_exec::{Error, Result, SpillDevice};

/// In-memory device used by tests that need to inspect or corrupt raw runs.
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

  async fn run_len(&self, id: u64) -> Result<usize> {
    self
      .run
      .get(&id)
      .map(Vec::len)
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
