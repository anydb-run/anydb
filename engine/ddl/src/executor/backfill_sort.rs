//! Bounded-memory external merge sort for online index backfill entries.
//!
//! Entries are buffered up to a byte budget, sorted by key and spilled to
//! local run files when the budget is reached. The final merge streams the
//! globally sorted entries while dropping identical duplicates and reporting
//! any conflicting value for the same key.

use core::{cmp::Reverse, mem::size_of};
use std::{
  cell::Cell,
  collections::BinaryHeap,
  env,
  fs::{File, create_dir, remove_dir_all, remove_file},
  io::{BufReader, BufWriter, Error as IoError, ErrorKind, Read, Write},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
  vec::IntoIter,
};

/// Maximum run files merged by one merge round.
const MERGE_FAN_IN: usize = 8;
/// Width of the spilled record header: key length plus value length.
const RECORD_HEAD_LEN: usize = 8;

thread_local! {
  /// Per-core spill directory sequence, unique within one process and thread.
  static SPILL_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// One key/value entry sorted by the external sorter.
pub(super) type SortEntry = (Vec<u8>, Vec<u8>);

/// Heap item of one spill run carrying its entry and run index.
type HeapItem = Reverse<(Vec<u8>, Vec<u8>, usize)>;

/// Failure of one external sort step.
#[derive(Debug)]
pub(super) enum SortError {
  /// A local spill file could not be read or written.
  Io(IoError),
  /// Two entries share one key with different payloads.
  Conflict,
}

impl From<IoError> for SortError {
  fn from(err: IoError) -> Self {
    Self::Io(err)
  }
}

/// Builds one local spill directory removed when its last reference drops.
struct SpillDir {
  path: PathBuf,
  next: Cell<u64>,
}

impl SpillDir {
  /// Creates a fresh per-sort temporary directory.
  fn create() -> Result<Self, IoError> {
    let mut last_err = None;
    for _ in 0..8 {
      let seq = SPILL_SEQ.with(|cell| {
        let value = cell.get();
        cell.set(value.saturating_add(1));
        value
      });
      let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
      let path = env::temp_dir().join(format!("anydb-backfill-{}-{nanos}-{seq}", process::id()));
      match create_dir(&path) {
        Ok(()) => {
          return Ok(Self {
            path,
            next: Cell::new(0),
          });
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => last_err = Some(err),
        Err(err) => return Err(err),
      }
    }
    Err(last_err.unwrap_or_else(|| {
      IoError::new(
        ErrorKind::AlreadyExists,
        "backfill spill directory collision",
      )
    }))
  }

  /// Returns a fresh run file path inside this directory.
  fn new_path(&self, tag: &str) -> PathBuf {
    let id = self.next.get();
    self.next.set(id.saturating_add(1));
    self.path.join(format!("{tag}-{id}.run"))
  }
}

impl Drop for SpillDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

/// Streaming global sort with local spill runs.
pub(super) struct BackfillSorter {
  buf: Vec<SortEntry>,
  buf_byte: usize,
  max_byte: usize,
  spill: Option<Rc<SpillDir>>,
  run_path_li: Vec<PathBuf>,
}

impl BackfillSorter {
  /// Creates a sorter whose in-memory run stays within `max_byte` bytes.
  pub(super) fn new(max_byte: usize) -> Self {
    Self {
      buf: Vec::new(),
      buf_byte: 0,
      max_byte: max_byte.max(1),
      spill: None,
      run_path_li: Vec::new(),
    }
  }

  /// Appends one index entry to the current in-memory run.
  pub(super) fn push(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), SortError> {
    self.buf_byte = self
      .buf_byte
      .saturating_add(key.len())
      .saturating_add(value.len())
      .saturating_add(size_of::<(Vec<u8>, Vec<u8>)>());
    self.buf.push((key, value));
    if self.buf_byte >= self.max_byte {
      self.spill()?;
    }
    Ok(())
  }

  /// Flushes the in-memory run into one sorted spill file.
  fn spill(&mut self) -> Result<(), SortError> {
    if self.buf.is_empty() {
      return Ok(());
    }
    self
      .buf
      .sort_unstable_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    let dir = match &self.spill {
      Some(dir) => Rc::clone(dir),
      None => {
        let dir = Rc::new(SpillDir::create()?);
        self.spill = Some(Rc::clone(&dir));
        dir
      }
    };
    let path = dir.new_path("run");
    write_run(&path, &mut self.buf)?;
    self.buf_byte = 0;
    self.run_path_li.push(path);
    Ok(())
  }

  /// Finishes input, reduces spill runs and returns the sorted stream.
  pub(super) fn finish(mut self) -> Result<SortedEntryStream, SortError> {
    if self.run_path_li.is_empty() {
      self
        .buf
        .sort_unstable_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
      return Ok(SortedEntryStream {
        source: EntrySource::Mem(self.buf.into_iter()),
        prev: None,
        _spill: None,
      });
    }
    self.spill()?;
    let dir = self.spill.take();
    let mut path_li = self.run_path_li;
    while path_li.len() > MERGE_FAN_IN {
      let dir_ref = dir
        .as_ref()
        .ok_or_else(|| SortError::Io(IoError::other("backfill spill directory is missing")))?;
      let mut next_li = Vec::with_capacity(path_li.len().div_ceil(MERGE_FAN_IN));
      for group in path_li.chunks(MERGE_FAN_IN) {
        let Some((first, rest)) = group.split_first() else {
          continue;
        };
        if rest.is_empty() {
          next_li.push(first.clone());
          continue;
        }
        let out_path = dir_ref.new_path("merge");
        merge_group_to_file(group, &out_path)?;
        for path in group {
          let _ = remove_file(path);
        }
        next_li.push(out_path);
      }
      path_li = next_li;
    }
    let source = EntrySource::Merge(MergeStream::new(&path_li)?);
    Ok(SortedEntryStream {
      source,
      prev: None,
      _spill: dir,
    })
  }
}

/// One sorted unique entry stream over memory or spill runs.
pub(super) struct SortedEntryStream {
  source: EntrySource,
  prev: Option<SortEntry>,
  _spill: Option<Rc<SpillDir>>,
}

impl SortedEntryStream {
  /// Returns the next unique entry, dropping identical duplicates and rejecting
  /// a conflicting value for a key already seen in the sorted order.
  pub(super) fn next_entry(&mut self) -> Result<Option<SortEntry>, SortError> {
    next_unique(&mut self.source, &mut self.prev)
  }
}

/// Source backing one sorted entry stream.
enum EntrySource {
  Mem(IntoIter<SortEntry>),
  Merge(MergeStream),
}

impl EntrySource {
  /// Reads one raw entry in ascending `(key, value)` order.
  fn next_raw(&mut self) -> Result<Option<SortEntry>, SortError> {
    match self {
      Self::Mem(iter) => Ok(iter.next()),
      Self::Merge(merge) => merge.next_raw(),
    }
  }
}

/// Reads the next unique entry from `source` and updates `prev`.
fn next_unique(
  source: &mut EntrySource,
  prev: &mut Option<SortEntry>,
) -> Result<Option<SortEntry>, SortError> {
  loop {
    let Some((key, value)) = source.next_raw()? else {
      return Ok(None);
    };
    match prev {
      Some((prev_key, prev_value)) if prev_key == &key => {
        if prev_value != &value {
          return Err(SortError::Conflict);
        }
      }
      _ => {
        *prev = Some((key.clone(), value.clone()));
        return Ok(Some((key, value)));
      }
    }
  }
}

/// Reader of one sorted spill run.
struct RunReader {
  reader: BufReader<File>,
}

impl RunReader {
  /// Reads one length-prefixed record, returning `None` at end of file.
  fn next_raw(&mut self) -> Result<Option<SortEntry>, SortError> {
    let mut head = [0_u8; RECORD_HEAD_LEN];
    let mut filled = 0_usize;
    while filled < RECORD_HEAD_LEN {
      let read = self.reader.read(&mut head[filled..])?;
      if read == 0 {
        if filled == 0 {
          return Ok(None);
        }
        return Err(SortError::Io(IoError::new(
          ErrorKind::UnexpectedEof,
          "truncated backfill spill record header",
        )));
      }
      filled += read;
    }
    let key_len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
    let value_len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
    let mut key = vec![0_u8; key_len];
    self.reader.read_exact(&mut key)?;
    let mut value = vec![0_u8; value_len];
    self.reader.read_exact(&mut value)?;
    Ok(Some((key, value)))
  }
}

/// K-way merge over sorted spill runs.
struct MergeStream {
  reader_li: Vec<RunReader>,
  heap: BinaryHeap<HeapItem>,
}

impl MergeStream {
  /// Opens every run and seeds the heap with its first key.
  fn new(path_li: &[PathBuf]) -> Result<Self, SortError> {
    let mut reader_li = Vec::with_capacity(path_li.len());
    let mut heap = BinaryHeap::new();
    for (idx, path) in path_li.iter().enumerate() {
      let mut reader = RunReader {
        reader: BufReader::new(File::open(path)?),
      };
      if let Some((key, value)) = reader.next_raw()? {
        heap.push(Reverse((key, value, idx)));
      }
      reader_li.push(reader);
    }
    Ok(Self { reader_li, heap })
  }

  /// Pops the smallest entry and refills its run.
  fn next_raw(&mut self) -> Result<Option<SortEntry>, SortError> {
    let Some(Reverse((key, value, idx))) = self.heap.pop() else {
      return Ok(None);
    };
    let Some(reader) = self.reader_li.get_mut(idx) else {
      return Err(SortError::Io(IoError::new(
        ErrorKind::InvalidData,
        "backfill spill run index is out of range",
      )));
    };
    if let Some((next_key, next_value)) = reader.next_raw()? {
      self.heap.push(Reverse((next_key, next_value, idx)));
    }
    Ok(Some((key, value)))
  }
}

/// Sorts and writes one in-memory buffer into a spill run.
fn write_run(path: &Path, buf: &mut Vec<SortEntry>) -> Result<(), SortError> {
  let file = File::create(path)?;
  let mut writer = BufWriter::new(file);
  for (key, value) in buf.drain(..) {
    write_record(&mut writer, &key, &value)?;
  }
  writer.flush()?;
  Ok(())
}

/// Merges one group of runs into a reduced spill run.
fn merge_group_to_file(path_li: &[PathBuf], out_path: &Path) -> Result<(), SortError> {
  let mut source = EntrySource::Merge(MergeStream::new(path_li)?);
  let mut prev = None;
  let file = File::create(out_path)?;
  let mut writer = BufWriter::new(file);
  while let Some((key, value)) = next_unique(&mut source, &mut prev)? {
    write_record(&mut writer, &key, &value)?;
  }
  writer.flush()?;
  Ok(())
}

/// Writes one length-prefixed record into a spill run.
fn write_record(writer: &mut impl Write, key: &[u8], value: &[u8]) -> Result<(), SortError> {
  let key_len = u32::try_from(key.len()).map_err(|_| {
    SortError::Io(IoError::new(
      ErrorKind::InvalidData,
      "backfill spill key is too large",
    ))
  })?;
  let value_len = u32::try_from(value.len()).map_err(|_| {
    SortError::Io(IoError::new(
      ErrorKind::InvalidData,
      "backfill spill value is too large",
    ))
  })?;
  writer.write_all(&key_len.to_le_bytes())?;
  writer.write_all(&value_len.to_le_bytes())?;
  writer.write_all(key)?;
  writer.write_all(value)?;
  Ok(())
}
