//! Bounded-memory external merge sort for online index backfill entries.
//!
//! Entries are buffered up to a byte budget, sorted by key and spilled to
//! local run files asynchronously through `hio::try_spawn_blocking` so disk
//! syscalls never stall the single-core event loop. Each record is framed with
//! canonical varints and guarded by a hardware Castagnoli CRC32C checksum
//! (`crc32c_simd`). The final merge streams globally sorted entries while
//! dropping identical duplicates and reporting any conflicting value for the
//! same key.

use core::{cmp::Ordering, mem};
use std::{
  cell::Cell,
  env,
  fs::{File, create_dir, remove_dir, remove_file},
  io::{BufWriter, Error as IoError, ErrorKind, Read, Write},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
  vec::IntoIter,
};

use anydb_tuple::{decode_var_u64, encode_var_u64};
use crc32c_simd::crc32c;
use hio::try_spawn_blocking;
use loser_tree::LoserTree;

/// Maximum run files merged by one merge round.
const MERGE_FAN_IN: usize = 8;
/// Chunk size for buffered offloaded reads.
const READ_CHUNK_BYTE: usize = 256 * 1024;
/// Buffer size before flushing batched records during offloaded merge writes.
const WRITE_CHUNK_BYTE: usize = 256 * 1024;

thread_local! {
  /// Per-core spill directory sequence, unique within one process and thread.
  static SPILL_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// One key/value entry sorted by the external sorter.
pub(super) type SortEntry = (Vec<u8>, Vec<u8>);

type RunTree = LoserTree<SortEntry, fn(&SortEntry, &SortEntry) -> Ordering>;

/// Failure of one external sort step.
#[derive(Debug)]
pub(super) enum SortError {
  /// A local spill file could not be read or written or failed integrity verification.
  Io(IoError),
  /// Two entries share one key with different payloads.
  Conflict,
}

impl From<IoError> for SortError {
  fn from(err: IoError) -> Self {
    Self::Io(err)
  }
}

fn corrupt_spill() -> SortError {
  SortError::Io(IoError::new(
    ErrorKind::InvalidData,
    "corrupt backfill spill record",
  ))
}

fn encode_record(key: &[u8], value: &[u8], out: &mut Vec<u8>) {
  let start = out.len();
  encode_var_u64(key.len() as u64, out);
  encode_var_u64(value.len() as u64, out);
  out.extend_from_slice(key);
  out.extend_from_slice(value);
  let crc = crc32c(&out[start..]);
  out.extend_from_slice(&crc.to_le_bytes());
}

async fn offload_blocking<F, R>(f: F) -> Result<R, SortError>
where
  F: FnOnce() -> Result<R, IoError> + Send + 'static,
  R: Send + 'static,
{
  let handle = try_spawn_blocking(f).map_err(|err| {
    SortError::Io(IoError::other(format!(
      "blocking io pool unavailable: {err}"
    )))
  })?;
  Ok(handle.await??)
}

/// Schedules cleanup `f` onto the blocking pool without cancelling on drop.
fn spawn_detached_blocking<F>(f: F)
where
  F: FnOnce() + Send + 'static,
{
  struct RunOnDrop<F: FnOnce()>(Option<F>);
  impl<F: FnOnce()> Drop for RunOnDrop<F> {
    fn drop(&mut self) {
      if let Some(cb) = self.0.take() {
        cb();
      }
    }
  }

  let mut guard = RunOnDrop(Some(f));
  if let Ok(handle) = hio_exec::try_spawn_local(async move {
    let Some(cb) = guard.0.take() else {
      return;
    };
    if let Ok(job) = try_spawn_blocking(cb) {
      let _ = job.await;
    }
  }) {
    handle.detach();
  }
}

async fn fs_create_dir(path: &Path) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  offload_blocking(move || create_dir(&owned)).await
}

async fn fs_remove_file(path: &Path) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  offload_blocking(move || match remove_file(&owned) {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
    Err(err) => Err(err),
  })
  .await
}

async fn fs_remove_dir(path: &Path) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  offload_blocking(move || match remove_dir(&owned) {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
    Err(err) => Err(err),
  })
  .await
}

/// Unique temporary spill directory cleaned up explicitly via `async fn cleanup`.
struct SpillDir {
  path: PathBuf,
  run_paths: Vec<PathBuf>,
  cleaned: bool,
}

impl SpillDir {
  async fn create() -> Result<Self, SortError> {
    let base = env::temp_dir();
    let pid = process::id();
    let stamp = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    for _ in 0..32 {
      let seq = SPILL_SEQ.with(|cell| {
        let next = cell.get().wrapping_add(1);
        cell.set(next);
        next
      });
      let dir = base.join(format!("anydb-backfill-{pid}-{stamp:x}-{seq}"));
      match fs_create_dir(&dir).await {
        Ok(()) => {
          return Ok(Self {
            path: dir,
            run_paths: Vec::new(),
            cleaned: false,
          });
        }
        Err(SortError::Io(err)) if err.kind() == ErrorKind::AlreadyExists => continue,
        Err(err) => return Err(err),
      }
    }
    Err(SortError::Io(IoError::new(
      ErrorKind::AlreadyExists,
      "exhausted backfill spill directory names",
    )))
  }

  fn path(&self) -> &Path {
    &self.path
  }

  fn register_run(&mut self, path: PathBuf) {
    self.run_paths.push(path);
  }

  fn forget_run(&mut self, path: &Path) {
    self.run_paths.retain(|item| item != path);
  }

  async fn cleanup(&mut self) -> Result<(), SortError> {
    if self.cleaned {
      return Ok(());
    }
    let paths = mem::take(&mut self.run_paths);
    let mut first_err = None;
    for path in paths {
      if let Err(err) = fs_remove_file(&path).await
        && first_err.is_none()
      {
        first_err = Some(err);
      }
    }
    if let Err(err) = fs_remove_dir(&self.path).await
      && first_err.is_none()
    {
      first_err = Some(err);
    }
    self.cleaned = true;
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}

impl Drop for SpillDir {
  fn drop(&mut self) {
    if self.cleaned {
      return;
    }
    self.cleaned = true;
    let path = mem::take(&mut self.path);
    let run_paths = mem::take(&mut self.run_paths);
    if path.as_os_str().is_empty() && run_paths.is_empty() {
      return;
    }
    spawn_detached_blocking(move || {
      for run in run_paths {
        let _ = remove_file(&run);
      }
      if !path.as_os_str().is_empty() {
        let _ = remove_dir(&path);
      }
    });
  }
}

/// Buffered offloaded writer staging entries before dispatching blocking writes.
struct RunWriter {
  file: Option<File>,
  staging: Vec<u8>,
}

impl RunWriter {
  async fn create(path: &Path) -> Result<Self, SortError> {
    let owned = path.to_path_buf();
    let file = offload_blocking(move || File::create(&owned)).await?;
    Ok(Self {
      file: Some(file),
      staging: Vec::with_capacity(WRITE_CHUNK_BYTE),
    })
  }

  async fn write_entry(&mut self, key: &[u8], value: &[u8]) -> Result<(), SortError> {
    encode_record(key, value, &mut self.staging);
    if self.staging.len() >= WRITE_CHUNK_BYTE {
      self.flush_buf().await?;
    }
    Ok(())
  }

  async fn flush_buf(&mut self) -> Result<(), SortError> {
    if self.staging.is_empty() {
      return Ok(());
    }
    let mut file = self
      .file
      .take()
      .ok_or_else(|| SortError::Io(IoError::other("spill writer already closed")))?;
    let mut chunk = mem::take(&mut self.staging);
    let (file_back, mut chunk_back) = offload_blocking(move || {
      file.write_all(&chunk)?;
      chunk.clear();
      Ok((file, chunk))
    })
    .await?;
    self.file = Some(file_back);
    mem::swap(&mut self.staging, &mut chunk_back);
    Ok(())
  }

  async fn close(mut self) -> Result<(), SortError> {
    self.flush_buf().await?;
    if let Some(mut handle) = self.file.take() {
      offload_blocking(move || {
        handle.flush()?;
        drop(handle);
        Ok(())
      })
      .await?;
    }
    Ok(())
  }
}

impl Drop for RunWriter {
  fn drop(&mut self) {
    if let Some(handle) = self.file.take() {
      spawn_detached_blocking(move || drop(handle));
    }
  }
}

/// Asynchronous bounded-memory sorter producing duplicate-checked entries in ascending key order.
pub(super) struct BackfillSorter {
  budget_byte: usize,
  used_byte: usize,
  buf: Vec<SortEntry>,
  spill_dir: Option<SpillDir>,
  run_li: Vec<PathBuf>,
  next_run_id: usize,
}

impl BackfillSorter {
  /// Creates a sorter that buffers up to `budget_byte` before spilling to disk.
  pub(super) fn new(budget_byte: usize) -> Self {
    Self {
      budget_byte: budget_byte.max(1),
      used_byte: 0,
      buf: Vec::new(),
      spill_dir: None,
      run_li: Vec::new(),
      next_run_id: 0,
    }
  }

  /// Appends one key/value pair, spilling a sorted run asynchronously when full.
  pub(super) async fn push(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), SortError> {
    let entry_byte = key.len().saturating_add(value.len()).max(1);
    if !self.buf.is_empty() && self.used_byte.saturating_add(entry_byte) > self.budget_byte {
      self.spill_buf().await?;
    }
    self.used_byte = self.used_byte.saturating_add(entry_byte);
    self.buf.push((key, value));
    if self.used_byte >= self.budget_byte {
      self.spill_buf().await?;
    }
    Ok(())
  }

  async fn spill_buf(&mut self) -> Result<(), SortError> {
    if self.buf.is_empty() {
      return Ok(());
    }
    let batch = mem::take(&mut self.buf);
    self.used_byte = 0;
    let sorted = sort_and_dedup(batch)?;
    let path = self.alloc_run_path().await?;
    if let Some(dir) = self.spill_dir.as_mut() {
      dir.register_run(path.clone());
    }
    write_sorted_run(&path, sorted).await?;
    self.run_li.push(path);
    Ok(())
  }

  async fn alloc_run_path(&mut self) -> Result<PathBuf, SortError> {
    let dir = match self.spill_dir.as_mut() {
      Some(dir) => dir,
      None => {
        let created = SpillDir::create().await?;
        self.spill_dir.insert(created)
      }
    };
    let id = self.next_run_id;
    self.next_run_id += 1;
    Ok(dir.path().join(format!("run-{id:06}.bin")))
  }

  /// Removes any spilled temporary files and directory asynchronously.
  pub(super) async fn cleanup(&mut self) -> Result<(), SortError> {
    self.buf.clear();
    self.used_byte = 0;
    self.run_li.clear();
    match self.spill_dir.as_mut() {
      Some(dir) => dir.cleanup().await,
      None => Ok(()),
    }
  }

  /// Sorts any remaining buffered entries and opens the global merge stream.
  pub(super) async fn finish(mut self) -> Result<SortedEntryStream, SortError> {
    let tail = match sort_and_dedup(mem::take(&mut self.buf)) {
      Ok(tail) => tail,
      Err(err) => {
        let _ = self.cleanup().await;
        return Err(err);
      }
    };
    self.used_byte = 0;
    if self.run_li.is_empty() {
      return Ok(SortedEntryStream::in_memory(tail.into_iter()));
    }
    if !tail.is_empty() {
      let path = match self.alloc_run_path().await {
        Ok(path) => path,
        Err(err) => {
          let _ = self.cleanup().await;
          return Err(err);
        }
      };
      if let Some(dir) = self.spill_dir.as_mut() {
        dir.register_run(path.clone());
      }
      if let Err(err) = write_sorted_run(&path, tail).await {
        let _ = self.cleanup().await;
        return Err(err);
      }
      self.run_li.push(path);
    }
    let mut spill = match self.spill_dir.take() {
      Some(dir) => dir,
      None => return Ok(SortedEntryStream::in_memory(Vec::new().into_iter())),
    };
    let run_li = match merge_runs_if_needed(&mut spill, self.run_li, &mut self.next_run_id).await {
      Ok(run_li) => run_li,
      Err(err) => {
        let _ = spill.cleanup().await;
        return Err(err);
      }
    };
    let reader_li = match open_run_readers(&run_li).await {
      Ok(reader_li) => reader_li,
      Err(err) => {
        let _ = spill.cleanup().await;
        return Err(err);
      }
    };
    SortedEntryStream::from_readers(spill, reader_li).await
  }
}

/// Asynchronous streaming iterator over globally sorted deduplicated index entries.
pub(super) struct SortedEntryStream {
  in_mem: IntoIter<SortEntry>,
  reader_li: Vec<RunReader>,
  spill: Option<SpillDir>,
  tree: Option<RunTree>,
  pending: Option<SortEntry>,
}

impl SortedEntryStream {
  fn in_memory(in_mem: IntoIter<SortEntry>) -> Self {
    Self {
      in_mem,
      reader_li: Vec::new(),
      spill: None,
      tree: None,
      pending: None,
    }
  }

  async fn from_readers(
    mut spill: SpillDir,
    mut reader_li: Vec<RunReader>,
  ) -> Result<Self, SortError> {
    let mut head_li = Vec::with_capacity(reader_li.len());
    for reader in &mut reader_li {
      match reader.next_entry().await {
        Ok(Some(entry)) => head_li.push(Some(entry)),
        Ok(None) => head_li.push(None),
        Err(err) => {
          close_readers(&mut reader_li).await;
          let _ = spill.cleanup().await;
          return Err(err);
        }
      }
    }
    let tree = RunTree::new(head_li, cmp_entry as fn(&SortEntry, &SortEntry) -> Ordering);
    Ok(Self {
      in_mem: Vec::new().into_iter(),
      reader_li,
      spill: Some(spill),
      tree: Some(tree),
      pending: None,
    })
  }

  /// Returns the next entry in ascending key order.
  pub(super) async fn next_entry(&mut self) -> Result<Option<SortEntry>, SortError> {
    let Some(tree) = self.tree.as_mut() else {
      return Ok(self.in_mem.next());
    };
    loop {
      let Some((run_idx, _)) = tree.peek_winner() else {
        return Ok(self.pending.take());
      };
      let next = self.reader_li[run_idx].next_entry().await?;
      let Some((_, candidate)) = tree.replace_winner(next) else {
        return Ok(self.pending.take());
      };
      match self.pending.take() {
        None => self.pending = Some(candidate),
        Some(prev) if prev.0 == candidate.0 => {
          if prev.1 != candidate.1 {
            return Err(SortError::Conflict);
          }
          self.pending = Some(prev);
        }
        Some(prev) => {
          self.pending = Some(candidate);
          return Ok(Some(prev));
        }
      }
    }
  }

  /// Closes any open run readers and removes all temporary spill artifacts.
  pub(super) async fn cleanup(&mut self) -> Result<(), SortError> {
    self.tree = None;
    self.pending = None;
    close_readers(&mut self.reader_li).await;
    match self.spill.as_mut() {
      Some(dir) => dir.cleanup().await,
      None => Ok(()),
    }
  }
}

struct RunReader {
  file: Option<File>,
  buf: Vec<u8>,
  pos: usize,
  eof: bool,
}

impl RunReader {
  async fn open(path: &Path) -> Result<Self, SortError> {
    let owned = path.to_path_buf();
    let file = offload_blocking(move || File::open(&owned)).await?;
    Ok(Self {
      file: Some(file),
      buf: Vec::with_capacity(READ_CHUNK_BYTE),
      pos: 0,
      eof: false,
    })
  }

  fn compact_from(&mut self, rec_start: usize) -> usize {
    if rec_start > 0 {
      let rem = self.buf.len().saturating_sub(rec_start);
      self.buf.copy_within(rec_start.., 0);
      self.buf.truncate(rem);
      self.pos -= rec_start;
    }
    0
  }

  async fn read_more(&mut self) -> Result<bool, SortError> {
    if self.eof {
      return Ok(false);
    }
    let Some(mut handle) = self.file.take() else {
      self.eof = true;
      return Ok(false);
    };
    let mut buf = mem::take(&mut self.buf);
    let old_len = buf.len();
    let (handle_back, buf_back, n) = offload_blocking(move || {
      buf.resize(old_len + READ_CHUNK_BYTE, 0);
      let n = handle.read(&mut buf[old_len..])?;
      buf.truncate(old_len + n);
      let kept = if n == 0 {
        drop(handle);
        None
      } else {
        Some(handle)
      };
      Ok((kept, buf, n))
    })
    .await?;
    self.file = handle_back;
    self.buf = buf_back;
    if n == 0 {
      self.eof = true;
      return Ok(false);
    }
    Ok(true)
  }

  async fn read_varint(&mut self, mut rec_start: usize) -> Result<(u64, usize), SortError> {
    loop {
      let avail = &self.buf[self.pos..];
      let has_term = avail.iter().take(10).any(|&b| b < 0x80) || avail.len() >= 10;
      if has_term || self.eof {
        let (value, used) = decode_var_u64(avail).map_err(|_| corrupt_spill())?;
        self.pos += used;
        return Ok((value, rec_start));
      }
      rec_start = self.compact_from(rec_start);
      if !self.read_more().await? {
        return Err(corrupt_spill());
      }
    }
  }

  async fn ensure_bytes(&mut self, mut rec_start: usize, need: usize) -> Result<usize, SortError> {
    while self.buf.len().saturating_sub(self.pos) < need {
      rec_start = self.compact_from(rec_start);
      if !self.read_more().await? {
        return Err(corrupt_spill());
      }
    }
    Ok(rec_start)
  }

  async fn next_entry(&mut self) -> Result<Option<SortEntry>, SortError> {
    if self.pos == self.buf.len() {
      self.buf.clear();
      self.pos = 0;
      if !self.read_more().await? {
        return Ok(None);
      }
    }
    let rec_start = self.pos;
    let (k_len_u64, rec_start) = self.read_varint(rec_start).await?;
    let (v_len_u64, rec_start) = self.read_varint(rec_start).await?;
    let k_len = usize::try_from(k_len_u64).map_err(|_| corrupt_spill())?;
    let v_len = usize::try_from(v_len_u64).map_err(|_| corrupt_spill())?;
    let tail_len = k_len
      .checked_add(v_len)
      .and_then(|n| n.checked_add(4))
      .ok_or_else(corrupt_spill)?;
    let rec_start = self.ensure_bytes(rec_start, tail_len).await?;
    let payload_end = self.pos + k_len + v_len;
    let computed_crc = crc32c(&self.buf[rec_start..payload_end]);
    let crc_bytes: [u8; 4] = self.buf[payload_end..payload_end + 4]
      .try_into()
      .map_err(|_| corrupt_spill())?;
    if computed_crc != u32::from_le_bytes(crc_bytes) {
      return Err(corrupt_spill());
    }
    let key = self.buf[self.pos..self.pos + k_len].to_vec();
    let val = self.buf[self.pos + k_len..payload_end].to_vec();
    self.pos = payload_end + 4;
    Ok(Some((key, val)))
  }

  async fn close(&mut self) {
    if let Some(handle) = self.file.take() {
      let _ = offload_blocking(move || {
        drop(handle);
        Ok(())
      })
      .await;
    }
  }
}

impl Drop for RunReader {
  fn drop(&mut self) {
    if let Some(handle) = self.file.take() {
      spawn_detached_blocking(move || drop(handle));
    }
  }
}

async fn close_readers(reader_li: &mut Vec<RunReader>) {
  for reader in reader_li.iter_mut() {
    reader.close().await;
  }
  reader_li.clear();
}

async fn open_run_readers(run_li: &[PathBuf]) -> Result<Vec<RunReader>, SortError> {
  let mut readers = Vec::with_capacity(run_li.len());
  for path in run_li {
    match RunReader::open(path).await {
      Ok(reader) => readers.push(reader),
      Err(err) => {
        close_readers(&mut readers).await;
        return Err(err);
      }
    }
  }
  Ok(readers)
}

async fn merge_runs_if_needed(
  spill: &mut SpillDir,
  mut run_li: Vec<PathBuf>,
  next_run_id: &mut usize,
) -> Result<Vec<PathBuf>, SortError> {
  while run_li.len() > MERGE_FAN_IN {
    let mut next_round = Vec::with_capacity(run_li.len().div_ceil(MERGE_FAN_IN));
    let mut drain = run_li.into_iter().peekable();
    while drain.peek().is_some() {
      let mut batch = Vec::with_capacity(MERGE_FAN_IN);
      for _ in 0..MERGE_FAN_IN {
        let Some(path) = drain.next() else {
          break;
        };
        batch.push(path);
      }
      if batch.len() == 1 {
        if let Some(single) = batch.pop() {
          next_round.push(single);
        }
        continue;
      }
      let out_path = spill.path().join(format!("run-{:06}.bin", *next_run_id));
      *next_run_id += 1;
      spill.register_run(out_path.clone());
      merge_batch(&batch, &out_path).await?;
      for old_path in batch {
        spill.forget_run(&old_path);
        fs_remove_file(&old_path).await?;
      }
      next_round.push(out_path);
    }
    run_li = next_round;
  }
  Ok(run_li)
}

async fn merge_batch(batch: &[PathBuf], out_path: &Path) -> Result<(), SortError> {
  let reader_li = open_run_readers(batch).await?;
  let mut stream = SortedEntryStream::from_readers(
    SpillDir {
      path: PathBuf::new(),
      run_paths: Vec::new(),
      cleaned: true,
    },
    reader_li,
  )
  .await?;
  let mut writer = match RunWriter::create(out_path).await {
    Ok(writer) => writer,
    Err(err) => {
      let _ = stream.cleanup().await;
      return Err(err);
    }
  };
  loop {
    match stream.next_entry().await {
      Ok(Some((key, val))) => {
        if let Err(err) = writer.write_entry(&key, &val).await {
          let _ = stream.cleanup().await;
          let _ = writer.close().await;
          return Err(err);
        }
      }
      Ok(None) => break,
      Err(err) => {
        let _ = stream.cleanup().await;
        let _ = writer.close().await;
        return Err(err);
      }
    }
  }
  let clean_res = stream.cleanup().await;
  let close_res = writer.close().await;
  clean_res?;
  close_res
}

async fn write_sorted_run(path: &Path, entries: Vec<SortEntry>) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  offload_blocking(move || {
    let file = File::create(&owned)?;
    let mut writer = BufWriter::new(file);
    let mut scratch = Vec::new();
    for (key, value) in entries {
      scratch.clear();
      encode_record(&key, &value, &mut scratch);
      writer.write_all(&scratch)?;
    }
    writer.flush()?;
    Ok(())
  })
  .await
}

fn cmp_entry(lhs: &SortEntry, rhs: &SortEntry) -> Ordering {
  lhs.0.cmp(&rhs.0)
}

fn sort_and_dedup(mut entries: Vec<SortEntry>) -> Result<Vec<SortEntry>, SortError> {
  entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0));
  let mut out: Vec<SortEntry> = Vec::with_capacity(entries.len());
  for (key, value) in entries {
    match out.last() {
      Some((prev_key, prev_value)) if *prev_key == key => {
        if *prev_value != value {
          return Err(SortError::Conflict);
        }
      }
      _ => out.push((key, value)),
    }
  }
  Ok(out)
}
