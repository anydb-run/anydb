//! Bounded-memory external merge sort for online index backfill entries.
//!
//! Entries are buffered through `ext_sort::RunBuffer` up to a byte budget,
//! sorted by key and spilled to local run files through `hio_exec` blocking
//! offload (`try_spawn_blocking`) so disk syscalls never stall the single-core
//! event loop. Record framing, CRC32C verification, k-way merging, and fan-in
//! batching live in the pure `ext_sort` crate; this module owns the file and
//! directory lifecycle, unique `anydb-backfill-{pid}-...` spill names, and
//! asynchronous cleanup.

use core::{convert::Infallible, mem};
use std::{
  cell::Cell,
  env,
  fs::{self, File as StdFile},
  io::{Error as IoError, ErrorKind, Read, Write},
  path::{Path, PathBuf},
  process,
  vec::IntoIter,
};

pub(super) use ext_sort::SortEntry;
use ext_sort::{
  DecodeStep, DupPolicy, FrameDecoder, KWayMerge, MergeStep, RunBuffer, SortCfg,
  SortError as ExtSortError, encode_record, next_merge_round,
};
use hio_exec::{salt::instance_salt, try_spawn_blocking, try_spawn_local};

thread_local! {
  /// Per-core spill directory sequence, unique within one process and thread.
  static SPILL_SEQ: Cell<u64> = const { Cell::new(0) };
}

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

/// Maps one `IoError`-backed ext_sort failure onto the backfill error space.
fn map_ext_error(err: ExtSortError<IoError>) -> SortError {
  match err {
    ExtSortError::Conflict => SortError::Conflict,
    ExtSortError::CorruptRecord => corrupt_spill(),
    ExtSortError::InvalidCfg(detail) => {
      SortError::Io(IoError::new(ErrorKind::InvalidInput, detail))
    }
    ExtSortError::Backend(err) => SortError::Io(err),
  }
}

/// Maps one infallible-backend ext_sort failure onto the backfill error space.
fn map_core_error(err: ExtSortError<Infallible>) -> SortError {
  map_ext_error(err.map_backend(|never: Infallible| -> IoError { match never {} }))
}

async fn run_blocking_raw<F, R>(f: F) -> Result<R, SortError>
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  let handle = try_spawn_blocking(f).map_err(|err| SortError::Io(IoError::from(err)))?;
  handle.await.map_err(SortError::Io)
}

async fn run_blocking<F, R>(f: F) -> Result<R, SortError>
where
  F: FnOnce() -> Result<R, IoError> + Send + 'static,
  R: Send + 'static,
{
  run_blocking_raw(f).await?.map_err(SortError::from)
}

fn remove_file_sync(path: &Path) -> Result<(), IoError> {
  match fs::remove_file(path) {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
    Err(err) => Err(err),
  }
}

fn remove_dir_sync(path: &Path) -> Result<(), IoError> {
  match fs::remove_dir(path) {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
    Err(err) => Err(err),
  }
}

fn remove_dir_drain_sync(path: &Path) -> Result<(), IoError> {
  if path.as_os_str().is_empty() {
    return Ok(());
  }
  match remove_dir_sync(path) {
    Ok(()) => Ok(()),
    Err(first_err) => {
      if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
          let _ = fs::remove_file(entry.path());
        }
      }
      match remove_dir_sync(path) {
        Ok(()) => Ok(()),
        Err(_) => Err(first_err),
      }
    }
  }
}

fn cleanup_spill_sync(path: &Path, run_paths: &[PathBuf]) -> Result<(), IoError> {
  let mut first_err = None;
  for run_path in run_paths {
    if let Err(err) = remove_file_sync(run_path)
      && first_err.is_none()
    {
      first_err = Some(err);
    }
  }
  if let Err(err) = remove_dir_drain_sync(path)
    && first_err.is_none()
  {
    first_err = Some(err);
  }
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

async fn fs_create_dir(path: &Path) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  run_blocking(move || fs::create_dir(&owned)).await
}

async fn fs_remove_file(path: &Path) -> Result<(), SortError> {
  let owned = path.to_path_buf();
  run_blocking(move || remove_file_sync(&owned)).await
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
    for _ in 0..32 {
      let seq = SPILL_SEQ.with(|cell| {
        let next = cell.get().wrapping_add(1);
        cell.set(next);
        next
      });
      let dir = base.join(format!(
        "anydb-backfill-{}-{:x}",
        process::id(),
        instance_salt(seq)
      ));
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
    let path = self.path.clone();
    let paths = mem::take(&mut self.run_paths);
    let res = run_blocking(move || cleanup_spill_sync(&path, &paths)).await;
    self.cleaned = true;
    res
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
    if let Ok(handle) = try_spawn_local(async move {
      let _ = run_blocking(move || cleanup_spill_sync(&path, &run_paths)).await;
    }) {
      handle.detach();
    }
  }
}

/// Buffered writer staging entries before dispatching asynchronous writes.
struct RunWriter {
  file: Option<StdFile>,
  staging: Vec<u8>,
  chunk_byte: usize,
}

impl RunWriter {
  async fn create(path: &Path, chunk_byte: usize) -> Result<Self, SortError> {
    let owned = path.to_path_buf();
    let file = run_blocking(move || StdFile::create(&owned)).await?;
    let chunk_byte = chunk_byte.max(1);
    Ok(Self {
      file: Some(file),
      staging: Vec::with_capacity(chunk_byte),
      chunk_byte,
    })
  }

  async fn write_entry(&mut self, key: &[u8], value: &[u8]) -> Result<(), SortError> {
    encode_record(key, value, &mut self.staging);
    if self.staging.len() >= self.chunk_byte {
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
    let chunk = mem::take(&mut self.staging);
    let (res, file, mut chunk_back) = run_blocking_raw(move || {
      let res = file.write_all(&chunk);
      (res, file, chunk)
    })
    .await?;
    self.file = Some(file);
    chunk_back.clear();
    self.staging = chunk_back;
    res?;
    Ok(())
  }

  async fn close(mut self) -> Result<(), SortError> {
    self.flush_buf().await?;
    if let Some(file) = self.file.take() {
      run_blocking(move || file.sync_data()).await?;
    }
    Ok(())
  }
}

/// Asynchronous bounded-memory sorter producing duplicate-checked entries in ascending key order.
pub(super) struct BackfillSorter {
  cfg: SortCfg,
  buf: RunBuffer,
  spill_dir: Option<SpillDir>,
  run_li: Vec<PathBuf>,
  next_run_id: usize,
}

impl BackfillSorter {
  /// Creates a sorter that buffers up to `budget_byte` before spilling to disk.
  pub(super) fn new(budget_byte: usize) -> Self {
    let cfg = SortCfg::with_budget(budget_byte.max(1));
    let buf = RunBuffer::new(cfg.budget_byte, DupPolicy::RejectConflict);
    Self {
      cfg,
      buf,
      spill_dir: None,
      run_li: Vec::new(),
      next_run_id: 0,
    }
  }

  /// Appends one key/value pair, spilling a sorted run asynchronously when full.
  pub(super) async fn push(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), SortError> {
    if !self.buf.push_fits(&key, &value) {
      self.spill_buf().await?;
    }
    self.buf.push(key, value);
    if self.buf.is_over_budget() {
      self.spill_buf().await?;
    }
    Ok(())
  }

  async fn spill_buf(&mut self) -> Result<(), SortError> {
    if self.buf.is_empty() {
      return Ok(());
    }
    let sorted = self.buf.drain_sorted().map_err(map_core_error)?;
    let path = self.alloc_run_path().await?;
    if let Some(dir) = self.spill_dir.as_mut() {
      dir.register_run(path.clone());
    }
    write_sorted_run(&path, sorted, &self.cfg).await?;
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
    self.run_li.clear();
    match self.spill_dir.as_mut() {
      Some(dir) => dir.cleanup().await,
      None => Ok(()),
    }
  }

  /// Sorts any remaining buffered entries and opens the global merge stream.
  pub(super) async fn finish(mut self) -> Result<SortedEntryStream, SortError> {
    let tail = match self.buf.drain_sorted().map_err(map_core_error) {
      Ok(tail) => tail,
      Err(err) => {
        let _ = self.cleanup().await;
        return Err(err);
      }
    };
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
      if let Err(err) = write_sorted_run(&path, tail, &self.cfg).await {
        let _ = self.cleanup().await;
        return Err(err);
      }
      self.run_li.push(path);
    }
    let mut spill = match self.spill_dir.take() {
      Some(dir) => dir,
      None => return Ok(SortedEntryStream::in_memory(Vec::new().into_iter())),
    };
    let run_li =
      match merge_runs_if_needed(&mut spill, self.run_li, &mut self.next_run_id, &self.cfg).await {
        Ok(run_li) => run_li,
        Err(err) => {
          let _ = spill.cleanup().await;
          return Err(err);
        }
      };
    let reader_li = match open_run_readers(&run_li, &self.cfg).await {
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
  merge: Option<KWayMerge>,
}

impl SortedEntryStream {
  fn in_memory(in_mem: IntoIter<SortEntry>) -> Self {
    Self {
      in_mem,
      reader_li: Vec::new(),
      spill: None,
      merge: None,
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
    let merge = KWayMerge::from_heads(head_li, DupPolicy::RejectConflict);
    Ok(Self {
      in_mem: Vec::new().into_iter(),
      reader_li,
      spill: Some(spill),
      merge: Some(merge),
    })
  }

  /// Returns the next entry in ascending key order.
  pub(super) async fn next_entry(&mut self) -> Result<Option<SortEntry>, SortError> {
    let Some(merge) = self.merge.as_mut() else {
      return Ok(self.in_mem.next());
    };
    loop {
      match merge.poll_next().map_err(map_core_error)? {
        MergeStep::Entry(entry) => return Ok(Some(entry)),
        MergeStep::Done => return Ok(None),
        MergeStep::NeedInput(run_idx) => {
          let next = match self.reader_li.get_mut(run_idx) {
            Some(reader) => reader.next_entry().await?,
            None => return Err(corrupt_spill()),
          };
          merge.supply(run_idx, next).map_err(map_core_error)?;
        }
      }
    }
  }

  /// Closes any open run readers and removes all temporary spill artifacts.
  pub(super) async fn cleanup(&mut self) -> Result<(), SortError> {
    self.merge = None;
    close_readers(&mut self.reader_li).await;
    match self.spill.as_mut() {
      Some(dir) => dir.cleanup().await,
      None => Ok(()),
    }
  }
}

struct RunReader {
  file: Option<StdFile>,
  chunk: Vec<u8>,
  chunk_byte: usize,
  decoder: FrameDecoder,
}

impl RunReader {
  async fn open(path: &Path, chunk_byte: usize) -> Result<Self, SortError> {
    let chunk_byte = chunk_byte.max(1);
    let owned = path.to_path_buf();
    let file = run_blocking(move || StdFile::open(&owned)).await?;
    Ok(Self {
      file: Some(file),
      chunk: Vec::with_capacity(chunk_byte),
      chunk_byte,
      decoder: FrameDecoder::with_capacity(chunk_byte),
    })
  }

  async fn read_more(&mut self) -> Result<bool, SortError> {
    let Some(mut handle) = self.file.take() else {
      return Ok(false);
    };
    let mut chunk = mem::take(&mut self.chunk);
    if chunk.capacity() < self.chunk_byte {
      chunk.reserve(self.chunk_byte.saturating_sub(chunk.len()));
    }
    chunk.resize(self.chunk_byte, 0);
    let (res, handle, chunk_back) = run_blocking_raw(move || {
      let res = handle.read(&mut chunk);
      (res, handle, chunk)
    })
    .await?;
    self.chunk = chunk_back;
    let n = match res {
      Ok(n) => n,
      Err(err) => {
        self.file = Some(handle);
        return Err(SortError::from(err));
      }
    };
    if n == 0 {
      let _ = run_blocking_raw(move || drop(handle)).await;
      return Ok(false);
    }
    self.file = Some(handle);
    let Some(data) = self.chunk.get(..n) else {
      return Err(corrupt_spill());
    };
    self.decoder.feed(data);
    Ok(true)
  }

  async fn next_entry(&mut self) -> Result<Option<SortEntry>, SortError> {
    loop {
      match self.decoder.next_record().map_err(map_core_error)? {
        DecodeStep::Record(entry) => return Ok(Some(entry)),
        DecodeStep::End => return Ok(None),
        DecodeStep::NeedMore => {
          if !self.read_more().await? {
            self.decoder.mark_eof();
          }
        }
      }
    }
  }

  async fn close(&mut self) {
    if let Some(handle) = self.file.take() {
      let _ = run_blocking_raw(move || drop(handle)).await;
    }
  }
}

async fn close_readers(reader_li: &mut Vec<RunReader>) {
  for reader in reader_li.iter_mut() {
    reader.close().await;
  }
  reader_li.clear();
}

async fn open_run_readers(run_li: &[PathBuf], cfg: &SortCfg) -> Result<Vec<RunReader>, SortError> {
  let mut readers = Vec::with_capacity(run_li.len());
  for path in run_li {
    match RunReader::open(path, cfg.read_chunk_byte).await {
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
  cfg: &SortCfg,
) -> Result<Vec<PathBuf>, SortError> {
  while run_li.len() > cfg.merge_fan_in {
    let batches = next_merge_round(run_li, cfg.merge_fan_in);
    let mut next_round = Vec::with_capacity(batches.len());
    for batch in batches {
      if batch.len() == 1 {
        if let Some(single) = batch.into_iter().next() {
          next_round.push(single);
        }
        continue;
      }
      let out_path = spill.path().join(format!("run-{:06}.bin", *next_run_id));
      *next_run_id += 1;
      spill.register_run(out_path.clone());
      merge_batch(&batch, &out_path, cfg).await?;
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

async fn merge_batch(batch: &[PathBuf], out_path: &Path, cfg: &SortCfg) -> Result<(), SortError> {
  let reader_li = open_run_readers(batch, cfg).await?;
  let mut stream = SortedEntryStream::from_readers(
    SpillDir {
      path: PathBuf::new(),
      run_paths: Vec::new(),
      cleaned: true,
    },
    reader_li,
  )
  .await?;
  let mut writer = match RunWriter::create(out_path, cfg.write_chunk_byte).await {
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

async fn write_sorted_run(
  path: &Path,
  entries: Vec<SortEntry>,
  cfg: &SortCfg,
) -> Result<(), SortError> {
  let mut writer = RunWriter::create(path, cfg.write_chunk_byte).await?;
  for (key, value) in entries {
    writer.write_entry(&key, &value).await?;
  }
  writer.close().await
}
