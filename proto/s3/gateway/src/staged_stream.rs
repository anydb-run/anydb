//! Bounded in-memory and spill-file chunk queue decoupling `ObjStore::range_read` from
//! `ObjStreamStore::put_stream` so backends holding single-writer catalog gates never deadlock.

use std::{
  collections::VecDeque,
  env::temp_dir,
  fs::{File, OpenOptions, remove_file},
  io::{ErrorKind, IoSlice, Read, Seek, SeekFrom, Write},
  mem,
  path::PathBuf,
  process,
};

use anydb_base::crypto::random_fill;
use anydb_spi_obj::DEFAULT_CHUNK_BYTE;

use crate::error::{S3ErrCode, S3Error, S3Result};

const STAGED_MEM_LIMIT_BYTE: usize = 8 * 1024 * 1024;

struct SpillFile {
  file: File,
  path: Option<PathBuf>,
  total_bytes: u64,
  read_off: u64,
  rewound: bool,
}

impl Drop for SpillFile {
  fn drop(&mut self) {
    if let Some(path) = self.path.take()
      && let Err(err) = remove_file(&path)
    {
      log::warn!(
        "failed removing staged stream temp file {}: {err}",
        path.display()
      );
    }
  }
}

fn write_all_vectored(file: &mut File, mut slices: &mut [IoSlice<'_>]) -> S3Result<()> {
  while !slices.is_empty() {
    while let Some(first) = slices.first() {
      if first.is_empty() {
        slices = &mut slices[1..];
      } else {
        break;
      }
    }
    if slices.is_empty() {
      break;
    }
    match file.write_vectored(slices) {
      Ok(0) => {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "short write spilling staged stream to temp file",
        ));
      }
      Ok(mut written) => {
        while let Some(first) = slices.first_mut() {
          let len = first.len();
          if written >= len {
            written -= len;
            slices = &mut slices[1..];
          } else {
            IoSlice::advance_slices(&mut slices, written);
            break;
          }
        }
      }
      Err(err) if err.kind() == ErrorKind::Interrupted => continue,
      Err(err) => {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          format!("failed spilling staged stream to temp file: {err}"),
        ));
      }
    }
  }
  Ok(())
}

/// Bounded chunk buffer that holds up to `8 MiB` in memory and spills larger streams to a temp file.
///
/// Adjacent small chunks are coalesced into `DEFAULT_CHUNK_BYTE` blocks so downstream
/// `ObjStreamStore::put_stream` writes and spill I/O operate on full 256 KiB chunks.
pub(crate) struct StagedChunkStream {
  mem_chunk_li: VecDeque<Vec<u8>>,
  tail: Vec<u8>,
  mem_bytes: usize,
  spill: Option<SpillFile>,
}

impl StagedChunkStream {
  pub(crate) fn new() -> Self {
    Self {
      mem_chunk_li: VecDeque::new(),
      tail: Vec::new(),
      mem_bytes: 0,
      spill: None,
    }
  }

  fn open_spill(&mut self) -> S3Result<&mut SpillFile> {
    if self.spill.is_some() {
      return self
        .spill
        .as_mut()
        .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing staged spill handle"));
    }
    let dir = temp_dir();
    let mut opened = None;
    for _ in 0..16_usize {
      let mut rnd = [0_u8; 8];
      random_fill(&mut rnd).map_err(|err| {
        S3Error::new(
          S3ErrCode::InternalError,
          format!("failed generating staged temp file entropy: {err}"),
        )
      })?;
      let name = format!(
        "anydb-s3-stage-{}-{:016x}.tmp",
        process::id(),
        u64::from_le_bytes(rnd)
      );
      let path = dir.join(name);
      match OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
      {
        Ok(file) => {
          // Unlink immediately on Unix so crashes never leak temporary staging files.
          let retained = if remove_file(&path).is_ok() {
            None
          } else {
            Some(path)
          };
          opened = Some((file, retained));
          break;
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
        Err(err) => {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            format!("failed creating staged multipart temp file: {err}"),
          ));
        }
      }
    }
    let (mut file, path) = opened.ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "exhausted retries creating staged multipart temp file",
      )
    })?;
    let mut total_bytes = 0_u64;
    if !self.mem_chunk_li.is_empty() {
      let (front, back) = self.mem_chunk_li.as_slices();
      let mut io_slices = Vec::with_capacity(front.len() + back.len());
      for buf in front.iter().chain(back.iter()) {
        total_bytes = total_bytes.saturating_add(buf.len() as u64);
        io_slices.push(IoSlice::new(buf));
      }
      write_all_vectored(&mut file, &mut io_slices)?;
      self.mem_chunk_li.clear();
    }
    // Keep `self.tail` buffered up to `DEFAULT_CHUNK_BYTE` to batch small trailing writes.
    self.mem_bytes = self.tail.len();
    self.spill = Some(SpillFile {
      file,
      path,
      total_bytes,
      read_off: 0,
      rewound: false,
    });
    self
      .spill
      .as_mut()
      .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing staged spill handle"))
  }

  fn spill_write_slice(&mut self, data: &[u8]) -> S3Result<()> {
    let spill = self.open_spill()?;
    spill.file.write_all(data).map_err(|err| {
      S3Error::new(
        S3ErrCode::InternalError,
        format!("failed writing spilled stream chunk: {err}"),
      )
    })?;
    spill.total_bytes = spill.total_bytes.saturating_add(data.len() as u64);
    Ok(())
  }

  fn spill_flush_tail_and_slice(&mut self, data: &[u8]) -> S3Result<()> {
    let tail = mem::take(&mut self.tail);
    let spill = self.open_spill()?;
    let total = tail.len().saturating_add(data.len()) as u64;
    let mut slices = [IoSlice::new(&tail), IoSlice::new(data)];
    write_all_vectored(&mut spill.file, &mut slices)?;
    spill.total_bytes = spill.total_bytes.saturating_add(total);
    self.mem_bytes = 0;
    Ok(())
  }

  /// Appends one chunk (`<= DEFAULT_CHUNK_BYTE`), coalescing small fragments and spilling to disk once memory exceeds `8 MiB`.
  pub(crate) fn push_chunk(&mut self, chunk: Vec<u8>) -> S3Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    if chunk.len() > DEFAULT_CHUNK_BYTE {
      return self.push_slice(&chunk);
    }
    if self.spill.is_some() {
      return self.push_chunk_spilled(chunk);
    }
    let next_mem = self.mem_bytes.saturating_add(chunk.len());
    if next_mem > STAGED_MEM_LIMIT_BYTE {
      self.open_spill()?;
      return self.push_chunk_spilled(chunk);
    }
    self.mem_bytes = next_mem;
    if self.tail.is_empty() {
      if chunk.len() == DEFAULT_CHUNK_BYTE {
        self.mem_chunk_li.push_back(chunk);
      } else {
        self.tail = chunk;
      }
      return Ok(());
    }
    let combined = self.tail.len().saturating_add(chunk.len());
    if combined < DEFAULT_CHUNK_BYTE {
      if self.tail.capacity() < DEFAULT_CHUNK_BYTE {
        self
          .tail
          .reserve(DEFAULT_CHUNK_BYTE.saturating_sub(self.tail.len()));
      }
      self.tail.extend_from_slice(&chunk);
      return Ok(());
    }
    let take = DEFAULT_CHUNK_BYTE - self.tail.len();
    if self.tail.capacity() < DEFAULT_CHUNK_BYTE {
      self.tail.reserve(take);
    }
    self.tail.extend_from_slice(&chunk[..take]);
    let full = mem::take(&mut self.tail);
    self.mem_chunk_li.push_back(full);
    if take < chunk.len() {
      self.tail.extend_from_slice(&chunk[take..]);
    }
    Ok(())
  }

  fn push_chunk_spilled(&mut self, chunk: Vec<u8>) -> S3Result<()> {
    if self.tail.is_empty() && chunk.len() >= DEFAULT_CHUNK_BYTE {
      return self.spill_write_slice(&chunk);
    }
    let combined = self.tail.len().saturating_add(chunk.len());
    if combined < DEFAULT_CHUNK_BYTE {
      if self.tail.is_empty() {
        self.tail = chunk;
      } else {
        if self.tail.capacity() < DEFAULT_CHUNK_BYTE {
          self
            .tail
            .reserve(DEFAULT_CHUNK_BYTE.saturating_sub(self.tail.len()));
        }
        self.tail.extend_from_slice(&chunk);
      }
      self.mem_bytes = self.tail.len();
      return Ok(());
    }
    if combined == DEFAULT_CHUNK_BYTE {
      return self.spill_flush_tail_and_slice(&chunk);
    }
    let take = DEFAULT_CHUNK_BYTE - self.tail.len();
    self.spill_flush_tail_and_slice(&chunk[..take])?;
    if take < chunk.len() {
      self.tail.extend_from_slice(&chunk[take..]);
      self.mem_bytes = self.tail.len();
    }
    Ok(())
  }

  /// Appends an arbitrary-length slice coalesced into `DEFAULT_CHUNK_BYTE` chunks.
  pub(crate) fn push_slice(&mut self, mut data: &[u8]) -> S3Result<()> {
    while !data.is_empty() {
      if self.spill.is_some() {
        if self.tail.is_empty() && data.len() >= DEFAULT_CHUNK_BYTE {
          let full_len = (data.len() / DEFAULT_CHUNK_BYTE) * DEFAULT_CHUNK_BYTE;
          self.spill_write_slice(&data[..full_len])?;
          data = &data[full_len..];
          continue;
        }
        let room = DEFAULT_CHUNK_BYTE - self.tail.len();
        if data.len() >= room {
          self.spill_flush_tail_and_slice(&data[..room])?;
          data = &data[room..];
        } else {
          if self.tail.capacity() < DEFAULT_CHUNK_BYTE {
            self.tail.reserve(room);
          }
          self.tail.extend_from_slice(data);
          self.mem_bytes = self.tail.len();
          break;
        }
        continue;
      }

      let room = DEFAULT_CHUNK_BYTE - self.tail.len();
      let take = data.len().min(room);
      if self.mem_bytes.saturating_add(take) > STAGED_MEM_LIMIT_BYTE {
        self.open_spill()?;
        continue;
      }
      self.mem_bytes = self.mem_bytes.saturating_add(take);
      if self.tail.is_empty() && take == DEFAULT_CHUNK_BYTE {
        self.mem_chunk_li.push_back(data[..take].to_vec());
      } else {
        if self.tail.capacity() < DEFAULT_CHUNK_BYTE {
          self.tail.reserve(room);
        }
        self.tail.extend_from_slice(&data[..take]);
        if self.tail.len() == DEFAULT_CHUNK_BYTE {
          let full = mem::take(&mut self.tail);
          self.mem_chunk_li.push_back(full);
        }
      }
      data = &data[take..];
    }
    Ok(())
  }

  /// Returns the next `<= DEFAULT_CHUNK_BYTE` chunk or `None` at EOF.
  pub(crate) fn next_chunk(&mut self) -> S3Result<Option<Vec<u8>>> {
    if self.spill.is_some() {
      if !self.tail.is_empty() {
        let tail = mem::take(&mut self.tail);
        self.mem_bytes = 0;
        self.spill_write_slice(&tail)?;
      }
      let Some(spill) = self.spill.as_mut() else {
        return Ok(None);
      };
      if !spill.rewound {
        spill.file.seek(SeekFrom::Start(0)).map_err(|err| {
          S3Error::new(
            S3ErrCode::InternalError,
            format!("failed rewinding staged stream temp file: {err}"),
          )
        })?;
        spill.rewound = true;
      }
      if spill.read_off >= spill.total_bytes {
        return Ok(None);
      }
      let rem = (spill.total_bytes - spill.read_off).min(DEFAULT_CHUNK_BYTE as u64);
      let take = usize::try_from(rem)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "staged read length overflow"))?;
      let mut buf = vec![0_u8; take];
      spill.file.read_exact(&mut buf).map_err(|err| {
        S3Error::new(
          S3ErrCode::InternalError,
          format!("failed reading staged stream temp file: {err}"),
        )
      })?;
      spill.read_off = spill.read_off.saturating_add(take as u64);
      return Ok(Some(buf));
    }
    if let Some(chunk) = self.mem_chunk_li.pop_front() {
      self.mem_bytes = self.mem_bytes.saturating_sub(chunk.len());
      return Ok(Some(chunk));
    }
    if !self.tail.is_empty() {
      let chunk = mem::take(&mut self.tail);
      self.mem_bytes = self.mem_bytes.saturating_sub(chunk.len());
      return Ok(Some(chunk));
    }
    Ok(None)
  }
}
