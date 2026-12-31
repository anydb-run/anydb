//! Bounded in-memory and spill-file chunk queue decoupling `ObjStore::range_read` from
//! `ObjStreamStore::put_stream` so backends holding single-writer catalog gates never deadlock.

use std::{
  collections::VecDeque,
  env::temp_dir,
  fs::{File, OpenOptions, remove_file},
  io::{ErrorKind, Read, Seek, SeekFrom, Write},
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
    if let Some(path) = self.path.take() {
      let _ = remove_file(path);
    }
  }
}

/// Bounded chunk buffer that holds up to `8 MiB` in memory and spills larger streams to a temp file.
pub(crate) struct StagedChunkStream {
  mem_chunk_li: VecDeque<Vec<u8>>,
  mem_bytes: usize,
  spill: Option<SpillFile>,
}

impl StagedChunkStream {
  pub(crate) fn new() -> Self {
    Self {
      mem_chunk_li: VecDeque::new(),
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
      let _ = random_fill(&mut rnd);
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
    while let Some(buf) = self.mem_chunk_li.pop_front() {
      file.write_all(&buf).map_err(|err| {
        S3Error::new(
          S3ErrCode::InternalError,
          format!("failed spilling staged stream to temp file: {err}"),
        )
      })?;
      total_bytes = total_bytes.saturating_add(buf.len() as u64);
    }
    self.mem_bytes = 0;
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

  /// Appends one chunk (`<= DEFAULT_CHUNK_BYTE`), spilling to disk once memory exceeds `8 MiB`.
  pub(crate) fn push_chunk(&mut self, chunk: Vec<u8>) -> S3Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    if let Some(spill) = self.spill.as_mut() {
      spill.file.write_all(&chunk).map_err(|err| {
        S3Error::new(
          S3ErrCode::InternalError,
          format!("failed writing staged stream chunk: {err}"),
        )
      })?;
      spill.total_bytes = spill.total_bytes.saturating_add(chunk.len() as u64);
      return Ok(());
    }
    let next_mem = self.mem_bytes.saturating_add(chunk.len());
    if next_mem <= STAGED_MEM_LIMIT_BYTE {
      self.mem_bytes = next_mem;
      self.mem_chunk_li.push_back(chunk);
      return Ok(());
    }
    let spill = self.open_spill()?;
    spill.file.write_all(&chunk).map_err(|err| {
      S3Error::new(
        S3ErrCode::InternalError,
        format!("failed writing spilled stream chunk: {err}"),
      )
    })?;
    spill.total_bytes = spill.total_bytes.saturating_add(chunk.len() as u64);
    Ok(())
  }

  /// Appends an arbitrary-length slice split into `<= DEFAULT_CHUNK_BYTE` chunks.
  pub(crate) fn push_slice(&mut self, data: &[u8]) -> S3Result<()> {
    for part in data.chunks(DEFAULT_CHUNK_BYTE) {
      self.push_chunk(part.to_vec())?;
    }
    Ok(())
  }

  /// Returns the next `<= DEFAULT_CHUNK_BYTE` chunk or `None` at EOF.
  pub(crate) fn next_chunk(&mut self) -> S3Result<Option<Vec<u8>>> {
    if let Some(spill) = self.spill.as_mut() {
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
    Ok(None)
  }
}
