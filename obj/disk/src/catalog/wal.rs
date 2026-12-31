//! Resident-handle CRC32C-framed commit WAL (`catalog.wal`) with streaming aligned recovery.

mod tail;
mod witness;

use core::mem::size_of;
use std::{
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::crc32c;
use hio_fs::{OpenOpt, sync_dir};
use hio_trait::ErrorKind as HioErrorKind;
pub(crate) use tail::{WalTailReader, read_wal_tail_streaming};
pub use witness::{WitnessFile, WitnessFs, WitnessIoFuture, swap_witness_fs};
use witness::{
  active_witness_fs, encode_witness, load_catalog_witness, open_existing_witness, sync_wal_file,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32},
};

use crate::{
  HioFile as File,
  catalog::{CommitRecord, format::encode_header_crc_frame},
  cfg::SyncPolicy,
  nocow::try_set_nocow,
};

/// Magic prefix identifying a unified catalog WAL frame.
const WAL_MAGIC: [u8; 4] = *b"CWAL";
/// WAL frame format version byte (v4 uses a 16-byte header with independent header CRC32C).
const WAL_VERSION: u8 = 4;
/// Reserved flags byte.
const WAL_FLAGS: u8 = 0;
/// Byte span at the start of [`WalFrameHeader`] covered by `hdr_crc32c`.
const WAL_HDR_CRC_COVER: usize = 12;
/// Fixed header byte length (`16` bytes).
const WAL_HEAD_LEN: usize = size_of::<WalFrameHeader>();
/// Trailing payload CRC32C byte length (`4` bytes).
const WAL_TAIL_CRC_LEN: usize = size_of::<U32>();
/// Upper bound rejecting corrupt oversized frame lengths before allocation.
const MAX_WAL_FRAME: usize = 16 * 1024 * 1024;
/// Aligned streaming recovery window size (64 KiB).
const WAL_STREAM_WINDOW: usize = 64 * 1024;
/// Extent reservation step for `catalog.wal` via `FALLOC_FL_KEEP_SIZE` (4 MiB).
const WAL_PREALLOC_STEP: u64 = 4 * 1024 * 1024;

/// Fixed 16-byte zero-copy header prefixing every `catalog.wal` frame.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct WalFrameHeader {
  magic: [u8; 4],
  version: u8,
  flags: u8,
  reserved: U16,
  len: U32,
  hdr_crc32c: U32,
}

const _: [(); 1] = [(); (size_of::<WalFrameHeader>() == 16) as usize];

#[inline]
fn corrupt(expected: u32, actual: u32) -> ObjErr {
  ObjErr::Corrupt { expected, actual }
}

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

async fn close_err(file: File, err: ObjErr) -> ObjErr {
  let _ = file.close().await;
  err
}

#[inline]
fn header_checksum(hdr: &WalFrameHeader) -> u32 {
  crc32c(&hdr.as_bytes()[..WAL_HDR_CRC_COVER])
}

/// Encodes one [`CommitRecord`] into a 16-byte header-protected WAL frame.
pub(crate) fn encode_wal_frame(rec: &CommitRecord) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(rec);
  if payload.len() > MAX_WAL_FRAME {
    return Err(ObjErr::PayloadTooLarge {
      limit: MAX_WAL_FRAME,
      actual: payload.len(),
    });
  }
  let mut hdr = WalFrameHeader {
    magic: WAL_MAGIC,
    version: WAL_VERSION,
    flags: WAL_FLAGS,
    reserved: U16::new(0),
    len: U32::new(payload.len() as u32),
    hdr_crc32c: U32::new(0),
  };
  hdr.hdr_crc32c = U32::new(header_checksum(&hdr));
  Ok(encode_header_crc_frame(hdr.as_bytes(), &payload))
}

/// Resident async write handle for `catalog.wal` eliminating per-write `open`/`close` churn.
pub(crate) struct WalWriter {
  path: PathBuf,
  catalog_dir: PathBuf,
  witness_paths: [PathBuf; 2],
  file: Option<File>,
  alloc_end: u64,
  dir_synced: bool,
  witness_files: [Option<File>; 2],
  witness_dir_synced: [bool; 2],
  /// Set once a witness publication may have reached the disk with an unknown outcome.
  /// Only a confirmed successful witness write clears it; [`Self::reset`] never does.
  witness_uncertain: bool,
}

impl WalWriter {
  pub(crate) fn new(path: PathBuf) -> Self {
    let catalog_dir = path.parent().map_or_else(PathBuf::new, Path::to_path_buf);
    let witness_paths = [0, 1].map(|slot| catalog_dir.join(format!("catalog.wit.{slot}")));
    Self {
      path,
      catalog_dir,
      witness_paths,
      file: None,
      alloc_end: 0,
      dir_synced: false,
      witness_files: [None, None],
      witness_dir_synced: [false, false],
      witness_uncertain: false,
    }
  }

  /// Drops cached handles; an uncertain witness stays flagged until a witness write succeeds.
  pub(crate) fn reset(&mut self) {
    self.file = None;
    self.alloc_end = 0;
    self.dir_synced = false;
    self.witness_files = [None, None];
    self.witness_dir_synced = [false, false];
  }

  async fn ensure_file(&mut self, sync_policy: SyncPolicy) -> ObjResult<&File> {
    if self.file.is_none() {
      let f = OpenOpt::new(hio::current_driver())
        .create(true)
        .write(true)
        .open(&self.path)
        .await
        .map_err(map_io)?;
      let stat = match f.stat().await {
        Ok(st) => st,
        Err(err) => {
          let _ = f.close().await;
          return Err(map_io(err));
        }
      };
      if stat.size == 0 {
        try_set_nocow(&f);
      }
      if sync_policy != SyncPolicy::Buffered && !self.dir_synced {
        if let Err(err) = sync_dir(&*hio::current_driver(), &self.catalog_dir).await {
          let _ = f.close().await;
          return Err(map_io(err));
        }
        self.dir_synced = true;
      }
      self.alloc_end = stat.size;
      self.file = Some(f);
    }
    self
      .file
      .as_ref()
      .ok_or_else(|| ObjErr::Backend("wal writer handle missing".into()))
  }

  async fn ensure_preallocated(
    &mut self,
    needed_end: u64,
    sync_policy: SyncPolicy,
  ) -> ObjResult<()> {
    self.ensure_file(sync_policy).await?;
    if needed_end <= self.alloc_end {
      return Ok(());
    }
    let target = needed_end.next_multiple_of(WAL_PREALLOC_STEP);
    let add_len = target.saturating_sub(self.alloc_end);
    if add_len == 0 {
      return Ok(());
    }
    let Some(file) = self.file.as_ref() else {
      return Err(ObjErr::Backend("wal writer handle missing".into()));
    };
    match file.allocate(self.alloc_end, add_len).await {
      Ok(()) => {
        self.alloc_end = target;
      }
      Err(err)
        if matches!(
          err.kind(),
          HioErrorKind::Unsupported | HioErrorKind::InvalidInput
        ) =>
      {
        self.alloc_end = needed_end;
      }
      Err(err) => {
        self.file = None;
        self.alloc_end = 0;
        self.dir_synced = false;
        return Err(map_io(err));
      }
    }
    Ok(())
  }

  pub(crate) async fn append_record_deferred(
    &mut self,
    cur_len: u64,
    rec: &CommitRecord,
    sync_policy: SyncPolicy,
  ) -> ObjResult<u64> {
    let frame = encode_wal_frame(rec)?;
    let add_len = frame.len() as u64;
    let needed_end = cur_len.saturating_add(add_len);
    self.ensure_preallocated(needed_end, sync_policy).await?;
    let file = self.ensure_file(sync_policy).await?;
    if let Err(err) = file.write_all_at(frame, cur_len).await.0 {
      self.file = None;
      self.alloc_end = 0;
      self.dir_synced = false;
      return Err(map_io(err));
    }
    Ok(needed_end)
  }

  pub(crate) async fn append_bytes_and_sync(
    &mut self,
    cur_len: u64,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> ObjResult<u64> {
    let add_len = bytes.len() as u64;
    let needed_end = cur_len.saturating_add(add_len);
    self.ensure_preallocated(needed_end, sync_policy).await?;
    let file = self.ensure_file(sync_policy).await?;
    if let Err(err) = file.write_all_at(bytes, cur_len).await.0 {
      self.file = None;
      self.alloc_end = 0;
      self.dir_synced = false;
      return Err(map_io(err));
    }
    self.sync_file(sync_policy).await?;
    Ok(needed_end)
  }

  pub(crate) async fn sync_file(&mut self, sync_policy: SyncPolicy) -> ObjResult<()> {
    if sync_policy == SyncPolicy::Buffered {
      return Ok(());
    }
    let Some(file) = self.file.as_ref() else {
      return Err(ObjErr::Backend("wal writer handle missing".into()));
    };
    if let Err(err) = sync_wal_file(file, sync_policy).await {
      self.file = None;
      self.alloc_end = 0;
      self.dir_synced = false;
      return Err(err);
    }
    Ok(())
  }

  pub(crate) async fn append_record(
    &mut self,
    cur_len: u64,
    rec: &CommitRecord,
    sync_policy: SyncPolicy,
  ) -> ObjResult<u64> {
    let frame = encode_wal_frame(rec)?;
    self
      .append_bytes_and_sync(cur_len, frame, sync_policy)
      .await
  }

  /// Truncates the WAL without witness reconciliation.
  ///
  /// Only for mount/recovery paths whose target length is already bounded by the authoritative
  /// on-disk witness and that run before any runtime witness publication. Runtime rollback must
  /// use [`Self::reconcile_witness_then_truncate`].
  pub(crate) async fn truncate_init_only(
    &mut self,
    new_len: u64,
    sync_policy: SyncPolicy,
  ) -> ObjResult<()> {
    self.truncate_wal(new_len, sync_policy).await
  }

  async fn truncate_wal(&mut self, new_len: u64, sync_policy: SyncPolicy) -> ObjResult<()> {
    let file = self.ensure_file(sync_policy).await?;
    if let Err(err) = file.set_len(new_len).await {
      self.file = None;
      self.alloc_end = 0;
      self.dir_synced = false;
      return Err(map_io(err));
    }
    self.alloc_end = new_len;
    self.sync_file(sync_policy).await
  }

  /// Republish a rollback witness when the previous witness outcome is unknown, then truncate.
  ///
  /// Returns the republished witness sequence so the caller can advance its in-memory
  /// `witness_seq` and keep the next commit from overwriting the rollback slot. Failures
  /// propagate without truncating the WAL.
  pub(crate) async fn reconcile_witness_then_truncate(
    &mut self,
    rollback_meta: [u64; 6],
    new_len: u64,
    sync_policy: SyncPolicy,
  ) -> ObjResult<Option<u64>> {
    let republished = if self.witness_uncertain {
      self.publish_witness(rollback_meta, sync_policy).await?;
      Some(rollback_meta[0])
    } else {
      None
    };
    self.truncate_wal(new_len, sync_policy).await?;
    Ok(republished)
  }

  pub(crate) async fn publish_witness(
    &mut self,
    meta: [u64; 6],
    sync_policy: SyncPolicy,
  ) -> ObjResult<()> {
    // Flag before the first await so both errors and cancellations keep the outcome unknown.
    self.witness_uncertain = true;
    let res = self.write_witness_slot(meta, sync_policy).await;
    if res.is_ok() {
      self.witness_uncertain = false;
    }
    res
  }

  async fn write_witness_slot(&mut self, meta: [u64; 6], sync_policy: SyncPolicy) -> ObjResult<()> {
    let slot = (meta[0].saturating_sub(1) % 2) as usize;
    let bytes = encode_witness(meta);
    let dst_path = &self.witness_paths[slot];
    let mut existing = self.witness_files[slot].take();
    if existing.is_none() {
      // Reuse the live slot inode so cached handles in other shared-handle writers stay visible.
      existing = open_existing_witness(dst_path).await?;
    }
    if let Some(file) = existing {
      if sync_policy != SyncPolicy::Buffered && !self.witness_dir_synced[slot] {
        if let Err(err) = sync_dir(&*hio::current_driver(), &self.catalog_dir).await {
          return Err(close_err(file, map_io(err)).await);
        }
        self.witness_dir_synced[slot] = true;
      }
      let fs = active_witness_fs();
      if let Err(err) = fs.write_and_sync(&file, bytes, sync_policy).await {
        return Err(close_err(file, err).await);
      }
      self.witness_files[slot] = Some(file);
      return Ok(());
    }
    self.witness_dir_synced[slot] = false;
    let tmp_name = format!("catalog.wit.{slot}.tmp");
    let fs = active_witness_fs();
    fs.write_atomic(dst_path, &tmp_name, bytes, sync_policy)
      .await?;
    if sync_policy != SyncPolicy::Buffered {
      self.witness_files[slot] = OpenOpt::new(hio::current_driver())
        .read(true)
        .write(true)
        .open(dst_path)
        .await
        .ok();
      self.witness_dir_synced[slot] = true;
    }
    Ok(())
  }

  pub(crate) async fn sync_and_publish_witness(
    &mut self,
    meta: [u64; 6],
    sync_policy: SyncPolicy,
  ) -> ObjResult<()> {
    self.sync_file(sync_policy).await?;
    self.publish_witness(meta, sync_policy).await
  }

  pub(crate) async fn append_and_publish_witness(
    &mut self,
    cur_len: u64,
    bytes: Vec<u8>,
    meta: [u64; 6],
    sync_policy: SyncPolicy,
  ) -> ObjResult<u64> {
    let new_len = self
      .append_bytes_and_sync(cur_len, bytes, sync_policy)
      .await?;
    self.publish_witness(meta, sync_policy).await?;
    Ok(new_len)
  }

  pub(crate) async fn load_witness_tuple(catalog_dir: &Path) -> ObjResult<Option<[u64; 6]>> {
    Ok(load_catalog_witness(catalog_dir).await?.map(|w| {
      [
        w.seq,
        w.commit_lsn,
        w.checkpoint_lsn,
        w.manifest_gen,
        w.wal_gen,
        w.wal_len,
      ]
    }))
  }
}
