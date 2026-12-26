//! Asynchronous durable storage trait, `hio` filesystem WAL/checkpoint log, and suspendable test log.

mod mem;

use std::{
  future::Future,
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use hio::buf::{ALIGN_4K, AlignedBuf};
use hio_trait::{FsDriver, IntoPathView, OpenOpt, SyncMode};
use quepaxa_io::{ConsensusErr, PersistRecord};

pub use self::mem::{CrashPoint, CrashableMemLog};
use crate::{
  codec::{
    FrameExpect, FrameSpec, FrameStep, WAL_FRAME_HEADER_LEN, WalIdentity, encode_wal_frame,
    try_decode_wal_frame,
  },
  error::{DriverErr, DriverResult},
  spool::{FsSnapSpoolStore, SNAP_TMP_DIR, SnapSpoolStore, cleanup_snap_tmp_dir},
};

const CKPT_FILE: &str = "checkpoint.bin";
const CKPT_TMP_FILE: &str = "checkpoint.tmp";
const WAL_FILE: &str = "wal.log";

/// Asynchronous per-core durable write-ahead log and atomic checkpoint store.
pub trait DurableLog {
  /// Static snapshot temporary spool backend paired with this durable log.
  type Spool: SnapSpoolStore;

  /// Loads all durable records starting from the latest verified checkpoint.
  fn load(&mut self) -> impl Future<Output = DriverResult<Vec<PersistRecord>>>;

  /// Appends an incremental batch durably before any dependent reply is sent.
  fn append_batch(&mut self, records: &[PersistRecord]) -> impl Future<Output = DriverResult<()>>;

  /// Atomically replaces the checkpoint with `records` and truncates older WAL entries.
  fn replace_checkpoint(
    &mut self,
    records: &[PersistRecord],
  ) -> impl Future<Output = DriverResult<()>>;

  /// Returns the static asynchronous snapshot temporary spool paired with this log.
  fn snap_spool(&self) -> Self::Spool;
}

/// Validates every embedded snapshot checksum before writing to durable storage.
pub(crate) fn verify_records_snapshots(records: &[PersistRecord]) -> DriverResult<()> {
  for rec in records {
    if let PersistRecord::Snapshot(snap) = rec
      && !snap.verify()
    {
      return Err(DriverErr::CorruptSnapshot);
    }
  }
  Ok(())
}

pub(crate) fn map_io(err: impl Into<StdIoError>) -> DriverErr {
  DriverErr::Io(err.into().to_string().into())
}

pub(crate) async fn stat_exists<D: FsDriver>(driver: &D, path: &Path) -> DriverResult<bool> {
  match driver.fs_stat(path.into_path_view()).await {
    Ok(_) => Ok(true),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
    Err(err) => Err(map_io(err)),
  }
}

struct StreamLoadOut {
  last_epoch: u64,
  records: Vec<PersistRecord>,
  valid_len: u64,
  next_seq: u64,
  tail_crc: u32,
  saw_zero_tail: bool,
}

async fn read_stream_aligned<D: FsDriver>(
  driver: &D,
  file: &D::File,
  min_epoch: u64,
  identity: WalIdentity,
  is_checkpoint: bool,
) -> DriverResult<StreamLoadOut> {
  let mut abuf = AlignedBuf::try_with_cap(ALIGN_4K)
    .map_err(|_| DriverErr::Io("failed to allocate 4KiB aligned read window".into()))?;
  let mut buf = Vec::new();
  let mut pos = 0_usize;
  let mut file_off = 0_u64;
  let mut valid_len = 0_u64;
  let mut next_seq = 0_u64;
  let mut tail_crc = 0_u32;
  let mut last_epoch = 0_u64;
  let mut frame_cnt = 0_u64;
  let mut saw_zero_tail = false;
  let mut out = Vec::new();

  'read: loop {
    abuf.clear();
    let (res, returned) = driver.file_read_at(file, abuf, file_off).await;
    abuf = returned;
    let n = res.map_err(map_io)?;
    if n == 0 {
      break;
    }
    file_off = file_off.saturating_add(n as u64);
    if !is_checkpoint
      && pos == buf.len()
      && n >= WAL_FRAME_HEADER_LEN
      && abuf[..WAL_FRAME_HEADER_LEN] == [0_u8; WAL_FRAME_HEADER_LEN]
    {
      saw_zero_tail = true;
      break;
    }
    buf.extend_from_slice(&abuf[..n]);

    while pos < buf.len() {
      match try_decode_wal_frame(
        &buf[pos..],
        FrameExpect {
          identity,
          frame_seq: next_seq,
          parent_crc: tail_crc,
          require_checkpoint: false,
          allow_checkpoint: is_checkpoint,
        },
      )? {
        FrameStep::NeedMore => break,
        FrameStep::ZeroTail => {
          if is_checkpoint {
            return Err(DriverErr::CorruptRecord(
              "truncated checkpoint frame".into(),
            ));
          }
          saw_zero_tail = true;
          break 'read;
        }
        FrameStep::Ok {
          epoch,
          frame_seq,
          hdr_crc,
          records,
          consumed,
        } => {
          frame_cnt = frame_cnt.saturating_add(1);
          last_epoch = epoch;
          if is_checkpoint || epoch >= min_epoch {
            out.extend(records);
          }
          pos = pos.saturating_add(consumed);
          valid_len = valid_len.saturating_add(consumed as u64);
          next_seq = frame_seq.saturating_add(1);
          tail_crc = hdr_crc;
        }
      }
    }

    if pos > 0 {
      let rem = buf.len() - pos;
      if rem > 0 {
        buf.copy_within(pos.., 0);
      }
      buf.truncate(rem);
      pos = 0;
    }
  }

  let rem = &buf[pos..];
  if is_checkpoint {
    if frame_cnt != 1 || !rem.is_empty() {
      return Err(DriverErr::CorruptRecord(
        if frame_cnt == 0 {
          "truncated checkpoint frame"
        } else {
          "unexpected trailing bytes in checkpoint"
        }
        .into(),
      ));
    }
  } else if !rem.is_empty() && rem.iter().all(|&b| b == 0) {
    saw_zero_tail = true;
  }

  Ok(StreamLoadOut {
    last_epoch,
    records: out,
    valid_len,
    next_seq,
    tail_crc,
    saw_zero_tail,
  })
}

pub(crate) async fn write_all_at<D: FsDriver>(
  driver: &D,
  file: &D::File,
  mut buf: Vec<u8>,
  mut off: u64,
) -> DriverResult<()> {
  while !buf.is_empty() {
    let (res, returned) = driver.file_write_at(file, buf, off).await;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Err(DriverErr::Io("short write of zero bytes".into()));
    }
    off = off.saturating_add(n as u64);
    if n >= returned.len() {
      break;
    }
    buf = returned[n..].to_vec();
  }
  Ok(())
}

/// Asynchronous `hio_trait::FsDriver`-backed WAL and atomic checkpoint store.
///
/// Keeps the active `wal.log` descriptor open across incremental `append_batch` calls
/// without blocking the per-core event loop, and self-fences on any post-rename error.
pub struct HioFsDurableLog<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  wal_file: Option<D::File>,
  wal_len: u64,
  wal_next_seq: u64,
  wal_parent_crc: u32,
  identity: WalIdentity,
  epoch: u64,
  loaded: bool,
  fenced: bool,
}

struct PersistCancelFence<'a, D: FsDriver> {
  fenced: &'a mut bool,
  driver: &'a D,
  tmp_file: Option<D::File>,
  armed: bool,
}

impl<'a, D: FsDriver> PersistCancelFence<'a, D> {
  #[inline]
  fn new(fenced: &'a mut bool, driver: &'a D) -> Self {
    Self {
      fenced,
      driver,
      tmp_file: None,
      armed: true,
    }
  }

  #[inline]
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<D: FsDriver> Drop for PersistCancelFence<'_, D> {
  fn drop(&mut self) {
    if self.armed {
      *self.fenced = true;
      if let Some(file) = self.tmp_file.take() {
        self.driver.file_drop(file);
      }
    }
  }
}

/// Platform-default asynchronous durable log specialized onto [`hio::PlatDriver`].
pub type FsDurableLog = HioFsDurableLog<hio::PlatDriver>;

impl<D: FsDriver> Drop for HioFsDurableLog<D> {
  fn drop(&mut self) {
    if let Some(file) = self.wal_file.take() {
      self.driver.file_drop(file);
    }
  }
}

impl<D: FsDriver> HioFsDurableLog<D> {
  /// Opens or initializes a witness log directory on `driver`, keeping `wal.log` open.
  pub async fn open(driver: Rc<D>, dir: PathBuf) -> DriverResult<Self> {
    driver
      .fs_mkdir_all(dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    let tmp_path = dir.join(CKPT_TMP_FILE);
    if stat_exists(&*driver, &tmp_path).await? {
      driver
        .fs_unlink(tmp_path.as_path().into_path_view())
        .await
        .map_err(map_io)?;
      driver
        .fs_sync_dir(dir.as_path().into_path_view())
        .await
        .map_err(map_io)?;
    }

    cleanup_snap_tmp_dir(&*driver, &dir).await?;

    let wal_path = dir.join(WAL_FILE);
    let wal_existed = stat_exists(&*driver, &wal_path).await?;
    let wal_opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(!wal_existed);
    let wal_file = driver
      .file_open(wal_path.as_path().into_path_view(), wal_opt)
      .await
      .map_err(map_io)?;
    if !wal_existed && let Err(err) = driver.fs_sync_dir(dir.as_path().into_path_view()).await {
      driver.file_drop(wal_file);
      return Err(map_io(err));
    }

    Ok(Self {
      driver,
      dir,
      wal_file: Some(wal_file),
      wal_len: 0,
      wal_next_seq: 0,
      wal_parent_crc: 0,
      identity: WalIdentity::default(),
      epoch: 0,
      loaded: false,
      fenced: false,
    })
  }

  /// Binds explicit cluster and replica identity enforced across all checkpoint and WAL frames.
  #[must_use]
  pub const fn with_identity(mut self, identity: WalIdentity) -> Self {
    self.identity = identity;
    self
  }

  /// Returns the current checkpoint epoch tag.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns the next chained WAL `frame_seq` to be written.
  pub const fn wal_next_seq(&self) -> u64 {
    self.wal_next_seq
  }

  /// Returns `true` when a fatal persistence failure permanently fenced this log.
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  /// Returns the path of the atomic checkpoint file.
  pub fn checkpoint_path(&self) -> PathBuf {
    self.dir.join(CKPT_FILE)
  }

  /// Returns the path of the write-ahead log file.
  pub fn wal_path(&self) -> PathBuf {
    self.dir.join(WAL_FILE)
  }

  /// Asynchronously closes the persistent WAL file handle.
  pub async fn close(mut self) -> DriverResult<()> {
    if let Some(file) = self.wal_file.take() {
      self.driver.file_close(file).await.map_err(map_io)?;
    }
    Ok(())
  }
}

impl HioFsDurableLog<hio::PlatDriver> {
  /// Opens or initializes a witness log directory on the current `hio` runtime driver.
  pub async fn open_current(dir: PathBuf) -> DriverResult<Self> {
    Self::open(hio::current_driver(), dir).await
  }
}

impl<D: FsDriver + 'static> DurableLog for HioFsDurableLog<D> {
  type Spool = FsSnapSpoolStore<D>;

  fn snap_spool(&self) -> Self::Spool {
    FsSnapSpoolStore::new(Rc::clone(&self.driver), self.dir.join(SNAP_TMP_DIR))
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    let mut records = Vec::new();
    let mut ckpt_epoch = 0_u64;
    let ckpt_path = self.checkpoint_path();
    if stat_exists(&*self.driver, &ckpt_path).await? {
      let ckpt_file = self
        .driver
        .file_open(
          ckpt_path.as_path().into_path_view(),
          OpenOpt::new().with_read(true),
        )
        .await
        .map_err(map_io)?;
      let read_res = read_stream_aligned(&*self.driver, &ckpt_file, 0, self.identity, true).await;
      let close_res = self.driver.file_close(ckpt_file).await.map_err(map_io);
      let ckpt_out = read_res?;
      close_res?;
      ckpt_epoch = ckpt_out.last_epoch;
      records.extend(ckpt_out.records);
    }
    self.epoch = ckpt_epoch;

    let wal_file = self
      .wal_file
      .as_ref()
      .ok_or_else(|| DriverErr::InvalidState("wal handle closed".into()))?;
    let stat = self.driver.file_stat(wal_file).await.map_err(map_io)?;
    let wal_out =
      read_stream_aligned(&*self.driver, wal_file, ckpt_epoch, self.identity, false).await?;
    records.extend(wal_out.records);
    if !wal_out.saw_zero_tail && wal_out.valid_len < stat.size {
      self
        .driver
        .file_set_len(wal_file, wal_out.valid_len)
        .await
        .map_err(map_io)?;
      self
        .driver
        .file_sync(wal_file, SyncMode::Full)
        .await
        .map_err(map_io)?;
    }
    self.wal_len = wal_out.valid_len;
    self.wal_next_seq = wal_out.next_seq;
    self.wal_parent_crc = wal_out.tail_crc;
    self.loaded = true;
    Ok(records)
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if !self.loaded {
      return Err(DriverErr::InvalidState(
        "durable log must be loaded before append_batch".into(),
      ));
    }
    verify_records_snapshots(records)?;
    let (frame, hdr_crc) = encode_wal_frame(
      FrameSpec {
        epoch: self.epoch,
        frame_seq: self.wal_next_seq,
        parent_crc: self.wal_parent_crc,
        identity: self.identity,
        is_checkpoint: false,
      },
      records,
    )?;
    let frame_len = frame.len() as u64;
    let wal_off = self.wal_len;
    let Some(wal_file) = self.wal_file.as_ref() else {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    };
    let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
    write_all_at(&*self.driver, wal_file, frame, wal_off).await?;
    self
      .driver
      .file_sync(wal_file, SyncMode::Full)
      .await
      .map_err(map_io)?;
    self.wal_len = wal_off.saturating_add(frame_len);
    self.wal_next_seq = self.wal_next_seq.saturating_add(1);
    self.wal_parent_crc = hdr_crc;
    fence.disarm();
    Ok(())
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if !self.loaded {
      return Err(DriverErr::InvalidState(
        "durable log must be loaded before replace_checkpoint".into(),
      ));
    }
    if self.wal_file.is_none() {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    }
    verify_records_snapshots(records)?;
    let next_epoch = self.epoch.saturating_add(1);
    let (frame, _) = encode_wal_frame(
      FrameSpec {
        epoch: next_epoch,
        frame_seq: 0,
        parent_crc: 0,
        identity: self.identity,
        is_checkpoint: true,
      },
      records,
    )?;
    let tmp_path = self.dir.join(CKPT_TMP_FILE);
    let ckpt_path = self.checkpoint_path();
    let tmp_opt = OpenOpt::new()
      .with_write(true)
      .with_create(true)
      .with_truncate(true);

    let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
    let tmp_file = self
      .driver
      .file_open(tmp_path.as_path().into_path_view(), tmp_opt)
      .await
      .map_err(map_io)?;
    fence.tmp_file = Some(tmp_file);
    if let Some(ref f) = fence.tmp_file {
      write_all_at(&*self.driver, f, frame, 0).await?;
      self
        .driver
        .file_sync(f, SyncMode::Full)
        .await
        .map_err(map_io)?;
    }
    if let Some(f) = fence.tmp_file.take() {
      self.driver.file_close(f).await.map_err(map_io)?;
    }
    self
      .driver
      .fs_rename(
        tmp_path.as_path().into_path_view(),
        ckpt_path.as_path().into_path_view(),
      )
      .await
      .map_err(map_io)?;
    self
      .driver
      .fs_sync_dir(self.dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    let Some(wal_file) = self.wal_file.as_ref() else {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    };
    self
      .driver
      .file_set_len(wal_file, 0)
      .await
      .map_err(map_io)?;
    self
      .driver
      .file_sync(wal_file, SyncMode::Full)
      .await
      .map_err(map_io)?;

    self.wal_len = 0;
    self.wal_next_seq = 0;
    self.wal_parent_crc = 0;
    self.epoch = next_epoch;
    fence.disarm();
    Ok(())
  }
}
