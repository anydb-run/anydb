//! Trait bridge and pinned span resolution split from `DirSegVol` core.

#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::{
  fs::{File as StdFile, OpenOptions},
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::PathBuf,
  rc::Rc,
};

use anydb_spi_obj::{PinnedClone, PinnedSource, VolErr, VolResult};
use hio_buf::AlignedBuf;
#[cfg(feature = "test-support")]
use hio_trait::ReclaimHook;

use super::DirSegVol;
use crate::{
  HioFile as File,
  vol::{AlignedVolStore, map_vol_io},
};

impl AlignedVolStore for DirSegVol {
  async fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    DirSegVol::read_aligned(self, offset, abuf, len).await
  }

  async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    DirSegVol::write_aligned(self, offset, abuf, len).await
  }
}

impl DirSegVol {
  /// Returns whether any retained scratch buffer is still eligible for idle reclamation.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn scratch_has_reclaim(&self) -> bool {
    self.scratch_reclaim.has_reclaim()
  }

  /// Returns `(read_cap, write_cap)` of retained aligned scratch buffers.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn scratch_caps(&self) -> (usize, usize) {
    (
      self
        .read_scratch
        .borrow()
        .as_ref()
        .map_or(0, AlignedBuf::cap),
      self
        .write_scratch
        .borrow()
        .as_ref()
        .map_or(0, AlignedBuf::cap),
    )
  }

  /// Drives the volume scratch reclaim hook at `now_ns` for tests.
  #[cfg(feature = "test-support")]
  pub fn reclaim_scratch_at(&self, now_ns: u64) {
    self.scratch_reclaim.on_reclaim(now_ns);
  }

  pub(super) async fn evict_seg_fd(&self, seg_idx: u64) -> VolResult<()> {
    let taken = self.fd_cache.borrow_mut().take(seg_idx);
    if let Some(rc) = taken
      && let Ok(file) = Rc::try_unwrap(rc)
    {
      file.close().await.map_err(map_vol_io)?;
    }
    Ok(())
  }

  /// Resolves a contiguous byte span `[offset, offset + len)` to a pinned cached segment
  /// [`Rc<File>`] handle and byte offset within that file, returning `Ok(None)` for empty or
  /// multi-segment spans.
  pub async fn resolve_pinned_file_span(
    &self,
    offset: u64,
    len: u64,
  ) -> VolResult<Option<(Rc<File>, u64)>> {
    let Some(end) = (len > 0).then(|| offset.checked_add(len)).flatten() else {
      return Ok(None);
    };
    let seg_idx = offset / self.seg_bytes;
    let end_seg_idx = (end - 1) / self.seg_bytes;
    if seg_idx != end_seg_idx {
      return Ok(None);
    }
    let Some((file, _)) = self.acquire_seg_for_read(seg_idx).await? else {
      return Err(VolErr::Io(Box::new(StdIoError::new(
        StdErrorKind::NotFound,
        format!("segment file {seg_idx} missing for pinned span"),
      ))));
    };
    Ok(Some((file, offset % self.seg_bytes)))
  }
}

pub struct PinnedSegFile {
  #[cfg(unix)]
  file: Rc<File>,
  #[cfg(not(unix))]
  seg_path: PathBuf,
}

impl PinnedSegFile {
  pub(super) fn new(file: Rc<File>, seg_path: PathBuf) -> Self {
    #[cfg(unix)]
    {
      let _ = seg_path;
      Self { file }
    }
    #[cfg(not(unix))]
    {
      let _ = file;
      Self { seg_path }
    }
  }
}

impl PinnedSource for PinnedSegFile {
  type Duplicate = StdFile;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    #[cfg(unix)]
    let cloned = {
      let raw_fd = self.file.as_raw_fd();
      if raw_fd < 0 {
        return PinnedClone::Failed(Box::from("pinned segment descriptor closed"));
      }
      let fd_path = if cfg!(any(target_os = "linux", target_os = "android")) {
        format!("/proc/self/fd/{raw_fd}")
      } else {
        format!("/dev/fd/{raw_fd}")
      };
      OpenOptions::new().read(true).open(&fd_path)
    };
    #[cfg(not(unix))]
    let cloned = OpenOptions::new().read(true).open(&self.seg_path);
    match cloned {
      Ok(file) => PinnedClone::Duplicated(file),
      Err(err) => PinnedClone::Failed(Box::from(err.to_string())),
    }
  }
}
