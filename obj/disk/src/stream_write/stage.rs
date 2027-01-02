//! Lock-free spill files backing streamed uploads before the single locked commit.

use core::ptr;
use std::{
  fs,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
  process,
};

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_fs::{OpenOpt, create_dir_all, read_dir, remove_file};

use crate::{
  HioFile,
  store::{DiskObjStore, map_io},
};

/// Directory under the store root holding uncommitted streaming upload spills.
pub(crate) const STREAM_STAGE_DIR: &str = "stream_stage";
const STREAM_STAGE_SUFFIX: &str = ".part";
/// Hard ceiling for the per-disk staged upload quota.
const STREAM_STAGE_TOTAL_QUOTA_MAX: u64 = 8 * 1024 * 1024 * 1024;

/// Removes uncommitted streaming upload spills left by a crashed process during mount.
pub(crate) async fn clean_stream_stage_leftovers(root: &Path) -> ObjResult<()> {
  let dir = root.join(STREAM_STAGE_DIR);
  let entries = match read_dir(&*crate::current_driver_obj()?, &dir).await {
    Ok(entries) => entries,
    Err(err) if StdIoError::from(err).kind() == StdErrorKind::NotFound => return Ok(()),
    Err(err) => return Err(map_io(err)),
  };
  for entry in entries {
    if entry.is_dir {
      continue;
    }
    let Some(name) = entry.name_str() else {
      continue;
    };
    if !name.ends_with(STREAM_STAGE_SUFFIX) {
      continue;
    }
    match remove_file(&*crate::current_driver_obj()?, &dir.join(name)).await {
      Ok(()) => {}
      Err(err) if StdIoError::from(err).kind() == StdErrorKind::NotFound => {}
      Err(err) => return Err(map_io(err)),
    }
  }
  Ok(())
}

/// Lock-free spill file receiving streamed chunks before the single locked commit.
pub(super) struct StreamStage<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  path: PathBuf,
  file: Option<HioFile>,
  len: u64,
  charged: u64,
  finished: bool,
}

impl<'a, V: VolStore> StreamStage<'a, V> {
  pub(super) fn new(store: &'a DiskObjStore<V>) -> Self {
    let id = store.stage_seq.get();
    store.stage_seq.set(id.saturating_add(1));
    let owner = ptr::from_ref(store);
    let path = store.cfg.root.join(STREAM_STAGE_DIR).join(format!(
      "stage-{}-{owner:p}-{id}{}",
      process::id(),
      STREAM_STAGE_SUFFIX
    ));
    Self {
      store,
      path,
      file: None,
      len: 0,
      charged: 0,
      finished: false,
    }
  }

  pub(super) fn len(&self) -> u64 {
    self.len
  }

  fn file_quota(&self) -> u64 {
    self.store.vol_meta.borrow().seg_bytes
  }

  fn total_quota(&self) -> u64 {
    let seg_bytes = self.store.vol_meta.borrow().seg_bytes;
    let half_cap = self.store.vol.capacity_byte().saturating_div(2);
    half_cap
      .max(seg_bytes.saturating_mul(4))
      .min(STREAM_STAGE_TOTAL_QUOTA_MAX)
  }

  async fn ensure_open(&mut self) -> ObjResult<()> {
    if self.file.is_some() {
      return Ok(());
    }
    let dir = self.store.cfg.root.join(STREAM_STAGE_DIR);
    create_dir_all(&*crate::current_driver_obj()?, &dir)
      .await
      .map_err(map_io)?;
    let file = OpenOpt::new(crate::current_driver_obj()?)
      .create(true)
      .read(true)
      .write(true)
      .open(&self.path)
      .await
      .map_err(map_io)?;
    self.file = Some(file);
    Ok(())
  }

  pub(super) async fn write_chunk(&mut self, chunk: Vec<u8>) -> ObjResult<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    let next_len = self
      .len
      .checked_add(chunk.len() as u64)
      .ok_or(ObjErr::PayloadTooLarge {
        limit: usize::MAX,
        actual: usize::MAX,
      })?;
    let file_quota = self.file_quota();
    if next_len > file_quota {
      return Err(ObjErr::PayloadTooLarge {
        limit: usize::try_from(file_quota).unwrap_or(usize::MAX),
        actual: usize::try_from(next_len).unwrap_or(usize::MAX),
      });
    }
    let total_quota = self.total_quota();
    let next_used = self
      .store
      .stage_bytes
      .get()
      .saturating_add(chunk.len() as u64);
    if next_used > total_quota {
      return Err(ObjErr::PayloadTooLarge {
        limit: usize::try_from(total_quota).unwrap_or(usize::MAX),
        actual: usize::try_from(next_used).unwrap_or(usize::MAX),
      });
    }
    self.store.stage_bytes.set(next_used);
    self.charged = self.charged.saturating_add(chunk.len() as u64);
    self.ensure_open().await?;
    let off = self.len;
    let file = self
      .file
      .as_ref()
      .ok_or_else(|| ObjErr::Backend("stream stage file missing".into()))?;
    let (res, _buf) = file.write_all_at(chunk, off).await;
    res.map_err(map_io)?;
    self.len = next_len;
    Ok(())
  }

  pub(super) async fn read_chunk(&self, off: u64, len: usize) -> ObjResult<Vec<u8>> {
    let file = self
      .file
      .as_ref()
      .ok_or_else(|| ObjErr::Backend("stream stage file missing".into()))?;
    let (res, buf) = file.read_exact_at(vec![0_u8; len], off).await;
    res.map_err(map_io)?;
    Ok(buf)
  }

  pub(super) async fn discard(&mut self) {
    if let Some(file) = self.file.take() {
      let _ = file.close().await;
    }
    if let Some(driver) = crate::try_current_driver() {
      // reason: best-effort cleanup on stage discard
      let _ = remove_file(&*driver, &self.path).await;
    }
    self.release_quota();
    self.finished = true;
  }

  fn release_quota(&mut self) {
    if self.charged > 0 {
      let used = self.store.stage_bytes.get();
      self
        .store
        .stage_bytes
        .set(used.saturating_sub(self.charged));
      self.charged = 0;
    }
  }
}

impl<V: VolStore> Drop for StreamStage<'_, V> {
  fn drop(&mut self) {
    self.release_quota();
    if self.finished {
      return;
    }
    drop(self.file.take());
    let _ = fs::remove_file(&self.path);
    self.finished = true;
  }
}
