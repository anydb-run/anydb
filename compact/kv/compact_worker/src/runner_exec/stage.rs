//! Finish reads and heartbeats before the output store takes its write lock.

use core::{cell::Cell, fmt::Display};
use std::{collections::VecDeque, path::PathBuf, process, rc::Rc, thread_local};

use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, ObjErr, ObjMeta, ObjResult, ObjStreamStore,
  StreamPutInit,
};
use hio_exec::{
  current_core_id,
  salt::{instance_salt, splitmix64},
};
use hio_fs::{ActiveDriver, ActiveFile};

use super::is_released;

const SCRATCH_PREFIX: &str = "anydb-sst";
const PROBE_PREFIX: &str = "anydb-sst-probe";
const PROBE_BYTE: usize = 4_096;

thread_local! {
  /// Per-core monotonic suffix for private scratch file names.
  static ID: Cell<u64> = const { Cell::new(0) };
  /// Per-core random salt separating scratch names of threads without a core number.
  static SALT: Cell<u64> = const { Cell::new(0) };
}

fn io_error(err: impl Display) -> ObjErr {
  ObjErr::Backend(format!("compaction staging file: {err}").into())
}

fn next_id() -> u64 {
  ID.with(|slot| {
    let id = slot.get();
    slot.set(id.wrapping_add(1));
    id
  })
}

/// Returns the per-core salt, seeding it on first use.
fn core_salt() -> u64 {
  SALT.with(|slot| {
    let cur = slot.get();
    if cur != 0 {
      return cur;
    }
    let fresh = instance_salt(0);
    slot.set(fresh);
    fresh
  })
}

/// Builds a scratch file name unique across processes, cores, and per-core sequences.
fn scratch_name(prefix: &str, seq: u64) -> String {
  let core = current_core_id().map_or(0, |id| id.0);
  let rand = splitmix64(core_salt() ^ seq);
  format!("{prefix}-{}-{core}-{seq}-{rand:016x}", process::id())
}

/// Resolves the active hio runtime driver that owns staging file I/O.
fn active_driver() -> ObjResult<Rc<dyn ActiveDriver>> {
  hio_fs::try_active_driver()
    .ok_or_else(|| ObjErr::Backend("compaction staging file: no active hio runtime driver".into()))
}

/// Local staging directory that owns the SST spill files of one compaction session.
///
/// The directory is created, checked, and probed on first spill, and the verified
/// result is cached, so a job spilling many parts touches the directory metadata once.
pub struct StagingDir {
  dir: PathBuf,
  ready: Cell<bool>,
}

impl StagingDir {
  /// Binds a staging directory that is validated on first spill.
  pub fn new(dir: PathBuf) -> Self {
    Self {
      dir,
      ready: Cell::new(false),
    }
  }

  /// Verifies the directory once and caches the outcome.
  async fn ensure_ready(&self, driver: &Rc<dyn ActiveDriver>) -> ObjResult<()> {
    if self.ready.get() {
      return Ok(());
    }
    driver
      .create_dir_all(self.dir.clone())
      .await
      .map_err(io_error)?;
    let stat = driver.metadata(self.dir.clone()).await.map_err(io_error)?;
    if !stat.is_dir {
      return Err(io_error(format!(
        "staging path {} is not a directory",
        self.dir.display()
      )));
    }
    self.probe(driver).await?;
    self.ready.set(true);
    Ok(())
  }

  /// Verifies writability by writing and removing one probe file.
  async fn probe(&self, driver: &Rc<dyn ActiveDriver>) -> ObjResult<()> {
    let path = self.dir.join(scratch_name(PROBE_PREFIX, next_id()));
    let file = driver
      .create_scratch(path.clone())
      .await
      .map_err(io_error)?;
    let buf = vec![0_u8; PROBE_BYTE];
    let (write_res, _buf) = file.write_all_at(buf, 0).await;
    let remove_res = driver.remove_file(path).await;
    let close_res = file.close().await;
    write_res.map_err(io_error)?;
    remove_res.map_err(io_error)?;
    close_res.map_err(io_error)?;
    Ok(())
  }

  /// Creates a private staging file and unlinks it before the first write.
  ///
  /// The unlinked handle keeps its data alive until the last clone is dropped,
  /// so no stale file remains after a crash or an early return.
  pub async fn scratch(&self) -> ObjResult<Rc<dyn ActiveFile>> {
    let driver = active_driver()?;
    self.ensure_ready(&driver).await?;
    let path = self.dir.join(scratch_name(SCRATCH_PREFIX, next_id()));
    let file = driver
      .create_scratch(path.clone())
      .await
      .map_err(io_error)?;
    if let Err(err) = driver.remove_file(path).await {
      let _ = file.close().await;
      return Err(io_error(err));
    }
    Ok(file)
  }
}

/// Keep the first upload window in memory. A job may require a single large SST.
pub(super) struct StagedPart<'a> {
  head: VecDeque<Vec<u8>>,
  spill: Option<(Rc<dyn ActiveFile>, u64)>,
  staging_dir: Option<&'a StagingDir>,
}

impl<'a> StagedPart<'a> {
  /// Builds one staged part bound to the staging directory of its job.
  pub(super) fn new(staging_dir: Option<&'a StagingDir>) -> Self {
    Self {
      head: VecDeque::new(),
      spill: None,
      staging_dir,
    }
  }

  pub(super) async fn push(&mut self, chunk: Vec<u8>) -> ObjResult<()> {
    if self.head.len() < MAX_INFLIGHT_CHUNKS {
      self.head.push_back(chunk);
      return Ok(());
    }
    if self.spill.is_none() {
      let staging = self
        .staging_dir
        .ok_or_else(|| io_error("directory is not configured"))?;
      let file = staging.scratch().await?;
      self.spill = Some((file, 0));
    }
    let (file, offset) = self
      .spill
      .as_mut()
      .ok_or_else(|| io_error("spill handle unavailable"))?;
    let len = chunk.len();
    let at = *offset;
    let file = Rc::clone(file);
    let (res, _chunk) = file.write_all_at(chunk, at).await;
    res.map_err(io_error)?;
    *offset = at.saturating_add(len as u64);
    Ok(())
  }

  /// A collision can be retried only before the backend requests the first byte.
  pub(super) async fn upload(
    &mut self,
    obj: &impl ObjStreamStore,
    init: StreamPutInit,
    released: Option<&Cell<bool>>,
  ) -> ObjResult<Option<ObjMeta>> {
    let mut offset = 0;
    let mut started = false;
    let spill = self.spill.as_ref();
    let result = obj
      .put_stream(init, || {
        started = true;
        let chunk = self.head.pop_front();
        let start = offset;
        let range = spill
          .filter(|(_, total)| chunk.is_none() && start < *total)
          .map(|(file, total)| {
            let len = (total - start).min(DEFAULT_CHUNK_BYTE as u64);
            offset += len;
            (Rc::clone(file), len as usize)
          });
        async move {
          if is_released(released) {
            return Err(ObjErr::Cancelled);
          }
          let Some((file, len)) = range else {
            return Ok(chunk);
          };
          let buf = vec![0; len];
          let (res, buf) = file.read_exact_at(buf, start).await;
          res.map_err(io_error)?;
          Ok(Some(buf))
        }
      })
      .await;
    match result {
      Err(ObjErr::AlreadyExists) if !started => Ok(None),
      other => other.map(Some),
    }
  }
}
