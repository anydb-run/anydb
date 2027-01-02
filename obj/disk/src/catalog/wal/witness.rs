//! Redundant catalog witness slots (`catalog.wit.{0,1}`) encoding, decoding, and quorum recovery.

use core::mem::size_of;
#[cfg(feature = "test-support")]
use core::{cell::RefCell, future::Future, pin::Pin};
#[cfg(feature = "test-support")]
use std::rc::Rc;
use std::{
  io::{Error as StdIoError, ErrorKind},
  path::Path,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use anyframe::{ANYFRAME_HDR_LEN, FrameSpec, decode_frame, encode_frame};
use hio_fs::{OpenOpt, write_atomic_stream_with};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, little_endian::U64};

use super::{corrupt, map_io};
use crate::{HioFile as File, cfg::SyncPolicy, nocow::try_set_nocow};

/// Public file type used by the witness filesystem substitute contract.
#[cfg(feature = "test-support")]
pub type WitnessFile = hio_fs::File<crate::PlatDriver>;

/// Boxed result future for witness filesystem operations.
#[cfg(feature = "test-support")]
pub type WitnessIoFuture<'a> = Pin<Box<dyn Future<Output = ObjResult<()>> + 'a>>;

/// Filesystem operations over the two witness slots.
///
/// Production code uses the real file handles; tests can install a substitute that injects a
/// witness flush failure or stalls the flush window before the leader confirms publication.
#[cfg(feature = "test-support")]
pub trait WitnessFs: 'static {
  /// Creates and publishes a witness slot through an atomic temporary file.
  fn write_atomic<'a>(
    &'a self,
    dst_path: &'a Path,
    tmp_name: &'a str,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a>;

  /// Flushes the catalog WAL file under the configured durability policy.
  fn sync_wal<'a>(&'a self, file: &'a WitnessFile, sync_policy: SyncPolicy) -> WitnessIoFuture<'a> {
    Box::pin(async move { sync_wal_file(file, sync_policy).await })
  }

  /// Invoked at named checkpoint cutover stages for fault injection and pause points.
  fn on_checkpoint_stage<'a>(&'a self, _stage: &'static str) -> WitnessIoFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

async fn write_witness_atomic_real(
  dst_path: &Path,
  tmp_name: &str,
  bytes: Vec<u8>,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let driver = crate::current_driver_obj()?;
  write_atomic_stream_with(
    &driver,
    dst_path,
    Some(tmp_name),
    sync_policy.atomic_sync_mode(),
    async move |file| {
      try_set_nocow(file);
      let (res, _) = file.write_all_at(bytes, 0).await;
      res
    },
  )
  .await
  .map_err(map_io)
}

#[cfg(feature = "test-support")]
struct RealWitnessFs;

#[cfg(feature = "test-support")]
impl WitnessFs for RealWitnessFs {
  fn write_atomic<'a>(
    &'a self,
    dst_path: &'a Path,
    tmp_name: &'a str,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move { write_witness_atomic_real(dst_path, tmp_name, bytes, sync_policy).await })
  }
}

#[cfg(feature = "test-support")]
thread_local! {
  static ACTIVE_WITNESS_FS: RefCell<Option<Rc<dyn WitnessFs>>> = const { RefCell::new(None) };
}

#[cfg(feature = "test-support")]
pub(super) async fn write_witness_atomic(
  dst_path: &Path,
  tmp_name: &str,
  bytes: Vec<u8>,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let fs = ACTIVE_WITNESS_FS
    .with(|slot| slot.borrow().clone())
    .unwrap_or_else(|| Rc::new(RealWitnessFs));
  fs.write_atomic(dst_path, tmp_name, bytes, sync_policy)
    .await
}

#[cfg(not(feature = "test-support"))]
pub(super) async fn write_witness_atomic(
  dst_path: &Path,
  tmp_name: &str,
  bytes: Vec<u8>,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  write_witness_atomic_real(dst_path, tmp_name, bytes, sync_policy).await
}

/// Replaces the thread-local witness filesystem substitute, returning the previous one.
#[cfg(feature = "test-support")]
pub fn swap_witness_fs(fs: Option<Rc<dyn WitnessFs>>) -> Option<Rc<dyn WitnessFs>> {
  ACTIVE_WITNESS_FS.with(|slot| slot.replace(fs))
}

const WITNESS_MAGIC: [u8; 4] = *b"CWIT";
const WITNESS_VERSION: u16 = 2;
const WITNESS_PAYLOAD_LEN: usize = size_of::<WitnessPayload>();
const WITNESS_LEN: usize = ANYFRAME_HDR_LEN + WITNESS_PAYLOAD_LEN;

const _: [(); 1] = [(); (size_of::<WitnessPayload>() == 48) as usize];
const _: [(); 1] = [(); (WITNESS_LEN == 72) as usize];

/// Durable catalog witness summarizing committed WAL and checkpoint state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CatalogWitness {
  pub(crate) seq: u64,
  pub(crate) commit_lsn: u64,
  pub(crate) checkpoint_lsn: u64,
  pub(crate) manifest_gen: u64,
  pub(crate) wal_gen: u64,
  pub(crate) wal_len: u64,
}

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct WitnessPayload {
  seq: U64,
  commit_lsn: U64,
  checkpoint_lsn: U64,
  manifest_gen: U64,
  wal_gen: U64,
  wal_len: U64,
}

pub(super) fn encode_witness(meta: [u64; 6]) -> ObjResult<Vec<u8>> {
  let body = WitnessPayload {
    seq: U64::new(meta[0]),
    commit_lsn: U64::new(meta[1]),
    checkpoint_lsn: U64::new(meta[2]),
    manifest_gen: U64::new(meta[3]),
    wal_gen: U64::new(meta[4]),
    wal_len: U64::new(meta[5]),
  };
  encode_frame(
    FrameSpec::raw(WITNESS_MAGIC, WITNESS_VERSION),
    body.as_bytes(),
  )
  .map_err(|err| ObjErr::Backend(format!("encode CWIT failed: {err}").into()))
}

pub(super) fn decode_witness(raw: &[u8]) -> ObjResult<CatalogWitness> {
  if raw.len() != WITNESS_LEN {
    return Err(corrupt(WITNESS_LEN as u32, raw.len() as u32));
  }
  let frame = decode_frame(raw, Some(WITNESS_MAGIC), 0, WITNESS_PAYLOAD_LEN)
    .map_err(|_| corrupt(u32::from(WITNESS_VERSION), 0))?;
  if frame.hdr.format_ver != WITNESS_VERSION {
    return Err(corrupt(
      u32::from(WITNESS_VERSION),
      u32::from(frame.hdr.format_ver),
    ));
  }
  let wire = WitnessPayload::ref_from_bytes(frame.payload)
    .map_err(|_| corrupt(WITNESS_PAYLOAD_LEN as u32, frame.payload.len() as u32))?;
  Ok(CatalogWitness {
    seq: wire.seq.get(),
    commit_lsn: wire.commit_lsn.get(),
    checkpoint_lsn: wire.checkpoint_lsn.get(),
    manifest_gen: wire.manifest_gen.get(),
    wal_gen: wire.wal_gen.get(),
    wal_len: wire.wal_len.get(),
  })
}

pub(super) async fn sync_wal_file(file: &File, sync_policy: SyncPolicy) -> ObjResult<()> {
  match sync_policy {
    SyncPolicy::Buffered => Ok(()),
    SyncPolicy::SyncData => file.sync_data().await.map_err(map_io),
    SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io),
  }
}

/// Flushes the WAL file, dispatching through the thread-local witness hook when installed.
pub(super) async fn sync_wal_with_hook(file: &File, sync_policy: SyncPolicy) -> ObjResult<()> {
  if sync_policy == SyncPolicy::Buffered {
    return Ok(());
  }
  #[cfg(feature = "test-support")]
  {
    let hook = ACTIVE_WITNESS_FS.with(|slot| slot.borrow().clone());
    if let Some(fs) = hook {
      return fs.sync_wal(file, sync_policy).await;
    }
  }
  sync_wal_file(file, sync_policy).await
}

/// Runs the named checkpoint stage hook when a thread-local witness hook is installed.
#[cfg(feature = "test-support")]
pub(crate) async fn run_checkpoint_hook(stage: &'static str) -> ObjResult<()> {
  let hook = ACTIVE_WITNESS_FS.with(|slot| slot.borrow().clone());
  if let Some(fs) = hook {
    return fs.on_checkpoint_stage(stage).await;
  }
  Ok(())
}

/// No-op checkpoint stage hook in production builds without `test-support`.
#[cfg(not(feature = "test-support"))]
pub(crate) async fn run_checkpoint_hook(_stage: &'static str) -> ObjResult<()> {
  Ok(())
}

/// Opens an existing fixed-size witness slot for reading, rejecting truncated files.
async fn open_existing_witness(path: &Path) -> ObjResult<Option<File>> {
  let file = match OpenOpt::new(crate::current_driver_obj()?)
    .read(true)
    .open(path)
    .await
  {
    Ok(file) => file,
    Err(err) => {
      let io: StdIoError = err.into();
      return if io.kind() == ErrorKind::NotFound {
        Ok(None)
      } else {
        Err(ObjErr::Io(Box::new(io)))
      };
    }
  };
  let stat = match file.stat().await {
    Ok(stat) => stat,
    Err(err) => {
      let _ = file.close().await;
      return Err(map_io(err));
    }
  };
  if stat.size != WITNESS_LEN as u64 {
    let _ = file.close().await;
    return Err(corrupt(
      WITNESS_LEN as u32,
      stat.size.min(u64::from(u32::MAX)) as u32,
    ));
  }
  Ok(Some(file))
}

async fn read_witness_slot(path: &Path) -> ObjResult<Option<CatalogWitness>> {
  let Some(file) = open_existing_witness(path).await? else {
    return Ok(None);
  };
  let (res, raw) = file.read_exact_at(vec![0_u8; WITNESS_LEN], 0).await;
  let close_res = file.close().await;
  res.map_err(map_io)?;
  close_res.map_err(map_io)?;
  decode_witness(&raw).map(Some)
}

/// Loads and validates the redundant catalog witness pair, recovering from single-slot
/// corruption while failing closed when both slots are unreadable or inconsistent.
pub(crate) async fn load_catalog_witness(catalog_dir: &Path) -> ObjResult<Option<CatalogWitness>> {
  let r0 = read_witness_slot(&catalog_dir.join("catalog.wit.0")).await;
  let r1 = read_witness_slot(&catalog_dir.join("catalog.wit.1")).await;
  let (w0, c0) = match r0 {
    Ok(opt) => (opt, false),
    Err(ObjErr::Corrupt { .. }) => (None, true),
    Err(err) => return Err(err),
  };
  let (w1, c1) = match r1 {
    Ok(opt) => (opt, false),
    Err(ObjErr::Corrupt { .. }) => (None, true),
    Err(err) => return Err(err),
  };
  match (w0, w1) {
    (None, None) => {
      if c0 || c1 {
        return Err(corrupt(WITNESS_LEN as u32, 0));
      }
      Ok(None)
    }
    (Some(w), None) | (None, Some(w)) => {
      if w.seq == 0 {
        return Err(corrupt(1, 0));
      }
      if w.seq >= 2 && !(c0 || c1) {
        return Err(ObjErr::Backend("catalog witness slot missing".into()));
      }
      Ok(Some(w))
    }
    (Some(a), Some(b)) => {
      let (lo, hi) = if a.seq <= b.seq { (a, b) } else { (b, a) };
      if hi.seq == lo.seq && hi != lo {
        return Err(corrupt(0, 1));
      }
      if hi.commit_lsn < lo.commit_lsn
        || hi.wal_gen < lo.wal_gen
        || hi.manifest_gen < lo.manifest_gen
      {
        return Err(corrupt(
          hi.commit_lsn.min(u64::from(u32::MAX)) as u32,
          lo.commit_lsn.min(u64::from(u32::MAX)) as u32,
        ));
      }
      Ok(Some(hi))
    }
  }
}
