//! Redundant catalog witness slots (`catalog.wit.{0,1}`) encoding, decoding, and quorum recovery.

use core::{cell::RefCell, future::Future, mem::size_of, pin::Pin};
use std::{
  io::{Error as StdIoError, ErrorKind},
  path::Path,
  rc::Rc,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::crc32c;
use hio_fs::{OpenOpt, write_atomic_stream_with};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use super::{corrupt, map_io};
use crate::{HioFile as File, cfg::SyncPolicy, nocow::try_set_nocow};

/// Public file type used by the witness filesystem substitute contract.
pub type WitnessFile = hio_fs::File<hio::PlatDriver>;

/// Boxed result future for witness filesystem operations.
pub type WitnessIoFuture<'a> = Pin<Box<dyn Future<Output = ObjResult<()>> + 'a>>;

/// Filesystem operations over the two witness slots.
///
/// Production code uses the real file handles; tests can install a substitute that injects a
/// witness flush failure or stalls the flush window before the leader confirms publication.
pub trait WitnessFs: 'static {
  /// Writes one fixed-size witness payload into an open slot and flushes it.
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a>;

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

struct RealWitnessFs;

impl WitnessFs for RealWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move { write_witness(file, bytes, sync_policy).await })
  }

  fn write_atomic<'a>(
    &'a self,
    dst_path: &'a Path,
    tmp_name: &'a str,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let driver = hio::current_driver();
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
    })
  }
}

thread_local! {
  static ACTIVE_WITNESS_FS: RefCell<Option<Rc<dyn WitnessFs>>> = const { RefCell::new(None) };
}

pub(super) fn active_witness_fs() -> Rc<dyn WitnessFs> {
  ACTIVE_WITNESS_FS
    .with(|slot| slot.borrow().clone())
    .unwrap_or_else(|| Rc::new(RealWitnessFs))
}

/// Replaces the thread-local witness filesystem substitute, returning the previous one.
pub fn swap_witness_fs(fs: Option<Rc<dyn WitnessFs>>) -> Option<Rc<dyn WitnessFs>> {
  ACTIVE_WITNESS_FS.with(|slot| slot.replace(fs))
}

const WITNESS_MAGIC: [u8; 4] = *b"CWIT";
const WITNESS_VERSION: u16 = 1;
const WITNESS_LEN: usize = size_of::<WitnessWire>();
const WITNESS_CRC_COVER: usize = WITNESS_LEN - size_of::<U32>();

const _: [(); 1] = [(); (size_of::<WitnessWire>() == 64) as usize];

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

/// Fixed 64-byte zero-copy layout persisted in `catalog.wit.{0,1}` slots.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct WitnessWire {
  magic: [u8; 4],
  version: U16,
  reserved: U16,
  seq: U64,
  commit_lsn: U64,
  checkpoint_lsn: U64,
  manifest_gen: U64,
  wal_gen: U64,
  wal_len: U64,
  reserved2: U32,
  crc32c: U32,
}

pub(super) fn encode_witness(meta: [u64; 6]) -> Vec<u8> {
  let mut wire = WitnessWire {
    magic: WITNESS_MAGIC,
    version: U16::new(WITNESS_VERSION),
    reserved: U16::new(0),
    seq: U64::new(meta[0]),
    commit_lsn: U64::new(meta[1]),
    checkpoint_lsn: U64::new(meta[2]),
    manifest_gen: U64::new(meta[3]),
    wal_gen: U64::new(meta[4]),
    wal_len: U64::new(meta[5]),
    reserved2: U32::new(0),
    crc32c: U32::new(0),
  };
  let crc = crc32c(&wire.as_bytes()[..WITNESS_CRC_COVER]);
  wire.crc32c = U32::new(crc);
  wire.as_bytes().to_vec()
}

pub(super) fn decode_witness(raw: &[u8]) -> ObjResult<CatalogWitness> {
  if raw.len() != WITNESS_LEN {
    return Err(corrupt(WITNESS_LEN as u32, raw.len() as u32));
  }
  let wire =
    WitnessWire::ref_from_bytes(raw).map_err(|_| corrupt(WITNESS_LEN as u32, raw.len() as u32))?;
  if wire.magic != WITNESS_MAGIC {
    return Err(corrupt(
      u32::from_le_bytes(WITNESS_MAGIC),
      u32::from_le_bytes(wire.magic),
    ));
  }
  if wire.version.get() != WITNESS_VERSION {
    return Err(corrupt(
      u32::from(WITNESS_VERSION),
      u32::from(wire.version.get()),
    ));
  }
  if wire.reserved.get() != 0 || wire.reserved2.get() != 0 {
    return Err(corrupt(0, 1));
  }
  let want_crc = wire.crc32c.get();
  let got_crc = crc32c(&raw[..WITNESS_CRC_COVER]);
  if got_crc != want_crc {
    return Err(corrupt(want_crc, got_crc));
  }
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

/// Flushes the WAL file, dispatching through the thread-local [`WitnessFs`] when installed.
pub(super) async fn sync_wal_with_hook(file: &File, sync_policy: SyncPolicy) -> ObjResult<()> {
  if sync_policy == SyncPolicy::Buffered {
    return Ok(());
  }
  let hook = ACTIVE_WITNESS_FS.with(|slot| slot.borrow().clone());
  if let Some(fs) = hook {
    return fs.sync_wal(file, sync_policy).await;
  }
  sync_wal_file(file, sync_policy).await
}

/// Runs the named checkpoint stage hook when a thread-local [`WitnessFs`] is installed.
pub(crate) async fn run_checkpoint_hook(stage: &'static str) -> ObjResult<()> {
  let hook = ACTIVE_WITNESS_FS.with(|slot| slot.borrow().clone());
  if let Some(fs) = hook {
    return fs.on_checkpoint_stage(stage).await;
  }
  Ok(())
}

pub(super) async fn write_witness(
  file: &File,
  bytes: Vec<u8>,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let (res, _) = file.write_all_at(bytes, 0).await;
  res.map_err(map_io)?;
  sync_wal_file(file, sync_policy).await
}

/// Opens an existing fixed-size witness slot for read/write, rejecting truncated files.
pub(super) async fn open_existing_witness(path: &Path) -> ObjResult<Option<File>> {
  let file = match OpenOpt::new(hio::current_driver())
    .read(true)
    .write(true)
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

/// Loads and validates the redundant catalog witness pair, failing closed on corruption.
pub(crate) async fn load_catalog_witness(catalog_dir: &Path) -> ObjResult<Option<CatalogWitness>> {
  let w0 = read_witness_slot(&catalog_dir.join("catalog.wit.0")).await?;
  let w1 = read_witness_slot(&catalog_dir.join("catalog.wit.1")).await?;
  match (w0, w1) {
    (None, None) => Ok(None),
    (Some(w), None) | (None, Some(w)) => {
      if w.seq == 0 {
        return Err(corrupt(1, 0));
      }
      if w.seq >= 2 {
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
