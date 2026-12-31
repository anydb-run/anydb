//! Directory identity anchor (`witness.id`) validation for bound durable logs.

use std::{mem::size_of, path::Path, rc::Rc};

use crc32c_simd::crc32c;
use hio_buf::{ALIGN_4K, AlignedBuf};
use hio_fs::{AtomicSyncMode, write_atomic_with};
use hio_trait::{FsDriver, IntoPathView, OpenOpt};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U32, U64},
};

use super::{
  CKPT_FILE, CKPT_TMP_FILE, STREAM_READ_WINDOW_BYTE, WAL_FILE, map_io,
  snap::{SNAP_TMP_SUFFIX, cleanup_snapshot_files},
  stat_exists,
};
use crate::{
  codec::{WalIdentity, inspect_frame_identity},
  error::{DriverErr, DriverResult},
};

pub(super) const WITNESS_ID_FILE: &str = "witness.id";
pub(super) const WITNESS_ID_TMP_FILE: &str = "witness.id.tmp";

const WITNESS_ID_MAGIC: [u8; 4] = *b"QPXI";
const WITNESS_ID_VER: u8 = 1;
const WITNESS_ID_LEN: usize = 32;

#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
struct WitnessIdAnchor {
  magic: [u8; 4],
  ver: u8,
  reserved: [u8; 3],
  cluster_id: U64,
  replica_id: U64,
  reserved2: [u8; 4],
  crc32c: U32,
}

const _: () = assert!(size_of::<WitnessIdAnchor>() == WITNESS_ID_LEN);

struct TempFileGuard<'a, D: FsDriver> {
  driver: &'a D,
  file: Option<D::File>,
}

impl<D: FsDriver> Drop for TempFileGuard<'_, D> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      self.driver.file_drop(file);
    }
  }
}

fn encode_witness_id(identity: WalIdentity) -> DriverResult<Vec<u8>> {
  if !identity.is_bound() {
    return Err(DriverErr::InvalidState(
      "witness.id requires non-zero cluster_id and replica_id".into(),
    ));
  }
  let mut anchor = WitnessIdAnchor {
    magic: WITNESS_ID_MAGIC,
    ver: WITNESS_ID_VER,
    reserved: [0_u8; 3],
    cluster_id: U64::new(identity.cluster_id),
    replica_id: U64::new(identity.replica_id),
    reserved2: [0_u8; 4],
    crc32c: U32::ZERO,
  };
  let crc = crc32c(&anchor.as_bytes()[..28]);
  anchor.crc32c = U32::new(crc);
  Ok(anchor.as_bytes().to_vec())
}

fn decode_witness_id(bytes: &[u8]) -> DriverResult<WalIdentity> {
  if bytes.len() != WITNESS_ID_LEN {
    return Err(DriverErr::CorruptRecord(
      format!(
        "invalid witness.id length: expected {WITNESS_ID_LEN}, got {}",
        bytes.len()
      )
      .into(),
    ));
  }
  let anchor = WitnessIdAnchor::read_from_bytes(bytes)
    .map_err(|_| DriverErr::CorruptRecord("invalid witness.id layout".into()))?;
  if anchor.magic != WITNESS_ID_MAGIC {
    return Err(DriverErr::CorruptRecord("invalid witness.id magic".into()));
  }
  if anchor.ver != WITNESS_ID_VER {
    return Err(DriverErr::CorruptRecord(
      format!("unsupported witness.id version {}", anchor.ver).into(),
    ));
  }
  if anchor.reserved != [0_u8; 3] || anchor.reserved2 != [0_u8; 4] {
    return Err(DriverErr::CorruptRecord(
      "non-zero reserved bytes in witness.id".into(),
    ));
  }
  let want_crc = anchor.crc32c.get();
  let got_crc = crc32c(&bytes[..28]);
  if got_crc != want_crc {
    return Err(DriverErr::CorruptRecord(
      format!("witness.id crc mismatch: expected 0x{want_crc:08x}, got 0x{got_crc:08x}").into(),
    ));
  }
  let id = WalIdentity {
    cluster_id: anchor.cluster_id.get(),
    replica_id: anchor.replica_id.get(),
  };
  if !id.is_bound() {
    return Err(DriverErr::CorruptRecord(
      "witness.id contains unbound or half-zero identity".into(),
    ));
  }
  Ok(id)
}

async fn read_head_aligned<D: FsDriver>(driver: &D, path: &Path) -> DriverResult<Vec<u8>> {
  let abuf = AlignedBuf::try_with_cap(ALIGN_4K)
    .map_err(|_| DriverErr::Io("failed to allocate 4KiB aligned read window".into()))?;
  let file = driver
    .file_open(path.into_path_view(), OpenOpt::new().with_read(true))
    .await
    .map_err(map_io)?;
  let mut guard = TempFileGuard {
    driver,
    file: Some(file),
  };
  let read_res = match guard.file.as_ref() {
    Some(f) => {
      let (res, returned) = driver.file_read_at(f, abuf, 0).await;
      res.map(|n| returned[..n].to_vec()).map_err(map_io)
    }
    None => Err(DriverErr::InvalidState("file handle missing".into())),
  };
  let close_res = match guard.file.take() {
    Some(f) => driver.file_close(f).await.map_err(map_io),
    None => Ok(()),
  };
  let bytes = read_res?;
  close_res?;
  Ok(bytes)
}

async fn read_file_loop<D: FsDriver>(driver: &D, file: &D::File) -> DriverResult<Vec<u8>> {
  let mut abuf = AlignedBuf::try_with_cap(STREAM_READ_WINDOW_BYTE)
    .map_err(|_| DriverErr::Io("failed to allocate aligned read window".into()))?;
  let mut out = Vec::new();
  let mut off = 0_u64;
  loop {
    abuf.clear();
    let (res, returned) = driver.file_read_at(file, abuf, off).await;
    abuf = returned;
    let n = res.map_err(map_io)?;
    if n == 0 {
      break;
    }
    out.extend_from_slice(&abuf[..n]);
    off = off.saturating_add(n as u64);
  }
  Ok(out)
}

async fn read_all_aligned<D: FsDriver>(driver: &D, path: &Path) -> DriverResult<Vec<u8>> {
  let file = driver
    .file_open(path.into_path_view(), OpenOpt::new().with_read(true))
    .await
    .map_err(map_io)?;
  let mut guard = TempFileGuard {
    driver,
    file: Some(file),
  };
  let read_res = match guard.file.as_ref() {
    Some(f) => read_file_loop(driver, f).await,
    None => Err(DriverErr::InvalidState("file handle missing".into())),
  };
  let close_res = match guard.file.take() {
    Some(f) => driver.file_close(f).await.map_err(map_io),
    None => Ok(()),
  };
  let out = read_res?;
  close_res?;
  Ok(out)
}

async fn write_atomic_file<D: FsDriver>(
  driver: &Rc<D>,
  dir: &Path,
  tmp_name: &str,
  dst_name: &str,
  bytes: Vec<u8>,
) -> DriverResult<()> {
  let dst_path = dir.join(dst_name);
  write_atomic_with(
    driver,
    dst_path.as_path(),
    Some(tmp_name),
    AtomicSyncMode::Full,
    bytes,
  )
  .await
  .map_err(map_io)
}

pub(super) async fn cleanup_stale_tmps<D: FsDriver>(driver: &D, dir: &Path) -> DriverResult<()> {
  let mut unlinked = false;
  for name in [CKPT_TMP_FILE, WITNESS_ID_TMP_FILE] {
    let path = dir.join(name);
    if stat_exists(driver, &path).await? {
      driver
        .fs_unlink(path.as_path().into_path_view())
        .await
        .map_err(map_io)?;
      unlinked = true;
    }
  }
  if unlinked {
    driver
      .fs_sync_dir(dir.into_path_view())
      .await
      .map_err(map_io)?;
  }
  cleanup_snapshot_files(driver, dir, None, SNAP_TMP_SUFFIX).await?;
  Ok(())
}

async fn check_unanchored_file<D: FsDriver>(
  driver: &D,
  path: &Path,
  identity: WalIdentity,
  is_checkpoint: bool,
) -> DriverResult<()> {
  if !stat_exists(driver, path).await? {
    return Ok(());
  }
  let head = read_head_aligned(driver, path).await?;
  if head.is_empty() && !is_checkpoint {
    return Ok(());
  }
  match inspect_frame_identity(&head)? {
    None => {
      if is_checkpoint {
        Err(DriverErr::CorruptRecord(
          "corrupt or empty checkpoint without witness.id".into(),
        ))
      } else {
        Ok(())
      }
    }
    Some(disk_id) if disk_id.is_unbound() => Err(DriverErr::InvalidState(
      "legacy unbound (0,0) witness log is unsupported".into(),
    )),
    Some(disk_id) if disk_id != identity => Err(DriverErr::CorruptRecord(
      if is_checkpoint {
        "witness checkpoint identity mismatch"
      } else {
        "witness wal identity mismatch"
      }
      .into(),
    )),
    Some(_) => Ok(()),
  }
}

pub(super) async fn ensure_bound_dir_anchor<D: FsDriver>(
  driver: &Rc<D>,
  dir: &Path,
  identity: WalIdentity,
) -> DriverResult<()> {
  let id_path = dir.join(WITNESS_ID_FILE);
  if stat_exists(driver.as_ref(), &id_path).await? {
    let bytes = read_all_aligned(driver.as_ref(), &id_path).await?;
    let disk_id = decode_witness_id(&bytes)?;
    if disk_id != identity {
      return Err(DriverErr::CorruptRecord(
        "witness directory identity mismatch".into(),
      ));
    }
    return Ok(());
  }
  check_unanchored_file(driver.as_ref(), &dir.join(CKPT_FILE), identity, true).await?;
  check_unanchored_file(driver.as_ref(), &dir.join(WAL_FILE), identity, false).await?;
  let anchor_bytes = encode_witness_id(identity)?;
  write_atomic_file(
    driver,
    dir,
    WITNESS_ID_TMP_FILE,
    WITNESS_ID_FILE,
    anchor_bytes,
  )
  .await
}

pub(super) async fn verify_dir_anchor_on_load<D: FsDriver>(
  driver: &D,
  dir: &Path,
  identity: WalIdentity,
  require_anchor: bool,
) -> DriverResult<()> {
  let id_path = dir.join(WITNESS_ID_FILE);
  if stat_exists(driver, &id_path).await? {
    let bytes = read_all_aligned(driver, &id_path).await?;
    let disk_id = decode_witness_id(&bytes)?;
    if disk_id != identity {
      return Err(DriverErr::CorruptRecord(
        "witness directory identity mismatch".into(),
      ));
    }
  } else if require_anchor {
    return Err(DriverErr::InvalidState(
      "missing witness.id anchor in bound durable log".into(),
    ));
  }
  Ok(())
}
