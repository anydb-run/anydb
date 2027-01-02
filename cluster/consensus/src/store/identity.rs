//! Directory identity anchor (`witness.id`) validation using `AnyFrame v1` (`QPXI`).

use std::{path::Path, rc::Rc};

use anyframe::{
  ANYFRAME_HDR_LEN, ChecksumAlg, CompAlg, EncAlg, FrameSpec, INCOMPAT_CANONICAL_STRICT,
  decode_frame, encode_frame,
};
use hio_buf::{ALIGN_4K, AlignedBuf};
use hio_fs::{AtomicSyncMode, write_atomic_with};
use hio_trait::{FsDriver, IntoPathView, OpenOpt};

use super::{
  CKPT_FILE, CKPT_TMP_FILE, WAL_FILE, map_io,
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
const WITNESS_ID_VER: u16 = 1;
const WITNESS_ID_PAYLOAD_LEN: usize = 16;
const WITNESS_ID_LEN: usize = ANYFRAME_HDR_LEN + WITNESS_ID_PAYLOAD_LEN;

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
  let mut payload = [0_u8; WITNESS_ID_PAYLOAD_LEN];
  payload[..8].copy_from_slice(&identity.cluster_id.to_le_bytes());
  payload[8..16].copy_from_slice(&identity.replica_id.to_le_bytes());
  let spec = FrameSpec {
    magic: WITNESS_ID_MAGIC,
    format_ver: WITNESS_ID_VER,
    checksum_alg: ChecksumAlg::Crc32c,
    comp_alg: CompAlg::Raw,
    enc_alg: EncAlg::None,
    ext_hdr_words: 0,
    compat_flags: 0,
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
  };
  encode_frame(spec, &payload)
    .map_err(|err| DriverErr::CorruptRecord(format!("witness.id encode failed: {err}").into()))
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
  let frame = decode_frame(
    bytes,
    Some(WITNESS_ID_MAGIC),
    INCOMPAT_CANONICAL_STRICT,
    WITNESS_ID_PAYLOAD_LEN,
  )
  .map_err(|err| DriverErr::CorruptRecord(format!("invalid witness.id frame: {err}").into()))?;
  if frame.hdr.format_ver != WITNESS_ID_VER {
    return Err(DriverErr::CorruptRecord(
      format!("unsupported witness.id version {}", frame.hdr.format_ver).into(),
    ));
  }
  let payload: &[u8; WITNESS_ID_PAYLOAD_LEN] = frame
    .payload
    .try_into()
    .map_err(|_| DriverErr::CorruptRecord("invalid witness.id payload length".into()))?;
  let cluster_id = u64::from_le_bytes(
    payload[..8]
      .try_into()
      .map_err(|_| DriverErr::CorruptRecord("invalid witness.id cluster_id".into()))?,
  );
  let replica_id = u64::from_le_bytes(
    payload[8..16]
      .try_into()
      .map_err(|_| DriverErr::CorruptRecord("invalid witness.id replica_id".into()))?,
  );
  let id = WalIdentity {
    cluster_id,
    replica_id,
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
    let bytes = read_head_aligned(driver.as_ref(), &id_path).await?;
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
    let bytes = read_head_aligned(driver, &id_path).await?;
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
