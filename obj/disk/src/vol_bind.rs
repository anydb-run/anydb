//! Catalog-to-volume identity binding (`vol_bind.bin`) and `VolBackend` mount resolution.

use core::{mem::size_of, str::from_utf8};
use std::{
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolKind, VolStore};
use anyframe::{FrameSpec, decode_frame, encode_frame};
use hio_buf::io_align;
use hio_fs::{
  AtomicSyncMode, OpenOpt, metadata as hio_metadata, read as hio_read, write_atomic_with,
};
use hio_trait::FileStat;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_LOCK_FILE, CATALOG_MAN_FILE, CATALOG_WAL_FILE,
    CatalogLsm,
  },
  cfg::{DEFAULT_RAW_DEV_DIR, DiskCfg, probe_raw_or_dir},
  seg_io::{
    DEFAULT_SEG_BYTES, check_volume_identity, guard_and_format_superblock,
    guard_and_format_superblock_aligned, map_vol_err, read_superblocks, repair_superblocks,
    verify_empty_image, verify_empty_image_aligned, verify_format_header,
  },
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, Superblock, SuperblockQuorum},
  store::{DiskObjStore, map_io},
  vol::{
    AlignedVolStore, DirCacheMode, DirSegVol, RawBlockVol, VolBackend,
    dir::{DEFAULT_DIR_INIT_BYTES, DEFAULT_DIR_INIT_SEGS},
  },
};

mod group;
mod inspect;
mod repair;
pub use group::PreparedRawVolumes;
pub use inspect::InspectedVolKeys;
pub(crate) use inspect::{inspect_dir_keys_readonly, inspect_vol_keys_readonly};
pub use repair::{OfflineRepairReport, OfflineVolumeRepair, repair_raw_offline};

pub(crate) const fn default_dir_init_cap(seg_bytes: u64) -> u64 {
  let multi_seg =
    (SUPERBLOCK_GUARD_SIZE as u64).saturating_add(seg_bytes.saturating_mul(DEFAULT_DIR_INIT_SEGS));
  if multi_seg > DEFAULT_DIR_INIT_BYTES {
    multi_seg
  } else {
    DEFAULT_DIR_INIT_BYTES
  }
}

const SEGMENTS_DIR: &str = "segments";
const BLOCK_ALIGN_FALLBACK: u32 = 4096;
const CATALOG_VOL_BIND_FILE: &str = "vol_bind.bin";
const CATALOG_VOL_BIND_TMP_FILE: &str = "vol_bind.bin.tmp";
const VOL_BIND_MAGIC: [u8; 4] = *b"CVOL";
const VOL_BIND_VERSION: u16 = 4;
const VOL_BIND_MAX_BYTES: usize = 64 * 1024;
const VOL_BIND_BODY_HEAD_LEN: usize = size_of::<VolBindWireHead>();

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct VolBindWireHead {
  vol_kind: u8,
  cluster_uuid: [u8; 16],
  vol_uuid: [u8; 16],
}

const _: [(); 1] = [(); (size_of::<VolBindWireHead>() == 33) as usize];

#[derive(PartialEq, Eq)]
pub(crate) struct VolBinding {
  pub(crate) vol_kind: VolKind,
  pub(crate) cluster_uuid: [u8; 16],
  pub(crate) vol_uuid: [u8; 16],
  pub(crate) raw_path: Option<PathBuf>,
}

fn encode_vol_binding(bind: &VolBinding) -> ObjResult<Vec<u8>> {
  let path_bytes = match &bind.raw_path {
    Some(p) => p
      .to_str()
      .ok_or_else(|| ObjErr::InvalidArg("non-utf8 raw volume path".into()))?
      .as_bytes(),
    None => &[],
  };
  let head = VolBindWireHead {
    vol_kind: bind.vol_kind as u8,
    cluster_uuid: bind.cluster_uuid,
    vol_uuid: bind.vol_uuid,
  };
  let mut payload = Vec::with_capacity(VOL_BIND_BODY_HEAD_LEN + path_bytes.len());
  payload.extend_from_slice(head.as_bytes());
  payload.extend_from_slice(path_bytes);
  encode_frame(FrameSpec::raw(VOL_BIND_MAGIC, VOL_BIND_VERSION), &payload)
    .map_err(|err| ObjErr::Backend(format!("encode CVOL failed: {err}").into()))
}

fn decode_vol_binding(raw: &[u8]) -> ObjResult<VolBinding> {
  let frame =
    decode_frame(raw, Some(VOL_BIND_MAGIC), 0, VOL_BIND_MAX_BYTES).map_err(|err| match err {
      anyframe::Error::UnknownIncompatFlags(flags) => {
        ObjErr::Protocol(format!("unsupported CVOL incompat_flags={flags:#x}").into())
      }
      _ => ObjErr::Corrupt {
        expected: u32::from(VOL_BIND_VERSION),
        actual: 0,
      },
    })?;
  if frame.hdr.format_ver != VOL_BIND_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(VOL_BIND_VERSION),
      actual: u32::from(frame.hdr.format_ver),
    });
  }
  let payload = frame.payload;
  if payload.len() < VOL_BIND_BODY_HEAD_LEN {
    return Err(ObjErr::Corrupt {
      expected: VOL_BIND_BODY_HEAD_LEN as u32,
      actual: payload.len().min(u32::MAX as usize) as u32,
    });
  }
  let head = VolBindWireHead::ref_from_bytes(&payload[..VOL_BIND_BODY_HEAD_LEN]).map_err(|_| {
    ObjErr::Corrupt {
      expected: VOL_BIND_BODY_HEAD_LEN as u32,
      actual: payload.len().min(u32::MAX as usize) as u32,
    }
  })?;
  let vol_kind = VolKind::from_tag(head.vol_kind).ok_or(ObjErr::Corrupt {
    expected: 1,
    actual: u32::from(head.vol_kind),
  })?;
  let path_bytes = &payload[VOL_BIND_BODY_HEAD_LEN..];
  let raw_path = if path_bytes.is_empty() {
    None
  } else {
    let s = from_utf8(path_bytes).map_err(|_| ObjErr::Corrupt {
      expected: 0,
      actual: path_bytes.len().min(u32::MAX as usize) as u32,
    })?;
    Some(PathBuf::from(s))
  };
  Ok(VolBinding {
    vol_kind,
    cluster_uuid: head.cluster_uuid,
    vol_uuid: head.vol_uuid,
    raw_path,
  })
}

async fn read_vol_binding(path: &Path) -> ObjResult<Option<VolBinding>> {
  match hio_read(&crate::current_driver_obj()?, path).await {
    Ok(bytes) => decode_vol_binding(&bytes).map(Some),
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == StdErrorKind::NotFound {
        Ok(None)
      } else {
        Err(ObjErr::Io(Box::new(io)))
      }
    }
  }
}

async fn write_vol_binding(catalog_dir: &Path, bind: &VolBinding) -> ObjResult<()> {
  let encoded = encode_vol_binding(bind)?;
  let dst_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
  let driver = crate::current_driver_obj()?;
  write_atomic_with(
    &driver,
    &dst_path,
    Some(CATALOG_VOL_BIND_TMP_FILE),
    AtomicSyncMode::Full,
    encoded,
  )
  .await
  .map_err(map_io)
}

async fn path_exists_async(path: &Path) -> ObjResult<bool> {
  match hio_metadata(&*crate::current_driver_obj()?, path).await {
    Ok(_) => Ok(true),
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == StdErrorKind::NotFound {
        Ok(false)
      } else {
        Err(ObjErr::Io(Box::new(io)))
      }
    }
  }
}

async fn try_read_sb_at_file(path: &Path, off: u64) -> ObjResult<Option<Superblock>> {
  let file = match OpenOpt::new(crate::current_driver_obj()?)
    .read(true)
    .open(path)
    .await
  {
    Ok(f) => f,
    Err(e) if e.kind() == StdErrorKind::NotFound => return Ok(None),
    Err(e) => return Err(map_io(e)),
  };
  let stat = match file.stat().await {
    Ok(s) => s,
    Err(e) => {
      let _ = file.close().await;
      if e.kind() == StdErrorKind::NotFound {
        return Ok(None);
      }
      return Err(map_io(e));
    }
  };
  if stat.size < off.saturating_add(256) {
    file.close().await.map_err(map_io)?;
    return Ok(None);
  }
  let (res, buf) = file.read_exact_at(vec![0_u8; 256], off).await;
  let close_res = file.close().await;
  match res {
    Ok(()) => {}
    Err(e) if e.kind() == StdErrorKind::UnexpectedEof => {
      close_res.map_err(map_io)?;
      return Ok(None);
    }
    Err(e) => return Err(map_io(e)),
  }
  close_res.map_err(map_io)?;
  if buf.iter().all(|&b| b == 0) {
    return Ok(None);
  }
  Superblock::decode(&buf)
    .map(Some)
    .map_err(|_| ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    })
}

/// Reopen using the formatted stride and alignment, even after a cache-mode change.
async fn probe_dir_layout(seg_dir: &Path) -> ObjResult<Option<(u64, u32)>> {
  let mut last_corrupt: Option<ObjErr> = None;
  let seg0 = seg_dir.join("seg_000000.dat");
  for off in SUPERBLOCK_SLOT_OFFSETS {
    match try_read_sb_at_file(&seg0, off).await {
      Ok(Some(sb)) => return Ok(Some((sb.seg_bytes.get(), sb.block_align.get()))),
      Ok(None) => {}
      Err(err @ ObjErr::Io(_)) => return Err(err),
      Err(err) => {
        last_corrupt.get_or_insert(err);
      }
    }
  }
  // When `seg_bytes < 512 KiB`, superblock slot offsets land at offset 0 of later segment files.
  for seg_idx in [1_u64, 2, 3, 4, 5, 6, 8, 10, 12, 16] {
    let path = seg_dir.join(format!("seg_{seg_idx:06}.dat"));
    match try_read_sb_at_file(&path, 0).await {
      Ok(Some(sb)) => return Ok(Some((sb.seg_bytes.get(), sb.block_align.get()))),
      Ok(None) => {}
      Err(err @ ObjErr::Io(_)) => return Err(err),
      Err(err) => {
        last_corrupt.get_or_insert(err);
      }
    }
  }
  if let Some(err) = last_corrupt {
    return Err(err);
  }
  Ok(None)
}

async fn catalog_binding(catalog_dir: &Path) -> ObjResult<Option<VolBinding>> {
  let bind_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
  let existing_bind = read_vol_binding(&bind_path).await?;
  if existing_bind.is_none() && has_existing_catalog(catalog_dir).await? {
    return Err(ObjErr::Backend(
      "existing catalog missing volume binding; refusing to claim or format volume".into(),
    ));
  }
  Ok(existing_bind)
}

async fn has_existing_catalog(catalog_dir: &Path) -> ObjResult<bool> {
  Ok(
    path_exists_async(&catalog_dir.join(CATALOG_IDX_FILE)).await?
      || path_exists_async(&catalog_dir.join(CATALOG_MAN_FILE)).await?
      || path_exists_async(&catalog_dir.join(CATALOG_WAL_FILE)).await?,
  )
}

fn gen_v4_uuid(label: &str) -> ObjResult<[u8; 16]> {
  let mut id = [0u8; 16];
  getrandom::fill(&mut id)
    .map_err(|e| ObjErr::Backend(format!("getrandom failed for {label}: {e}").into()))?;
  id[6] = (id[6] & 0x0f) | 0x40;
  id[8] = (id[8] & 0x3f) | 0x80;
  Ok(id)
}

pub(crate) struct BindIdentity {
  expected_cluster_uuid: Option<[u8; 16]>,
  seg_bytes: u64,
  init_raw_path: Option<PathBuf>,
  empty_verified: bool,
  group: Option<group::GroupCheck>,
}

impl BindIdentity {
  pub(crate) fn new(
    seg_bytes: u64,
    init_raw_path: Option<PathBuf>,
    expected_cluster_uuid: Option<[u8; 16]>,
  ) -> Self {
    Self {
      expected_cluster_uuid,
      seg_bytes,
      init_raw_path,
      empty_verified: false,
      group: None,
    }
  }
}

// The server can forward auto-discovered paths as explicit targets.
fn eligible_image(path: &Path, stat: FileStat, capacity: u64) -> bool {
  !path.starts_with(DEFAULT_RAW_DEV_DIR)
    && path.to_str().is_some()
    && stat.is_file
    && stat.size == capacity
}

// Do not create a catalog or lock file for a rejected raw mount. The definitive
// check happens under the catalog lock, using the same open volume.
pub(crate) async fn preflight_mount<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: &mut BindIdentity,
) -> ObjResult<()> {
  if ident.group.is_some() || ident.empty_verified {
    // The whole group or volume was already verified before consuming handles.
    return Ok(());
  }
  // Existing catalogs can be checked under the lock without creating files.
  if path_exists_async(&catalog_dir.join(CATALOG_LOCK_FILE)).await? {
    return Ok(());
  }
  if vol.vol_kind() == VolKind::RawBlock {
    if inspect_mount(catalog_dir, vol, ident).await?.is_none() {
      verify_empty_image(vol, ident.seg_bytes).await?;
      ident.empty_verified = true;
    }
  } else {
    catalog_binding(catalog_dir).await?;
    check_manifest(catalog_dir).await?;
  }
  Ok(())
}

pub(crate) async fn preflight_mount_aligned<V: AlignedVolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: &mut BindIdentity,
) -> ObjResult<()> {
  if ident.group.is_some() || ident.empty_verified {
    return Ok(());
  }
  if path_exists_async(&catalog_dir.join(CATALOG_LOCK_FILE)).await? {
    return Ok(());
  }
  if vol.vol_kind() == VolKind::RawBlock {
    if inspect_mount(catalog_dir, vol, ident).await?.is_none() {
      let mut scan_buf = None;
      verify_empty_image_aligned(vol, ident.seg_bytes, &mut scan_buf, || false).await?;
      ident.empty_verified = true;
    }
  } else {
    catalog_binding(catalog_dir).await?;
    check_manifest(catalog_dir).await?;
  }
  Ok(())
}

async fn check_manifest(catalog_dir: &Path) -> ObjResult<()> {
  if !path_exists_async(&catalog_dir.join(CATALOG_MAN_FILE)).await?
    && path_exists_async(catalog_dir).await?
  {
    CatalogLsm::check_unmanifested(catalog_dir).await?;
  }
  Ok(())
}

async fn inspect_mount<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: &BindIdentity,
) -> ObjResult<Option<SuperblockQuorum>> {
  let existing_bind = catalog_binding(catalog_dir).await?;
  if let Some(ref bind) = existing_bind
    && bind.vol_kind != vol.vol_kind()
  {
    return Err(ObjErr::Backend(
      format!(
        "volume kind mismatch: catalog bound to {:?}, attempted {:?}",
        bind.vol_kind,
        vol.vol_kind()
      )
      .into(),
    ));
  }

  // Reject an ambiguous catalog before repair, binding or orphan cleanup.
  check_manifest(catalog_dir).await?;

  let quorum = read_superblocks(vol).await?;
  if let Some(group) = &ident.group {
    group.check(existing_bind.as_ref(), quorum.as_ref(), vol.capacity_byte())?;
  }
  if let Some(existing) = &quorum {
    if let Some(expected_cluster) = ident.expected_cluster_uuid
      && existing.sb.cluster_uuid != expected_cluster
    {
      return Err(ObjErr::Backend(
        "cluster UUID mismatch: refusing to mount foreign cluster volume".into(),
      ));
    }
    let bind = existing_bind.ok_or_else(|| {
      ObjErr::Backend("existing volume missing catalog binding; refusing to claim volume".into())
    })?;
    check_volume_identity(&existing.sb, bind.cluster_uuid, bind.vol_uuid)?;
  } else if existing_bind.is_some() {
    return Err(ObjErr::Backend(
      "bound volume superblock missing; refusing to format over existing catalog".into(),
    ));
  } else if vol.vol_kind() == VolKind::RawBlock && ident.init_raw_path.is_none() {
    // Preserve precise foreign-format diagnostics for unbound targets.
    verify_format_header(vol).await?;
    return Err(ObjErr::Backend(
      "automatic raw volume initialization refused; only explicit regular images are eligible"
        .into(),
    ));
  }
  Ok(quorum)
}

pub(crate) async fn load_or_format_bound_superblock<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: BindIdentity,
) -> ObjResult<(Superblock, bool)> {
  if let Some(quorum) = inspect_mount(catalog_dir, vol, &ident).await? {
    return repair_superblocks(vol, quorum).await.map(|sb| (sb, false));
  }
  let cluster_uuid = match ident.expected_cluster_uuid {
    Some(uuid) => uuid,
    None => gen_v4_uuid("cluster_uuid")?,
  };
  let sb = guard_and_format_superblock(
    vol,
    cluster_uuid,
    gen_v4_uuid("vol_uuid")?,
    ident.seg_bytes,
    ident.empty_verified,
  )
  .await?;
  let new_bind = VolBinding {
    vol_kind: vol.vol_kind(),
    cluster_uuid: sb.cluster_uuid,
    vol_uuid: sb.vol_uuid,
    raw_path: ident.init_raw_path,
  };
  write_vol_binding(catalog_dir, &new_bind).await?;
  Ok((sb, true))
}

pub(crate) async fn load_or_format_bound_superblock_aligned<V: AlignedVolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: BindIdentity,
) -> ObjResult<(Superblock, bool)> {
  if let Some(quorum) = inspect_mount(catalog_dir, vol, &ident).await? {
    return repair_superblocks(vol, quorum).await.map(|sb| (sb, false));
  }
  let cluster_uuid = match ident.expected_cluster_uuid {
    Some(uuid) => uuid,
    None => gen_v4_uuid("cluster_uuid")?,
  };
  let sb = guard_and_format_superblock_aligned(
    vol,
    cluster_uuid,
    gen_v4_uuid("vol_uuid")?,
    ident.seg_bytes,
    ident.empty_verified,
  )
  .await?;
  let new_bind = VolBinding {
    vol_kind: vol.vol_kind(),
    cluster_uuid: sb.cluster_uuid,
    vol_uuid: sb.vol_uuid,
    raw_path: ident.init_raw_path,
  };
  write_vol_binding(catalog_dir, &new_bind).await?;
  Ok((sb, true))
}

enum MountSource<'a> {
  Directory,
  Probe(Option<&'a Path>),
}

impl DiskObjStore<VolBackend> {
  /// Opens or initializes the store, honoring any existing catalog volume binding or falling
  /// back to a directory-backed `DirSegVol` without probing `/dev/anydb/raw*`.
  pub async fn open(cfg: DiskCfg) -> ObjResult<Self> {
    Self::open_with_raw_probe(cfg, None, DEFAULT_SEG_BYTES).await
  }

  /// Opens only a directory-backed store, rejecting any raw volume binding.
  /// This never probes raw devices or follows an old raw device path.
  pub async fn open_dir(cfg: DiskCfg) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(
      cfg,
      MountSource::Directory,
      DEFAULT_SEG_BYTES,
      None,
      DirCacheMode::DirectPreferred,
    )
    .await
  }

  /// Opens a bound raw volume. Only an explicitly named, entirely zero regular
  /// image outside the discovery directory can be initialized here.
  pub async fn open_raw(cfg: DiskCfg, raw_dev: &Path) -> ObjResult<Self> {
    Self::open_with_raw_probe(cfg, Some(raw_dev), DEFAULT_SEG_BYTES).await
  }

  /// Like [`Self::open_raw`], also requiring the given cluster identity.
  pub async fn open_raw_in_cluster(
    cfg: DiskCfg,
    raw_dev: &Path,
    cluster_uuid: [u8; 16],
  ) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(
      cfg,
      MountSource::Probe(Some(raw_dev)),
      DEFAULT_SEG_BYTES,
      Some(cluster_uuid),
      DirCacheMode::DirectPreferred,
    )
    .await
  }

  /// Opens with an explicit optional raw-block path and segment stride.
  pub async fn open_with_raw_probe(
    cfg: DiskCfg,
    raw_dev: Option<&Path>,
    seg_bytes: u64,
  ) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(
      cfg,
      MountSource::Probe(raw_dev),
      seg_bytes,
      None,
      DirCacheMode::DirectPreferred,
    )
    .await
  }

  /// Opens with an explicit directory segment page-cache policy (`DirCacheMode`).
  pub async fn open_with_dir_cache_mode(
    cfg: DiskCfg,
    raw_dev: Option<&Path>,
    seg_bytes: u64,
    cache_mode: DirCacheMode,
  ) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(
      cfg,
      MountSource::Probe(raw_dev),
      seg_bytes,
      None,
      cache_mode,
    )
    .await
  }

  async fn open_with_raw_probe_cluster(
    cfg: DiskCfg,
    source: MountSource<'_>,
    seg_bytes: u64,
    expected_cluster_uuid: Option<[u8; 16]>,
    dir_cache_mode: DirCacheMode,
  ) -> ObjResult<Self> {
    cfg.validate()?;
    let seg_dir = cfg.root.join(SEGMENTS_DIR);
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    let existing_bind = catalog_binding(&catalog_dir).await?;

    let explicit = matches!(source, MountSource::Probe(Some(_)));
    let (kind, target) = match (source, existing_bind.as_ref()) {
      (MountSource::Directory, binding) => {
        if binding.is_some_and(|b| b.vol_kind != VolKind::DirSeg) {
          return Err(ObjErr::Backend(
            "volume kind mismatch: expected directory store".into(),
          ));
        }
        (VolKind::DirSeg, seg_dir.clone())
      }
      (MountSource::Probe(Some(path)), Some(bind)) => {
        if bind.vol_kind != VolKind::RawBlock {
          return Err(ObjErr::Backend(
            format!(
              "volume kind mismatch: catalog bound to {:?}, attempted explicit raw path `{}`",
              bind.vol_kind,
              path.display()
            )
            .into(),
          ));
        }
        probe_raw_or_dir(Some(path), &seg_dir)
      }
      (MountSource::Probe(Some(path)), None) => probe_raw_or_dir(Some(path), &seg_dir),
      (MountSource::Probe(None), Some(bind)) => match bind.vol_kind {
        VolKind::RawBlock => {
          let bound_path = bind.raw_path.clone().ok_or_else(|| {
            ObjErr::Backend("bound raw volume missing recorded device path".into())
          })?;
          (VolKind::RawBlock, bound_path)
        }
        VolKind::DirSeg => (VolKind::DirSeg, seg_dir.clone()),
        VolKind::Mem => {
          return Err(ObjErr::Backend(
            "catalog bound to in-memory volume; reopen with DiskObjStore::open_with_vol".into(),
          ));
        }
      },
      (MountSource::Probe(None), None) => (VolKind::DirSeg, seg_dir.clone()),
    };

    let (vol, init_raw_path, effective_stride) = match kind {
      VolKind::RawBlock => {
        let raw = RawBlockVol::open(&target).await.map_err(map_vol_err)?;
        let can_initialize = explicit
          && existing_bind.is_none()
          && eligible_image(
            &target,
            raw.opened_stat().await.map_err(map_vol_err)?,
            raw.capacity_byte(),
          );
        (
          VolBackend::Raw(raw),
          can_initialize.then_some(target),
          seg_bytes,
        )
      }
      _ => {
        let layout = if path_exists_async(&seg_dir).await? {
          probe_dir_layout(&seg_dir).await?
        } else {
          None
        };
        let (probed_stride, align) = layout.unwrap_or_else(|| {
          let align = if dir_cache_mode == DirCacheMode::StrictDirect {
            io_align() as u32
          } else {
            BLOCK_ALIGN_FALLBACK
          };
          (seg_bytes, align)
        });
        let dir_vol = DirSegVol::open_with_cache_mode(
          &seg_dir,
          align,
          probed_stride,
          default_dir_init_cap(probed_stride),
          dir_cache_mode,
        )
        .await
        .map_err(map_vol_err)?;
        (VolBackend::Dir(dir_vol), None, probed_stride)
      }
    };
    Self::open_with_aligned_vol_inner(
      cfg,
      vol,
      BindIdentity::new(effective_stride, init_raw_path, expected_cluster_uuid),
    )
    .await
  }
}
