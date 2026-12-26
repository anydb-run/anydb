//! Catalog-to-volume identity binding (`vol_bind.bin`) and `VolBackend` mount resolution.

use core::{mem::size_of, str::from_utf8};
use std::{
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolKind, VolStore};
use hio::fs::{
  metadata as hio_metadata, open_opt, read as hio_read, remove_file, rename as hio_rename, sync_dir,
};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_MAN_FILE, CATALOG_WAL_FILE,
    format::{decode_frame, encode_frame},
  },
  cfg::{DiskCfg, probe_raw_or_dir},
  seg_io::{DEFAULT_SEG_BYTES, guard_and_format_superblock, map_vol_err, read_superblocks},
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, Superblock},
  store::{DiskObjStore, map_io},
  vol::{DirCacheMode, DirSegVol, RawBlockVol, VolBackend, dir::DEFAULT_DIR_INIT_BYTES},
};

const SEGMENTS_DIR: &str = "segments";
const BLOCK_ALIGN_FALLBACK: u32 = 4096;
const CATALOG_VOL_BIND_FILE: &str = "vol_bind.bin";
const CATALOG_VOL_BIND_TMP_FILE: &str = "vol_bind.bin.tmp";
const VOL_BIND_MAGIC: [u8; 4] = *b"CVOL";
const VOL_BIND_VERSION: u16 = 3;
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
    vol_kind: bind.vol_kind.tag(),
    cluster_uuid: bind.cluster_uuid,
    vol_uuid: bind.vol_uuid,
  };
  let mut payload = Vec::with_capacity(VOL_BIND_BODY_HEAD_LEN + path_bytes.len());
  payload.extend_from_slice(head.as_bytes());
  payload.extend_from_slice(path_bytes);
  encode_frame(VOL_BIND_MAGIC, VOL_BIND_VERSION, &payload)
}

fn decode_vol_binding(raw: &[u8]) -> ObjResult<VolBinding> {
  let payload = decode_frame(raw, VOL_BIND_MAGIC, VOL_BIND_VERSION)?;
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
  match hio_read(path).await {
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
  let tmp_path = catalog_dir.join(CATALOG_VOL_BIND_TMP_FILE);
  let dst_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
  let file = open_opt()
    .write(true)
    .create(true)
    .truncate(true)
    .open(&tmp_path)
    .await
    .map_err(map_io)?;
  let (w_res, _) = file.write_all_at(encoded, 0).await;
  if let Err(e) = w_res {
    let _ = file.close().await;
    let _ = remove_file(&tmp_path).await;
    return Err(map_io(e));
  }
  if let Err(e) = file.sync_all().await {
    let _ = file.close().await;
    let _ = remove_file(&tmp_path).await;
    return Err(map_io(e));
  }
  file.close().await.map_err(map_io)?;
  hio_rename(&tmp_path, &dst_path).await.map_err(map_io)?;
  sync_dir(catalog_dir).await.map_err(map_io)?;
  Ok(())
}

async fn path_exists_async(path: &Path) -> ObjResult<bool> {
  match hio_metadata(path).await {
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
  let file = match open_opt().read(true).open(path).await {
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

/// Discovers formatted `seg_bytes` directly from superblock replicas inside `seg_dir`.
async fn probe_dir_seg_bytes(seg_dir: &Path, fallback: u64) -> ObjResult<u64> {
  let mut last_corrupt: Option<ObjErr> = None;
  let seg0 = seg_dir.join("seg_000000.dat");
  for off in SUPERBLOCK_SLOT_OFFSETS {
    match try_read_sb_at_file(&seg0, off).await {
      Ok(Some(sb)) => return Ok(sb.seg_bytes.get()),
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
      Ok(Some(sb)) => return Ok(sb.seg_bytes.get()),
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
  Ok(fallback)
}

pub(crate) async fn reject_unbound_existing_catalog(catalog_dir: &Path) -> ObjResult<()> {
  let bind_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
  let existing_bind = read_vol_binding(&bind_path).await?;
  if existing_bind.is_none() && has_existing_catalog(catalog_dir).await? {
    return Err(ObjErr::Backend(
      "existing catalog missing volume binding; refusing to claim or format volume".into(),
    ));
  }
  Ok(())
}

async fn has_existing_catalog(catalog_dir: &Path) -> ObjResult<bool> {
  Ok(
    path_exists_async(&catalog_dir.join(CATALOG_IDX_FILE)).await?
      || path_exists_async(&catalog_dir.join(CATALOG_MAN_FILE)).await?
      || path_exists_async(&catalog_dir.join(CATALOG_WAL_FILE)).await?,
  )
}

pub(crate) struct BindIdentity<'a> {
  pub(crate) expected_cluster_uuid: Option<[u8; 16]>,
  pub(crate) fresh_cluster_uuid: [u8; 16],
  pub(crate) fresh_vol_uuid: [u8; 16],
  pub(crate) seg_bytes: u64,
  pub(crate) raw_path: Option<&'a Path>,
}

pub(crate) async fn load_or_format_bound_superblock<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  ident: BindIdentity<'_>,
) -> ObjResult<Superblock> {
  let BindIdentity {
    expected_cluster_uuid,
    fresh_cluster_uuid,
    fresh_vol_uuid,
    seg_bytes,
    raw_path,
  } = ident;
  let bind_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
  let existing_bind = read_vol_binding(&bind_path).await?;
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

  if existing_bind.is_none() && has_existing_catalog(catalog_dir).await? {
    return Err(ObjErr::Backend(
      "existing catalog missing volume binding; refusing to claim or format volume".into(),
    ));
  }

  match read_superblocks(vol).await? {
    Some(existing) => {
      if let Some(expected_cluster) = expected_cluster_uuid
        && existing.cluster_uuid != expected_cluster
      {
        return Err(ObjErr::Backend(
          "cluster UUID mismatch: refusing to mount foreign cluster volume".into(),
        ));
      }
      if let Some(ref bind) = existing_bind {
        if bind.cluster_uuid != existing.cluster_uuid {
          return Err(ObjErr::Backend(
            "cluster UUID mismatch against bound catalog metadata".into(),
          ));
        }
        if bind.vol_uuid != existing.vol_uuid {
          return Err(ObjErr::Backend(
            "volume UUID mismatch against bound catalog metadata".into(),
          ));
        }
      } else {
        let new_bind = VolBinding {
          vol_kind: vol.vol_kind(),
          cluster_uuid: existing.cluster_uuid,
          vol_uuid: existing.vol_uuid,
          raw_path: raw_path.map(Path::to_path_buf),
        };
        write_vol_binding(catalog_dir, &new_bind).await?;
      }
      Ok(existing)
    }
    None => {
      if existing_bind.is_some() {
        return Err(ObjErr::Backend(
          "bound volume superblock missing; refusing to format over existing catalog".into(),
        ));
      }
      let cluster_uuid = match expected_cluster_uuid {
        Some(uuid) => uuid,
        None => fresh_cluster_uuid,
      };
      let sb = guard_and_format_superblock(vol, cluster_uuid, fresh_vol_uuid, seg_bytes).await?;
      let new_bind = VolBinding {
        vol_kind: vol.vol_kind(),
        cluster_uuid: sb.cluster_uuid,
        vol_uuid: sb.vol_uuid,
        raw_path: raw_path.map(Path::to_path_buf),
      };
      write_vol_binding(catalog_dir, &new_bind).await?;
      Ok(sb)
    }
  }
}

impl DiskObjStore<VolBackend> {
  /// Opens or initializes the store, honoring any existing catalog volume binding or running
  /// initial zero-config discovery (`/dev/anydb/raw*` -> `DirSegVol` fallback).
  pub async fn open(cfg: DiskCfg) -> ObjResult<Self> {
    Self::open_with_raw_probe(cfg, None, DEFAULT_SEG_BYTES).await
  }

  /// Opens or initializes the store pinned to an explicit raw block device or image file.
  pub async fn open_raw(cfg: DiskCfg, raw_dev: &Path) -> ObjResult<Self> {
    Self::open_with_raw_probe(cfg, Some(raw_dev), DEFAULT_SEG_BYTES).await
  }

  /// Opens or initializes the store pinned to a raw block device and verified against `cluster_uuid`.
  pub async fn open_raw_in_cluster(
    cfg: DiskCfg,
    raw_dev: &Path,
    cluster_uuid: [u8; 16],
  ) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(
      cfg,
      Some(raw_dev),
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
    Self::open_with_raw_probe_cluster(cfg, raw_dev, seg_bytes, None, DirCacheMode::DirectPreferred)
      .await
  }

  /// Opens with an explicit directory segment page-cache policy (`DirCacheMode`).
  pub async fn open_with_dir_cache_mode(
    cfg: DiskCfg,
    raw_dev: Option<&Path>,
    seg_bytes: u64,
    cache_mode: DirCacheMode,
  ) -> ObjResult<Self> {
    Self::open_with_raw_probe_cluster(cfg, raw_dev, seg_bytes, None, cache_mode).await
  }

  async fn open_with_raw_probe_cluster(
    cfg: DiskCfg,
    raw_dev: Option<&Path>,
    seg_bytes: u64,
    expected_cluster_uuid: Option<[u8; 16]>,
    dir_cache_mode: DirCacheMode,
  ) -> ObjResult<Self> {
    let seg_dir = cfg.root.join(SEGMENTS_DIR);
    let catalog_dir = cfg.root.join(CATALOG_DIR);
    let bind_path = catalog_dir.join(CATALOG_VOL_BIND_FILE);
    let existing_bind = read_vol_binding(&bind_path).await?;
    if existing_bind.is_none() && has_existing_catalog(&catalog_dir).await? {
      return Err(ObjErr::Backend(
        "existing catalog missing volume binding; refusing to claim or format volume".into(),
      ));
    }

    let (kind, target) = match (raw_dev, existing_bind.as_ref()) {
      (Some(path), Some(bind)) => {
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
      (Some(path), None) => probe_raw_or_dir(Some(path), &seg_dir),
      (None, Some(bind)) => match bind.vol_kind {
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
      (None, None) => {
        if path_exists_async(&seg_dir).await? {
          (VolKind::DirSeg, seg_dir.clone())
        } else {
          probe_raw_or_dir(None, &seg_dir)
        }
      }
    };

    let (vol, raw_path_for_bind, effective_stride) = match kind {
      VolKind::RawBlock => {
        let raw = RawBlockVol::open(&target).await.map_err(map_vol_err)?;
        (VolBackend::Raw(raw), Some(target), seg_bytes)
      }
      _ => {
        let probed_stride = if path_exists_async(&seg_dir).await? {
          probe_dir_seg_bytes(&seg_dir, seg_bytes).await?
        } else {
          seg_bytes
        };
        let dir_vol = DirSegVol::open_with_cache_mode(
          &seg_dir,
          BLOCK_ALIGN_FALLBACK,
          probed_stride,
          DEFAULT_DIR_INIT_BYTES.max(SUPERBLOCK_GUARD_SIZE as u64 + probed_stride),
          dir_cache_mode,
        )
        .await
        .map_err(map_vol_err)?;
        (VolBackend::Dir(dir_vol), None, probed_stride)
      }
    };
    Self::open_with_vol_and_seg_inner(
      cfg,
      vol,
      effective_stride,
      raw_path_for_bind.as_deref(),
      expected_cluster_uuid,
    )
    .await
  }

  /// Shrinks backing storage to `target_bytes`, evacuating live tail records and reclaiming space.
  pub async fn shrink_to(&self, target_bytes: u64) -> ObjResult<()> {
    self.shrink_to_generic(target_bytes).await?;
    self
      .vol
      .shrink_capacity(target_bytes)
      .await
      .map_err(map_vol_err)?;
    Ok(())
  }
}
