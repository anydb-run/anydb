//! Catalog-to-volume identity binding (`vol_bind.bin`) and `VolBackend` mount resolution.

use core::str::from_utf8;
use std::{
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolKind, VolStore};
use crc32c_simd::crc32c;
use hio::fs::{
  metadata as hio_metadata, open_opt, read as hio_read, remove_file, rename as hio_rename,
  sync_dir, write as hio_write,
};

use crate::{
  catalog::{CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_WAL_FILE},
  cfg::{DiskCfg, probe_raw_or_dir},
  seg_io::{DEFAULT_SEG_BYTES, guard_and_format_superblock, map_vol_err, read_superblocks},
  seg_proto::{SUPERBLOCK_GUARD_SIZE, Superblock},
  store::{DiskObjStore, map_io},
  vol::{DirSegVol, RawBlockVol, VolBackend, dir::DEFAULT_DIR_INIT_BYTES},
};

const SEGMENTS_DIR: &str = "segments";
const BLOCK_ALIGN_FALLBACK: u32 = 4096;
const CATALOG_VOL_BIND_FILE: &str = "vol_bind.bin";
const CATALOG_VOL_BIND_TMP_FILE: &str = "vol_bind.bin.tmp";
const VOL_BIND_MAGIC: [u8; 8] = *b"ANYDBVB1";
const VOL_BIND_VERSION: u32 = 1;
const VOL_BIND_HEAD_LEN: usize = 8 + 4 + 1 + 3 + 16 + 8 + 4;

pub(crate) struct VolBinding {
  pub(crate) vol_kind: VolKind,
  pub(crate) vol_uuid: [u8; 16],
  pub(crate) seg_bytes: u64,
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
  let path_len = u32::try_from(path_bytes.len())
    .map_err(|_| ObjErr::InvalidArg("raw volume path too long".into()))?;
  let mut buf = Vec::with_capacity(VOL_BIND_HEAD_LEN + path_bytes.len() + 4);
  buf.extend_from_slice(&VOL_BIND_MAGIC);
  buf.extend_from_slice(&VOL_BIND_VERSION.to_le_bytes());
  buf.push(bind.vol_kind.tag());
  buf.extend_from_slice(&[0u8; 3]);
  buf.extend_from_slice(&bind.vol_uuid);
  buf.extend_from_slice(&bind.seg_bytes.to_le_bytes());
  buf.extend_from_slice(&path_len.to_le_bytes());
  buf.extend_from_slice(path_bytes);
  let crc = crc32c(&buf);
  buf.extend_from_slice(&crc.to_le_bytes());
  Ok(buf)
}

fn decode_vol_binding(raw: &[u8]) -> ObjResult<VolBinding> {
  if raw.len() < VOL_BIND_HEAD_LEN + 4 {
    return Err(ObjErr::Corrupt {
      expected: (VOL_BIND_HEAD_LEN + 4) as u32,
      actual: raw.len() as u32,
    });
  }
  if raw[..8] != VOL_BIND_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes([
        VOL_BIND_MAGIC[0],
        VOL_BIND_MAGIC[1],
        VOL_BIND_MAGIC[2],
        VOL_BIND_MAGIC[3],
      ]),
      actual: u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
    });
  }
  let ver = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  if ver != VOL_BIND_VERSION {
    return Err(ObjErr::Corrupt {
      expected: VOL_BIND_VERSION,
      actual: ver,
    });
  }
  let payload_end = raw.len() - 4;
  let want_crc = u32::from_le_bytes([
    raw[payload_end],
    raw[payload_end + 1],
    raw[payload_end + 2],
    raw[payload_end + 3],
  ]);
  let got_crc = crc32c(&raw[..payload_end]);
  if got_crc != want_crc {
    return Err(ObjErr::Corrupt {
      expected: want_crc,
      actual: got_crc,
    });
  }
  let vol_kind = VolKind::from_tag(raw[12]).ok_or(ObjErr::Corrupt {
    expected: 1,
    actual: u32::from(raw[12]),
  })?;
  let mut vol_uuid = [0u8; 16];
  vol_uuid.copy_from_slice(&raw[16..32]);
  let seg_bytes = u64::from_le_bytes([
    raw[32], raw[33], raw[34], raw[35], raw[36], raw[37], raw[38], raw[39],
  ]);
  let path_len = u32::from_le_bytes([raw[40], raw[41], raw[42], raw[43]]) as usize;
  let expected_total = VOL_BIND_HEAD_LEN
    .checked_add(path_len)
    .and_then(|v| v.checked_add(4))
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: raw.len() as u32,
    })?;
  if raw.len() != expected_total {
    return Err(ObjErr::Corrupt {
      expected: expected_total as u32,
      actual: raw.len() as u32,
    });
  }
  let raw_path = if path_len == 0 {
    None
  } else {
    let s = from_utf8(&raw[VOL_BIND_HEAD_LEN..VOL_BIND_HEAD_LEN + path_len]).map_err(|_| {
      ObjErr::Corrupt {
        expected: 0,
        actual: path_len as u32,
      }
    })?;
    Some(PathBuf::from(s))
  };
  Ok(VolBinding {
    vol_kind,
    vol_uuid,
    seg_bytes,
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
      || path_exists_async(&catalog_dir.join(CATALOG_WAL_FILE)).await?,
  )
}

pub(crate) async fn load_or_format_bound_superblock<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  fresh_uuid: [u8; 16],
  seg_bytes: u64,
  raw_path: Option<&Path>,
) -> ObjResult<(Superblock, u64)> {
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
    Some((existing, next_slot)) => {
      if let Some(ref bind) = existing_bind {
        if bind.vol_uuid != existing.vol_uuid {
          return Err(ObjErr::Backend(
            "volume UUID mismatch against bound catalog metadata".into(),
          ));
        }
        if bind.seg_bytes != existing.seg_bytes.get() {
          return Err(ObjErr::Backend(
            "volume segment stride mismatch against bound catalog metadata".into(),
          ));
        }
      } else {
        let new_bind = VolBinding {
          vol_kind: vol.vol_kind(),
          vol_uuid: existing.vol_uuid,
          seg_bytes: existing.seg_bytes.get(),
          raw_path: raw_path.map(Path::to_path_buf),
        };
        write_vol_binding(catalog_dir, &new_bind).await?;
      }
      Ok((existing, next_slot))
    }
    None => {
      if existing_bind.is_some() {
        return Err(ObjErr::Backend(
          "bound volume superblock missing; refusing to format over existing catalog".into(),
        ));
      }
      let (sb, next_slot) = guard_and_format_superblock(vol, fresh_uuid, seg_bytes).await?;
      let new_bind = VolBinding {
        vol_kind: vol.vol_kind(),
        vol_uuid: sb.vol_uuid,
        seg_bytes: sb.seg_bytes.get(),
        raw_path: raw_path.map(Path::to_path_buf),
      };
      write_vol_binding(catalog_dir, &new_bind).await?;
      Ok((sb, next_slot))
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

  /// Opens with an explicit optional raw-block path and segment stride.
  ///
  /// When `raw_dev` is `Some(path)`, strictly pins to `RawBlockVol` at `path` and returns any
  /// device/capacity/binding error directly without falling back to `DirSegVol`. When `raw_dev`
  /// is `None`, reopens any already-bound volume strictly or runs initial zero-config probing
  /// falling back to `DirSegVol` under `cfg.root/segments` when no `/dev/anydb/raw*` is writable.
  pub async fn open_with_raw_probe(
    cfg: DiskCfg,
    raw_dev: Option<&Path>,
    seg_bytes: u64,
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

    let effective_stride = if let Some(ref bind) = existing_bind {
      bind.seg_bytes
    } else {
      match hio_read(seg_dir.join("stride.u64")).await {
        Ok(b) if b.len() == 8 => {
          u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
        }
        _ => seg_bytes,
      }
    };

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

    let (vol, raw_path_for_bind) = match kind {
      VolKind::RawBlock => {
        let raw = RawBlockVol::open(&target).await.map_err(map_vol_err)?;
        (VolBackend::Raw(raw), Some(target))
      }
      _ => {
        let dir_vol = DirSegVol::open(
          &seg_dir,
          BLOCK_ALIGN_FALLBACK,
          effective_stride,
          DEFAULT_DIR_INIT_BYTES.max(SUPERBLOCK_GUARD_SIZE as u64 + effective_stride),
        )
        .await
        .map_err(map_vol_err)?;
        hio_write(seg_dir.join("stride.u64"), &effective_stride.to_le_bytes())
          .await
          .map_err(map_io)?;
        (VolBackend::Dir(dir_vol), None)
      }
    };
    Self::open_with_vol_and_seg_inner(cfg, vol, effective_stride, raw_path_for_bind.as_deref())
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
