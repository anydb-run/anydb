//! Append-only fixed-size region cache with FIFO whole-region reclamation.

use std::{
  cell::RefCell,
  io::Error as StdIoError,
  path::{Path, PathBuf},
  rc::Rc,
};

use hio::fs::{create_dir_all, open_opt};
use ihash::{HashMap, HashMapExt};
use thiserror::Error;

use crate::format::{
  ENTRY_HDR_LEN, REGION_HDR_LEN, crc32, decode_entry_hdr, decode_region_hdr, encode_entry,
  encode_region_hdr,
};

const MIN_REGION_CNT: usize = 2;
const MIN_REGION_BYTE: u64 = 4096;

/// Errors produced by [`RegionCache`] initialization or unrecoverable I/O.
#[derive(Debug, Error)]
pub enum DiskCacheErr {
  /// Region count or byte size violated lower bounds.
  #[error("invalid region cache configuration")]
  InvalidCfg,
  /// Entry exceeded the capacity of a single region.
  #[error("entry exceeds single region byte capacity")]
  EntryTooLarge,
  /// Underlying filesystem error.
  #[error("disk cache io error: {0}")]
  Io(#[from] Box<StdIoError>),
}

/// Convenience result alias for disk cache operations.
pub type DiskCacheResult<T> = Result<T, DiskCacheErr>;

/// Configuration for [`RegionCache`].
#[derive(Debug, Clone)]
pub struct RegionCfg {
  /// Directory storing `region_XXXX.acache` files.
  pub root: PathBuf,
  /// Number of fixed-size regions (must be `>= 2`).
  pub region_cnt: usize,
  /// Maximum bytes per region file (must be `>= 4096`).
  pub region_byte: u64,
}

impl RegionCfg {
  /// Builds a validated configuration with default bounds checked on `open`.
  pub fn new(root: impl Into<PathBuf>, region_cnt: usize, region_byte: u64) -> Self {
    Self {
      root: root.into(),
      region_cnt,
      region_byte,
    }
  }
}

#[derive(Clone, Copy)]
struct Slot {
  region_id: usize,
  epoch: u64,
  off: u64,
}

struct RegionMeta {
  epoch: u64,
  write_off: u64,
}

struct CacheState {
  region_li: Vec<RegionMeta>,
  index: HashMap<Box<[u8]>, Slot>,
  active_id: usize,
  next_gen: u64,
  evicted_region_cnt: u64,
}

/// Single-threaded append-only region cache treating corruption as cold misses.
#[derive(Clone)]
pub struct RegionCache {
  cfg: Rc<RegionCfg>,
  state: Rc<RefCell<CacheState>>,
}

fn map_io(err: impl Into<StdIoError>) -> DiskCacheErr {
  DiskCacheErr::Io(Box::new(err.into()))
}

impl RegionCache {
  /// Opens existing region files and rebuilds the compact in-memory index.
  pub async fn open(cfg: RegionCfg) -> DiskCacheResult<Self> {
    if cfg.region_cnt < MIN_REGION_CNT || cfg.region_byte < MIN_REGION_BYTE {
      return Err(DiskCacheErr::InvalidCfg);
    }
    create_dir_all(&cfg.root).await.map_err(map_io)?;

    let mut region_li = Vec::with_capacity(cfg.region_cnt);
    let mut replay_order = Vec::new();
    let mut max_gen = 0_u64;

    for id in 0..cfg.region_cnt {
      let path = region_path(&cfg.root, id);
      let epoch_opt = read_region_epoch(&path).await;
      let epoch = epoch_opt.unwrap_or(0);
      if epoch > max_gen {
        max_gen = epoch;
      }
      if epoch > 0 {
        replay_order.push((epoch, id));
      }
      region_li.push(RegionMeta {
        epoch,
        write_off: REGION_HDR_LEN as u64,
      });
    }

    replay_order.sort_by_key(|&(epoch, id)| (epoch, id));
    let mut index = HashMap::new();
    let mut active_id = 0_usize;

    for &(epoch, id) in &replay_order {
      let path = region_path(&cfg.root, id);
      let end_off = scan_region_into_index(&path, id, epoch, cfg.region_byte, &mut index).await;
      region_li[id].write_off = end_off;
      active_id = id;
    }

    let next_gen = if max_gen == 0 {
      init_region(&region_path(&cfg.root, 0), 1).await?;
      region_li[0].epoch = 1;
      region_li[0].write_off = REGION_HDR_LEN as u64;
      active_id = 0;
      2
    } else {
      max_gen.saturating_add(1)
    };

    Ok(Self {
      cfg: Rc::new(cfg),
      state: Rc::new(RefCell::new(CacheState {
        region_li,
        index,
        active_id,
        next_gen,
        evicted_region_cnt: 0,
      })),
    })
  }

  /// Number of live indexed keys across valid regions.
  pub fn len(&self) -> usize {
    self.state.borrow().index.len()
  }

  /// Returns `true` when no valid entries are indexed.
  pub fn is_empty(&self) -> bool {
    self.state.borrow().index.is_empty()
  }

  /// Number of whole-region FIFO reclamations performed since `open`.
  pub fn evicted_region_cnt(&self) -> u64 {
    self.state.borrow().evicted_region_cnt
  }

  /// Appends `(key, val)` to the active region, reclaiming the next region when full.
  pub async fn put(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    let frame = encode_entry(key, val).ok_or(DiskCacheErr::EntryTooLarge)?;
    let frame_len = frame.len() as u64;
    if (REGION_HDR_LEN as u64).saturating_add(frame_len) > self.cfg.region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }

    let (region_id, epoch, off) = {
      let reclaim = {
        let mut state = self.state.borrow_mut();
        let cur_id = state.active_id;
        let cur_off = state.region_li[cur_id].write_off;
        if cur_off.saturating_add(frame_len) > self.cfg.region_byte {
          let next_id = (cur_id + 1) % self.cfg.region_cnt;
          let next_gen = state.next_gen;
          state.next_gen = next_gen.saturating_add(1);
          Ok((next_id, next_gen))
        } else {
          Err((cur_id, state.region_li[cur_id].epoch, cur_off))
        }
      };

      match reclaim {
        Ok((next_id, next_gen)) => {
          self.reclaim_region(next_id, next_gen).await?;
          let mut state = self.state.borrow_mut();
          state.active_id = next_id;
          state.region_li[next_id] = RegionMeta {
            epoch: next_gen,
            write_off: REGION_HDR_LEN as u64,
          };
          (next_id, next_gen, REGION_HDR_LEN as u64)
        }
        Err(cur) => cur,
      }
    };

    let path = region_path(&self.cfg.root, region_id);
    let file = open_opt()
      .write(true)
      .create(true)
      .open(&path)
      .await
      .map_err(map_io)?;
    let (res, _) = file.write_all_at(frame, off).await;
    res.map_err(map_io)?;
    file.close().await.map_err(map_io)?;

    let mut state = self.state.borrow_mut();
    if state.region_li[region_id].epoch == epoch {
      state.region_li[region_id].write_off = off.saturating_add(frame_len);
      state.index.insert(
        key.into(),
        Slot {
          region_id,
          epoch,
          off,
        },
      );
    }
    Ok(())
  }

  /// Reads `key`, silently returning `Ok(None)` on missing, reclaimed, or corrupt frames.
  pub async fn get(&self, key: &[u8]) -> DiskCacheResult<Option<Vec<u8>>> {
    let slot = {
      let state = self.state.borrow();
      let Some(&slot) = state.index.get(key) else {
        return Ok(None);
      };
      if state.region_li[slot.region_id].epoch != slot.epoch {
        drop(state);
        self.state.borrow_mut().index.remove(key);
        return Ok(None);
      }
      slot
    };

    let path = region_path(&self.cfg.root, slot.region_id);
    let Ok(file) = open_opt().read(true).open(&path).await else {
      self.state.borrow_mut().index.remove(key);
      return Ok(None);
    };
    let (hdr_res, hdr_buf) = file.read_exact_at(vec![0_u8; ENTRY_HDR_LEN], slot.off).await;
    if hdr_res.is_err() {
      let _ = file.close().await;
      self.state.borrow_mut().index.remove(key);
      return Ok(None);
    }
    let Some(hdr) = decode_entry_hdr(&hdr_buf) else {
      let _ = file.close().await;
      self.state.borrow_mut().index.remove(key);
      return Ok(None);
    };
    let body_len = (hdr.key_len as usize).saturating_add(hdr.val_len as usize);
    let body_off = slot.off.saturating_add(ENTRY_HDR_LEN as u64);
    let (body_res, body_buf) = file.read_exact_at(vec![0_u8; body_len], body_off).await;
    let _ = file.close().await;
    if body_res.is_err() {
      self.state.borrow_mut().index.remove(key);
      return Ok(None);
    }
    let k_end = hdr.key_len as usize;
    if &body_buf[..k_end] != key || crc32(&body_buf[k_end..]) != hdr.val_crc {
      self.state.borrow_mut().index.remove(key);
      return Ok(None);
    }
    Ok(Some(body_buf[k_end..].to_vec()))
  }

  async fn reclaim_region(&self, region_id: usize, new_gen: u64) -> DiskCacheResult<()> {
    let path = region_path(&self.cfg.root, region_id);
    init_region(&path, new_gen).await?;
    let mut state = self.state.borrow_mut();
    let old_epoch = state.region_li[region_id].epoch;
    if old_epoch > 0 {
      state
        .index
        .retain(|_, slot| !(slot.region_id == region_id && slot.epoch == old_epoch));
      state.evicted_region_cnt = state.evicted_region_cnt.saturating_add(1);
    }
    Ok(())
  }
}

fn region_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache"))
}

async fn init_region(path: &PathBuf, epoch: u64) -> DiskCacheResult<()> {
  let file = open_opt()
    .write(true)
    .create(true)
    .truncate(true)
    .open(path)
    .await
    .map_err(map_io)?;
  let hdr = encode_region_hdr(epoch);
  let (res, _) = file.write_all_at(hdr.to_vec(), 0).await;
  res.map_err(map_io)?;
  file.close().await.map_err(map_io)?;
  Ok(())
}

async fn read_region_epoch(path: &PathBuf) -> Option<u64> {
  let file = open_opt().read(true).open(path).await.ok()?;
  let (res, buf) = file.read_exact_at(vec![0_u8; REGION_HDR_LEN], 0).await;
  let _ = file.close().await;
  if res.is_err() {
    return None;
  }
  decode_region_hdr(&buf)
}

async fn scan_region_into_index(
  path: &PathBuf,
  region_id: usize,
  epoch: u64,
  region_byte: u64,
  index: &mut HashMap<Box<[u8]>, Slot>,
) -> u64 {
  let Ok(file) = open_opt().read(true).open(path).await else {
    return REGION_HDR_LEN as u64;
  };
  let Ok(stat) = file.stat().await else {
    let _ = file.close().await;
    return REGION_HDR_LEN as u64;
  };
  let max_off = stat.size.min(region_byte);
  let mut off = REGION_HDR_LEN as u64;

  while off.saturating_add(ENTRY_HDR_LEN as u64) <= max_off {
    let (res, hdr_buf) = file.read_exact_at(vec![0_u8; ENTRY_HDR_LEN], off).await;
    if res.is_err() {
      break;
    }
    let Some(hdr) = decode_entry_hdr(&hdr_buf) else {
      break;
    };
    let Some(frame_len) = hdr.frame_len() else {
      break;
    };
    if off.saturating_add(frame_len) > max_off {
      break;
    }
    let (k_res, key_buf) = file
      .read_exact_at(
        vec![0_u8; hdr.key_len as usize],
        off.saturating_add(ENTRY_HDR_LEN as u64),
      )
      .await;
    if k_res.is_err() {
      break;
    }
    index.insert(
      key_buf.into_boxed_slice(),
      Slot {
        region_id,
        epoch,
        off,
      },
    );
    off = off.saturating_add(frame_len);
  }
  let _ = file.close().await;
  off
}
