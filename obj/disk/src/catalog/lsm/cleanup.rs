//! Leftover `.tmp`, orphan LSM segment, and orphan segment-table cleanup under catalog lock.

use std::{
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::ObjResult;
use hio_fs::{read_dir, remove_file};
use ihash::HashSet;

use super::{CatalogLsm, map_io};
use crate::{catalog::seg_log::parse_seg_table_gen, current_driver_obj, try_current_driver};

#[inline]
pub(super) fn parse_lsm_seg_name(name: &str) -> Option<u64> {
  name
    .strip_prefix("lsm_")?
    .strip_suffix(".idx")?
    .parse::<u64>()
    .ok()
}

#[inline]
fn parse_lsm_tmp_name(name: &str) -> Option<u64> {
  let inner = name.strip_prefix("lsm_")?.strip_suffix(".idx.tmp")?;
  inner.split('.').next()?.parse::<u64>().ok()
}

#[inline]
fn is_staged_compact_tmp_name(name: &str) -> bool {
  let Some(inner) = name
    .strip_prefix("lsm_")
    .and_then(|s| s.strip_suffix(".idx.tmp"))
  else {
    return false;
  };
  let Some((gen_part, tag)) = inner.split_once('.') else {
    return false;
  };
  let Some((pid_part, seq_part)) = tag.strip_prefix('c').and_then(|t| t.split_once('_')) else {
    return false;
  };
  gen_part.parse::<u64>().is_ok()
    && pid_part.parse::<u32>().is_ok()
    && seq_part.parse::<u64>().is_ok()
}

/// Removes stale `.tmp` artifacts (and orphaned `lsm_*.idx`/`seg_table.*` files when solo) under `catalog.lock`.
///
/// Any `lsm_<gen>.idx` or `lsm_<gen>.idx.tmp` whose generation is in `pinned_seg_gens` is preserved.
pub(crate) async fn clean_catalog_leftovers(
  catalog_dir: &Path,
  lsm: &CatalogLsm,
  pinned_seg_gens: &HashSet<u64>,
  remove_orphan_lsm: bool,
) -> ObjResult<()> {
  let entries = read_dir(&*current_driver_obj()?, catalog_dir)
    .await
    .map_err(map_io)?;
  let keep_seg_snap = lsm.seg_snap_gen();
  for entry in entries {
    if entry.is_dir {
      continue;
    }
    let Some(name) = entry.name_str() else {
      continue;
    };
    let is_pinned_tmp = parse_lsm_tmp_name(name).is_some_and(|g| pinned_seg_gens.contains(&g));
    // In shared mode another live handle may be writing a staged compaction temp file unlocked.
    let preserve_shared_compact_tmp = !remove_orphan_lsm && is_staged_compact_tmp_name(name);
    let is_orphan_idx = remove_orphan_lsm
      && parse_lsm_seg_name(name).is_some_and(|seg_gen| {
        !lsm.contains_seg_gen(seg_gen) && !pinned_seg_gens.contains(&seg_gen)
      });
    let is_orphan_seg_tab = remove_orphan_lsm
      && parse_seg_table_gen(name).is_some_and(|snap_gen| snap_gen != keep_seg_snap);
    let should_remove = (name.ends_with(".tmp") && !is_pinned_tmp && !preserve_shared_compact_tmp)
      || is_orphan_idx
      || is_orphan_seg_tab;
    if !should_remove {
      continue;
    }
    match remove_file(&*current_driver_obj()?, &catalog_dir.join(name)).await {
      Ok(()) => {}
      Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
      Err(err) => return Err(map_io(err)),
    }
  }
  Ok(())
}

pub(crate) async fn remove_segment_files_best_effort(paths: &[PathBuf]) {
  let Some(driver) = try_current_driver() else {
    return;
  };
  for path in paths {
    match remove_file(&*driver, path).await {
      Ok(()) => {}
      Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
      Err(_err) => {}
    }
  }
}
