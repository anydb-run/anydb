//! Raw block device discovery and per-core NVMe I/O budget helpers (`IF135`).

use std::path::PathBuf;

use hio_fs::metadata;

use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{DEFAULT_NVME_IO_BUDGET_COST, RawDevCache},
};

pub(super) struct RawDriveSpec {
  pub(super) meta_dir: PathBuf,
  pub(super) dev_path: PathBuf,
}

pub(super) async fn resolve_raw_drive_specs(
  cfg: &DaemonCfg,
  raw_cache: &RawDevCache,
) -> Result<Option<Vec<RawDriveSpec>>> {
  let raw_li = if let Some(init) = &cfg.node.raw_init {
    // Only prepare_new may classify approved devices. Never probe for
    // alternatives or fall back to a directory when a path has changed.
    init
      .device_li
      .iter()
      .map(|(path, ..)| path.clone())
      .collect()
  } else if cfg.node.nvme_li.is_empty() {
    return Ok(None);
  } else {
    let mut raw = Vec::new();
    for nvme in &cfg.node.nvme_li {
      // A cache miss also describes a missing mount. Never create a directory
      // in place of an inaccessible configured drive.
      let stat = metadata(&*hio::current_driver(), &nvme.path)
        .await
        .map_err(|err| {
          Error::Invalid(format!(
            "configured storage target `{}` unavailable: {err}",
            nvme.path.display()
          ))
        })?;
      if !stat.is_dir {
        raw.push(nvme.path.clone());
      } else if raw_cache.is_raw_dev_path(&nvme.path) {
        return Err(Error::Invalid(format!(
          "raw target `{}` changed to a directory",
          nvme.path.display()
        )));
      }
    }
    if raw.is_empty() {
      return Ok(None);
    }
    if raw.len() != cfg.node.nvme_li.len() {
      return Err(Error::Invalid(String::from(
        "cannot mix raw and directory storage targets",
      )));
    }
    raw
  };
  let data_dir = cfg.engine.shared.data_dir.as_ref().ok_or_else(|| {
    Error::Invalid(String::from(
      "role-obj raw block drives require data_dir for catalog metadata",
    ))
  })?;
  Ok(Some(
    raw_li
      .into_iter()
      .enumerate()
      .map(|(id, dev_path)| {
        let name = if id == 0 {
          String::from("obj-core-0")
        } else {
          format!("obj-core-0-d{id}")
        };
        RawDriveSpec {
          meta_dir: data_dir.join(name),
          dev_path,
        }
      })
      .collect(),
  ))
}

pub(super) fn is_raw_layout(cfg: &DaemonCfg, raw_cache: &RawDevCache) -> Option<usize> {
  if let Some(init) = &cfg.node.raw_init {
    return Some(init.device_li.len());
  }
  if cfg.node.nvme_li.is_empty() {
    return None;
  }
  cfg
    .node
    .nvme_li
    .iter()
    .any(|d| raw_cache.is_raw_dev_path(&d.path))
    .then_some(cfg.node.nvme_li.len())
}

/// Computes the per-core shared object I/O budget capacity from the mounted local drive group.
pub(super) fn local_obj_io_budget_cost(cfg: &DaemonCfg, cache: &RawDevCache) -> u64 {
  let sum = cfg
    .node
    .nvme_li
    .iter()
    .map(|nvme| nvme.io_budget_cost.max(1))
    .fold(0_u64, u64::saturating_add);
  if sum > 0 {
    return sum;
  }
  match is_raw_layout(cfg, cache) {
    Some(raw_cnt) => DEFAULT_NVME_IO_BUDGET_COST
      .saturating_mul(raw_cnt as u64)
      .max(1),
    None => DEFAULT_NVME_IO_BUDGET_COST,
  }
}
