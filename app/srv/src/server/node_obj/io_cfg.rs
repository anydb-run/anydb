//! Per-core I/O scheduling context sizing for local storage roles.

use hio::rt::CoreIoCtxCfg;

#[cfg(feature = "role-obj")]
use super::raw_dev::is_raw_layout;
use crate::{
  config::DaemonCfg,
  role::{DEFAULT_NVME_IO_BUDGET_COST, RawDevCache, ResolvedRoles},
};

/// Computes per-core [`CoreIoCtxCfg`] using explicit [`RawDevCache`] (`IF135`).
#[must_use]
pub fn core_io_ctx_cfg_for_core_with_cache(
  cfg: &DaemonCfg,
  core_idx: usize,
  total_cores: usize,
  roles: ResolvedRoles,
  raw_cache: Option<&RawDevCache>,
) -> CoreIoCtxCfg {
  #[cfg(not(feature = "role-obj"))]
  let _ = raw_cache;
  let mut out = CoreIoCtxCfg::new();
  let cores = total_cores.max(1);
  if !roles.uses_local_disk() {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = 0;
    return out;
  }
  if !roles.obj {
    // Consensus-only storage touches disk on core 0 only (`HioFsDurableLog`).
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = if core_idx == 0 { 32 } else { 0 };
    return out;
  }
  #[cfg(feature = "role-obj")]
  if let Some(raw_cnt) = raw_cache.map_or_else(
    || is_raw_layout(cfg, &RawDevCache::default()),
    |c| is_raw_layout(cfg, c),
  ) {
    if core_idx == 0 {
      let sum = cfg
        .node
        .nvme_li
        .iter()
        .map(|d| d.io_budget_cost.max(1))
        .sum::<u64>();
      out.sched_max_cost = if cfg.node.nvme_li.is_empty() {
        DEFAULT_NVME_IO_BUDGET_COST.saturating_mul(raw_cnt as u64)
      } else {
        sum
      }
      .max(1);
      out.fixed_buf_slots = 32 * raw_cnt.min(4);
    } else {
      let base = cfg
        .node
        .nvme_li
        .first()
        .map_or(DEFAULT_NVME_IO_BUDGET_COST, |d| d.io_budget_cost);
      out.sched_max_cost = base.saturating_div(cores as u64).max(1);
      out.fixed_buf_slots = 0;
    }
    return out;
  }
  let dev_cnt = cfg.node.nvme_li.len();
  if dev_cnt == 0 {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = 32;
    return out;
  }
  if cfg.node.nvme_li.first().is_some_and(|d| d.ec_m > 0) {
    out.sched_max_cost = if core_idx == 0 {
      cfg
        .node
        .nvme_li
        .iter()
        .map(|d| d.io_budget_cost.max(1))
        .sum::<u64>()
        .max(1)
    } else {
      cfg.node.nvme_li[0]
        .io_budget_cost
        .saturating_div(cores as u64)
        .max(1)
    };
    out.fixed_buf_slots = if core_idx == 0 {
      32 * dev_cnt.min(4)
    } else {
      0
    };
    return out;
  }
  let drive_idx = core_idx % dev_cnt;
  let sharing = (0..cores)
    .filter(|i| i % dev_cnt == drive_idx)
    .count()
    .max(1);
  out.sched_max_cost = cfg.node.nvme_li[drive_idx]
    .io_budget_cost
    .saturating_div(sharing as u64)
    .max(1);
  out.fixed_buf_slots = 32;
  out
}

/// Computes per-core [`CoreIoCtxCfg`] from the actual mounted NVMe subset on `core_idx` (`IF135`).
#[must_use]
pub fn core_io_ctx_cfg_for_core(
  cfg: &DaemonCfg,
  core_idx: usize,
  total_cores: usize,
  roles: ResolvedRoles,
) -> CoreIoCtxCfg {
  core_io_ctx_cfg_for_core_with_cache(cfg, core_idx, total_cores, roles, None)
}
