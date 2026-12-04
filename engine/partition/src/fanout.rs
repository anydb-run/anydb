//! Bounded append fan-out and range-aligned ordered early stop.
//!
//! A pruned `Append` plan can contain thousands of partitions. [`AppendPlan`]
//! slices the plan into windows no larger than [`FanoutBudget::max_in_flight`]
//! and hands each window to the host, so the number of concurrent TiKV
//! coprocessor requests is bounded independently of the partition count.
//!
//! When the query orders by the range partition key, [`OrderedAppendPlan`]
//! scans partitions in key order and stops as soon as `LIMIT` rows are
//! collected, without touching later partitions.

use anydb_base::{ColId, KeyRange};
use anydb_flow::{AdaptiveWindow, WindowCfg};

use crate::{
  error::{Error, Result},
  host::{PartitionHost, ScanOrder, ScanPartOutcome, ScanReq, ScanRow},
  scheme::{PartPred, PartitionScheme, PartitionStrategy, PrunedPart},
};

/// Cooperative concurrency budget of one append fan-out.
pub struct FanoutBudget {
  window: AdaptiveWindow,
}

impl FanoutBudget {
  /// Builds a budget from a flow-control window configuration.
  pub fn new(cfg: WindowCfg) -> Self {
    Self {
      window: AdaptiveWindow::new(cfg),
    }
  }

  /// Balanced default: eight concurrent partition scans.
  pub fn balanced() -> Self {
    Self::new(WindowCfg::new())
  }

  /// Maximum number of scans a host may run at once.
  pub fn max_in_flight(&self) -> usize {
    self.window.limit().max(1)
  }

  /// Current coprocessor page size.
  pub fn paging_size(&self) -> u32 {
    self.window.paging_size()
  }

  /// Applies one TiKV health sample to the window.
  pub fn record_health(&self, slow_score: u32, rtt_us: u64) {
    self.window.record_feedback(slow_score, rtt_us);
  }
}

impl Default for FanoutBudget {
  fn default() -> Self {
    Self::balanced()
  }
}

/// A pruned set of partitions to scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendPlan {
  /// Leaves produced by pruning.
  pub part_li: Vec<PrunedPart>,
}

impl AppendPlan {
  /// Builds a plan from pruned leaves.
  pub fn new(part_li: Vec<PrunedPart>) -> Self {
    Self { part_li }
  }

  /// Windows of at most `max_in_flight` partitions.
  pub fn window_iter(&self, max_in_flight: usize) -> impl Iterator<Item = &[PrunedPart]> {
    self.part_li.chunks(max_in_flight.max(1))
  }

  /// Runs every window through [`PartitionHost::scan_window`].
  pub async fn execute<H: PartitionHost>(
    &self,
    host: &H,
    budget: &FanoutBudget,
    template: &ScanReq,
  ) -> Result<AppendOutcome> {
    let max_in_flight = budget.max_in_flight();
    let mut part_li = Vec::with_capacity(self.part_li.len());
    let mut window_cnt = 0_usize;
    for window in self.window_iter(max_in_flight) {
      let req_li = window
        .iter()
        .map(|part| ScanReq {
          phys_table_id: part.phys_table_id,
          ..template.clone()
        })
        .collect();
      let out_li = host.scan_window(req_li).await?;
      if out_li.len() != window.len() {
        return Err(Error::Host(
          "scan_window returned the wrong number of partition outcomes",
        ));
      }
      window_cnt += 1;
      part_li.extend(out_li);
    }
    let row_cnt = part_li.iter().map(|out| out.row_li.len()).sum();
    Ok(AppendOutcome {
      part_li,
      window_cnt,
      row_cnt,
    })
  }
}

/// Result of one bounded append fan-out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOutcome {
  /// One outcome per pruned partition, in plan order.
  pub part_li: Vec<ScanPartOutcome>,
  /// Number of windows the host executed.
  pub window_cnt: usize,
  /// Total rows returned.
  pub row_cnt: usize,
}

/// Ordered append plan for `ORDER BY <partition key>, ... LIMIT n`.
///
/// The plan is only valid when no residual predicate can discard a fetched
/// row; a filter applied after the scan would make an early stop return fewer
/// than `LIMIT` matching rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedAppendPlan {
  /// Leaves in the order they must be scanned.
  pub part_li: Vec<PrunedPart>,
  /// Direction the host must use inside each partition.
  pub order: ScanOrder,
  /// Maximum rows to collect.
  pub limit: u32,
}

impl OrderedAppendPlan {
  /// Builds an ordered plan when the ordering aligns with range bounds.
  ///
  /// Returns `None` when the scheme is not flat range partitioning, when the
  /// pruned set contains the default partition, or when `order_col_li` does not
  /// start with the complete partition key.
  pub fn try_new(
    scheme: &PartitionScheme,
    part_li: Vec<PrunedPart>,
    order_col_li: &[ColId],
    order: ScanOrder,
    limit: u32,
  ) -> Option<Self> {
    if !matches!(scheme.strategy, PartitionStrategy::Range) {
      return None;
    }
    if scheme.part_li().iter().any(|part| part.sub.is_some()) {
      return None;
    }
    let key_len = scheme.key_col_li.len();
    let prefix = order_col_li.get(..key_len)?;
    if prefix != scheme.key_col_li.as_slice() {
      return None;
    }
    let part_cnt = scheme.part_li().len();
    let mut position_li = vec![usize::MAX; part_cnt];
    for (position, &idx) in scheme.range_order().iter().enumerate() {
      if let Some(slot) = position_li.get_mut(idx) {
        *slot = position;
      }
    }
    if part_li.iter().any(|part| match part.path.as_slice() {
      [idx] => position_li
        .get(*idx)
        .is_none_or(|position| *position == usize::MAX),
      _ => true,
    }) {
      return None;
    }
    let mut part_li = part_li;
    part_li.sort_unstable_by_key(|part| position_li[part.path[0]]);
    if part_li.windows(2).any(|pair| pair[0].path == pair[1].path) {
      return None;
    }
    if part_li.iter().any(|part| {
      scheme
        .part_li()
        .get(part.path[0])
        .is_none_or(|part| !part.meta.state.is_readable() || part.bound.is_default())
    }) {
      return None;
    }
    if order == ScanOrder::Desc {
      part_li.reverse();
    }
    Some(Self {
      part_li,
      order,
      limit,
    })
  }

  /// Convenience constructor from the full range plan.
  pub fn from_scheme(
    scheme: &PartitionScheme,
    order_col_li: &[ColId],
    order: ScanOrder,
    limit: u32,
  ) -> Result<Option<Self>> {
    let part_li = scheme_prune_all(scheme)?;
    Ok(Self::try_new(scheme, part_li, order_col_li, order, limit))
  }

  /// Scans partitions one by one and stops at `limit`.
  pub async fn execute<H: PartitionHost>(&self, host: &H) -> Result<OrderedAppendOutcome> {
    let mut row_li = Vec::new();
    let mut part_scanned = 0_usize;
    let mut remaining = self.limit;
    for part in &self.part_li {
      if remaining == 0 {
        break;
      }
      let req = ScanReq {
        phys_table_id: part.phys_table_id,
        range: KeyRange::all(),
        limit: Some(remaining),
        order: Some(self.order),
      };
      let mut out_li = host.scan_window(vec![req]).await?;
      let Some(outcome) = out_li.pop() else {
        return Err(Error::Host(
          "scan_window returned no outcome for an ordered scan",
        ));
      };
      if !out_li.is_empty() {
        return Err(Error::Host(
          "scan_window returned extra outcomes for an ordered scan",
        ));
      }
      if outcome.phys_table_id != part.phys_table_id {
        return Err(Error::Host("scan outcome belongs to another partition"));
      }
      let got = u32::try_from(outcome.row_li.len())
        .map_err(|_| Error::Host("scan row count does not fit in u32"))?;
      if got > remaining {
        return Err(Error::Host("scan returned more rows than requested"));
      }
      if !outcome.exhausted && got < remaining {
        return Err(Error::Host(
          "ordered scan returned a short page without exhausting the partition",
        ));
      }
      row_li.extend(outcome.row_li);
      part_scanned += 1;
      remaining -= got;
    }
    Ok(OrderedAppendOutcome {
      row_li,
      part_scanned,
      stopped_early: remaining == 0 && part_scanned < self.part_li.len(),
    })
  }
}

/// Result of one ordered append execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedAppendOutcome {
  /// Rows in global order.
  pub row_li: Vec<ScanRow>,
  /// Number of partitions actually scanned.
  pub part_scanned: usize,
  /// Whether the scan stopped before reaching the last partition.
  pub stopped_early: bool,
}

/// Prunes the full range plan of one scheme.
fn scheme_prune_all(scheme: &PartitionScheme) -> Result<Vec<PrunedPart>> {
  let mut out = Vec::new();
  let mut prefix = Vec::new();
  scheme.prune_level(&[PartPred::All], 0, &mut prefix, &mut out)?;
  Ok(out)
}
