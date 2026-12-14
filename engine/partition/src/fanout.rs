//! Bounded append fan-out and range-aligned ordered early stop.
//!
//! A pruned `Append` plan can contain thousands of partitions. [`AppendPlan`]
//! runs a sliding window of at most [`FanoutBudget::max_in_flight`] scans, uses
//! the adaptive coprocessor page size and keeps paging each partition until it
//! is exhausted. [`OrderedAppendPlan`] scans partitions in key order and stops
//! as soon as `LIMIT` rows are collected, carrying per-column ordering and
//! range pushdown into every request.

use core::{cmp::Ordering, ops::ControlFlow};
use std::time::Instant;

use anydb_base::{AdaptiveWindow, KeyRange, TimeoutBudget, WindowCfg, next_key};

use crate::{
  error::{Error, Result},
  host::{OrderCol, PartitionHost, ScanOrder, ScanPartOutcome, ScanReq, ScanRow},
  scheme::{PartBound, PartPred, PartitionScheme, PartitionStrategy, PrunedPart},
  value::cmp_bound_li,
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
    self.window.record_feedback(None, slow_score, rtt_us);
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

  /// Streams every page to `sink` while keeping `O(window)` requests in flight.
  ///
  /// A finished page is moved into `sink` and then dropped, so the plan never
  /// retains a full partition or the whole result set. A [`ControlFlow::Break`]
  /// stops the scan immediately, skipping every later partition.
  pub async fn execute_stream<H, F>(
    &self,
    host: &H,
    budget: &FanoutBudget,
    template: &ScanReq,
    mut sink: F,
  ) -> Result<AppendOutcome>
  where
    H: PartitionHost,
    F: FnMut(ScanPartOutcome) -> ControlFlow<()>,
  {
    let max_in_flight = budget.max_in_flight();
    let page_size = budget.paging_size();
    let mut window_cnt = 0_usize;
    let mut row_cnt = 0_usize;
    let mut next = 0_usize;
    let mut active: Vec<PageCursor> = Vec::with_capacity(max_in_flight);
    loop {
      if let Some(kind) = template.budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      // Refill the window with the next unstarted partitions as soon as a page
      // finishes, so a fast partition never waits for a slow one.
      while active.len() < max_in_flight && next < self.part_li.len() {
        let part = &self.part_li[next];
        active.push(PageCursor::new(part.phys_table_id, template, page_size));
        next += 1;
      }
      if active.is_empty() {
        break;
      }
      let req_li: Vec<ScanReq> = active.iter().map(PageCursor::req).collect();
      let out_li = host.scan_window(req_li, template.budget).await?;
      window_cnt += 1;
      if out_li.len() != active.len() {
        return Err(Error::Host(
          "scan_window returned the wrong number of partition outcomes",
        ));
      }
      let mut still_active = Vec::with_capacity(active.len());
      let mut stopped = false;
      for (mut cursor, outcome) in active.into_iter().zip(out_li) {
        if outcome.phys_table_id != cursor.phys_table_id {
          return Err(Error::Host("scan outcome belongs to another partition"));
        }
        row_cnt += outcome.row_li.len();
        cursor.advance(&outcome)?;
        let done = cursor.done;
        if matches!(sink(outcome), ControlFlow::Break(())) {
          stopped = true;
          break;
        }
        if !done {
          still_active.push(cursor);
        }
      }
      if stopped {
        return Ok(AppendOutcome {
          window_cnt,
          row_cnt,
          stopped_early: true,
        });
      }
      active = still_active;
    }
    Ok(AppendOutcome {
      window_cnt,
      row_cnt,
      stopped_early: false,
    })
  }

  /// Runs every window through [`PartitionHost::scan_window`].
  pub async fn execute<H: PartitionHost>(
    &self,
    host: &H,
    budget: &FanoutBudget,
    template: &ScanReq,
  ) -> Result<AppendOutcome> {
    self
      .execute_stream(host, budget, template, |_page| ControlFlow::Continue(()))
      .await
  }
}

/// One paging cursor of a single partition.
struct PageCursor {
  phys_table_id: i64,
  template: ScanReq,
  page_size: u32,
  cursor: Vec<u8>,
  end: Vec<u8>,
  desc: bool,
  done: bool,
}

impl PageCursor {
  fn new(phys_table_id: i64, template: &ScanReq, page_size: u32) -> Self {
    let end = template
      .range
      .end
      .as_key()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    let cursor = template
      .range
      .begin
      .as_key()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    let desc = template
      .order_col_li
      .first()
      .is_some_and(|col| col.order == ScanOrder::Desc);
    Self {
      phys_table_id,
      template: template.clone(),
      page_size,
      cursor,
      end,
      desc,
      done: false,
    }
  }

  fn req(&self) -> ScanReq {
    ScanReq {
      phys_table_id: self.phys_table_id,
      range: KeyRange::new(&self.cursor, &self.end),
      limit: Some(self.page_size),
      order_col_li: self.template.order_col_li.clone(),
      budget: self.template.budget,
    }
  }

  fn advance(&mut self, outcome: &ScanPartOutcome) -> Result<()> {
    if outcome.exhausted {
      self.done = true;
      return Ok(());
    }
    let Some(last) = outcome.row_li.last() else {
      self.done = true;
      return Ok(());
    };
    if self.desc {
      // A descending page consumed everything at or above `last.key`, so the
      // next page ends there instead of advancing a lower bound.
      let next_end = last.key.clone();
      if !self.end.is_empty() && next_end >= self.end {
        return Err(Error::Host(
          "descending page did not advance below the upper bound",
        ));
      }
      if next_end <= self.cursor {
        self.done = true;
      } else {
        self.end = next_end;
      }
      return Ok(());
    }
    let next = next_key(&last.key);
    if next <= self.cursor {
      return Err(Error::Host(
        "ascending page did not advance beyond the cursor",
      ));
    }
    if !self.end.is_empty() && next >= self.end {
      self.done = true;
    } else {
      self.cursor = next;
    }
    Ok(())
  }
}

/// Result of one bounded append fan-out.
///
/// Rows are handed to the caller's sink as each page completes, so the
/// outcome only keeps counters instead of materializing the result set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendOutcome {
  /// Number of windows the host executed.
  pub window_cnt: usize,
  /// Total rows returned.
  pub row_cnt: usize,
  /// Whether the sink stopped the scan before the last partition.
  pub stopped_early: bool,
}

/// Ordered append plan for `ORDER BY <partition key>, ... LIMIT n`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedAppendPlan {
  /// Leaves in the order they must be scanned.
  pub part_li: Vec<PrunedPart>,
  /// Per-column direction the host must honor.
  pub order_col_li: Vec<OrderCol>,
  /// Maximum rows to collect.
  pub limit: u32,
}

impl OrderedAppendPlan {
  /// Builds an ordered plan when the ordering aligns with range bounds.
  pub fn try_new(
    scheme: &PartitionScheme,
    part_li: Vec<PrunedPart>,
    order_col_li: &[OrderCol],
    limit: u32,
  ) -> Option<Self> {
    if !matches!(scheme.strategy(), PartitionStrategy::Range) {
      return None;
    }
    if scheme
      .part_li()
      .iter()
      .any(|part| part.sub.is_some() && part.meta.state.is_readable())
    {
      return None;
    }
    let key_col_li = scheme.key_col_li();
    let prefix = order_col_li.get(..key_col_li.len())?;
    if prefix
      .iter()
      .map(|col| col.col_id)
      .ne(key_col_li.iter().copied())
    {
      return None;
    }
    if prefix.windows(2).any(|pair| pair[0].order != pair[1].order) {
      return None;
    }
    if part_li.iter().any(|part| {
      let [idx] = part.path.as_slice() else {
        return true;
      };
      scheme
        .part_li()
        .get(*idx)
        .is_none_or(|part| !part.meta.state.is_readable() || part.bound.is_default())
    }) {
      return None;
    }
    let mut part_li = part_li;
    part_li.sort_unstable_by(|left, right| bound_order(scheme, left, right));
    if part_li
      .windows(2)
      .any(|pair| pair[0].phys_table_id == pair[1].phys_table_id)
    {
      return None;
    }
    if order_col_li[0].order == ScanOrder::Desc {
      part_li.reverse();
    }
    Some(Self {
      part_li,
      order_col_li: order_col_li.to_vec(),
      limit,
    })
  }

  /// Convenience constructor from the full range plan.
  pub fn from_scheme(
    scheme: &PartitionScheme,
    order_col_li: &[OrderCol],
    limit: u32,
  ) -> Result<Option<Self>> {
    let part_li = scheme_prune_all(scheme)?;
    Ok(Self::try_new(scheme, part_li, order_col_li, limit))
  }

  /// Scans partitions in order and streams every page to `sink`.
  ///
  /// Rows are handed over page by page and then dropped, so neither one
  /// partition nor the whole result set is materialized. The statement budget
  /// is checked before every page, and a page whose keys do not advance
  /// monotonically is rejected as a host error instead of looping forever.
  /// `template` supplies the pushed-down row range, and `paging_size` bounds
  /// every scan request.
  pub async fn execute_stream<H, F>(
    &self,
    host: &H,
    template: &KeyRange,
    budget: TimeoutBudget,
    paging_size: u32,
    mut sink: F,
  ) -> Result<OrderedAppendOutcome>
  where
    H: PartitionHost,
    F: FnMut(ScanPartOutcome) -> ControlFlow<()>,
  {
    let desc = self
      .order_col_li
      .first()
      .is_some_and(|col| col.order == ScanOrder::Desc);
    let page_cnt = paging_size.max(1);
    let mut remaining = self.limit;
    let mut row_cnt = 0_usize;
    let mut part_scanned = 0_usize;
    let mut stopped_early = false;
    for part in &self.part_li {
      if remaining == 0 {
        break;
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      part_scanned += 1;
      let mut cursor = template
        .begin
        .as_key()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      let mut end = template
        .end
        .as_key()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      let mut last_key: Option<Vec<u8>> = None;
      loop {
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let page_limit = remaining.min(page_cnt);
        let req = ScanReq {
          phys_table_id: part.phys_table_id,
          range: KeyRange::new(&cursor, &end),
          limit: Some(page_limit),
          order_col_li: self.order_col_li.clone(),
          budget,
        };
        let mut out_li = host.scan_window(vec![req], budget).await?;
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
        if got > page_limit {
          return Err(Error::Host("scan returned more rows than requested"));
        }
        check_page_order(&outcome.row_li, desc, last_key.as_deref())?;
        let page_last = outcome.row_li.last().map(|row| row.key.clone());
        let exhausted = outcome.exhausted;
        if let Some(page_last) = &page_last {
          last_key = Some(page_last.clone());
        }
        let stopped = matches!(sink(outcome), ControlFlow::Break(()));
        row_cnt += got as usize;
        remaining -= got;
        if stopped {
          stopped_early = true;
          break;
        }
        if exhausted || remaining == 0 {
          break;
        }
        let Some(page_last) = page_last else {
          break;
        };
        if desc {
          // Descending pages consume keys at or above the last key; shrink the
          // exclusive upper bound so the next page continues below it.
          if page_last <= cursor {
            break;
          }
          if !end.is_empty() && page_last >= end {
            return Err(Error::Host(
              "descending page did not advance below the upper bound",
            ));
          }
          end = page_last;
        } else {
          let next = next_key(&page_last);
          if next <= cursor {
            return Err(Error::Host(
              "ascending page did not advance beyond the cursor",
            ));
          }
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
      if stopped_early {
        break;
      }
    }
    if !stopped_early {
      stopped_early = remaining == 0 && part_scanned < self.part_li.len();
    }
    Ok(OrderedAppendOutcome {
      row_cnt,
      part_scanned,
      stopped_early,
    })
  }
}

/// Requires every row of one page to continue the declared scan direction.
fn check_page_order(row_li: &[ScanRow], desc: bool, last_key: Option<&[u8]>) -> Result<()> {
  let mut previous = last_key;
  for row in row_li {
    if let Some(previous) = previous {
      let advanced = if desc {
        row.key.as_slice() < previous
      } else {
        row.key.as_slice() > previous
      };
      if !advanced {
        return Err(Error::Host(
          "ordered scan page did not advance monotonically",
        ));
      }
    }
    previous = Some(row.key.as_slice());
  }
  Ok(())
}

/// Ordering of two pruned range partitions by their lower bound.
fn bound_order(scheme: &PartitionScheme, left: &PrunedPart, right: &PrunedPart) -> Ordering {
  match (left.path.as_slice(), right.path.as_slice()) {
    ([left_idx], [right_idx]) => {
      let left_bound = scheme.part_li().get(*left_idx).map(|part| &part.bound);
      let right_bound = scheme.part_li().get(*right_idx).map(|part| &part.bound);
      match (left_bound, right_bound) {
        (
          Some(PartBound::Range { lower: left, .. }),
          Some(PartBound::Range { lower: right, .. }),
        ) => cmp_bound_li(left, right),
        _ => Ordering::Equal,
      }
    }
    _ => Ordering::Equal,
  }
}

/// Result of one streamed ordered append execution.
///
/// Pages are handed to the sink as they complete, so the outcome keeps only
/// counters instead of the result set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderedAppendOutcome {
  /// Number of rows streamed to the sink.
  pub row_cnt: usize,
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
