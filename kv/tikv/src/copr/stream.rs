//! Lazy page stream over one logical coprocessor range.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{coprocessor, tipb::FieldType};
use hipstr::LocalHipStr;

use super::{COPR_CHUNK_REGION_CNT, CoprBatch, CoprOpt, DagPlan, PagingRamp, task_from};
use crate::{
  backend::{CoprReq, KvClient, Route},
  error::{KvError, KvResult},
};

/// Lazy page stream over one logical coprocessor range.
///
/// Each [`Self::next_page`] dispatches at most one backend page and advances
/// the cursor by the covered range reported by the backend, so a caller that
/// stops early never materialises the whole table. The page size grows
/// geometrically through [`PagingRamp`] while the plan allows paging.
pub struct CoprStream<B> {
  pub(super) backend: Rc<B>,
  pub(super) plan: DagPlan,
  pub(super) opt: CoprOpt,
  pub(super) dag_data: Vec<u8>,
  pub(super) out_field_li: Vec<FieldType>,
  pub(super) start_ts: u64,
  pub(super) range: coprocessor::KeyRange,
  pub(super) cursor: Vec<u8>,
  pub(super) ramp: PagingRamp,
  pub(super) done: bool,
}

impl<B: KvClient + 'static> CoprStream<B> {
  /// Pulls the next page, or `None` once the whole range was consumed.
  pub async fn next_page(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<Option<CoprBatch>> {
    let desc = self.plan.root.is_desc_index_scan();
    let exhausted = if desc {
      self.cursor.as_slice() <= self.range.start.as_slice()
    } else {
      self.cursor.as_slice() >= self.range.end.as_slice()
    };
    if self.done || exhausted {
      return Ok(None);
    }
    let route_li = if desc {
      self
        .route_chunk_reverse(&self.cursor, &self.range.start)
        .await?
    } else {
      self.route_chunk(&self.cursor, &self.range.end).await?
    };
    let Some(route) = route_li.first().cloned() else {
      return Err(KvError::Coprocessor("no region covers the request range"));
    };
    let route_start = route.start.clone();
    let route_end = route.end.clone();
    let window = self.backend.window(route.store_id);
    let paging_size = if self.plan.disables_paging() || self.opt.paging_size == 0 {
      0
    } else {
      self.ramp.size().max(1).min(window.paging_size() as u64)
    };
    let req = CoprReq {
      dag_data: self.dag_data.clone(),
      out_field_li: self.out_field_li.clone(),
      task_li: vec![task_from(&route)],
      plan: self.plan.clone(),
      start_ts: self.start_ts,
      paging_size,
      is_cache_enabled: self.opt.is_cache_enabled,
      cache_if_match_version: self.opt.cache_if_match_version,
      req_type: self.opt.req_type,
      single_region: true,
      single_page: true,
      read_mode: self.opt.read_mode,
      busy_threshold_ms: self.opt.busy_threshold_ms,
      not_fill_cache: self.opt.not_fill_cache,
      request_source: LocalHipStr::from(self.opt.request_source),
      budget,
      now,
    };
    let batch = self.backend.coprocessor(req).await?;
    if desc {
      // A descending backend reports the remaining upper bound through
      // `next_range.start`; an equal bound means a split must be re-routed
      // before the cursor can move below the region.
      let covered_start = batch
        .next_range
        .as_ref()
        .map(|next| next.start.clone())
        .filter(|start| {
          start.as_slice() <= self.cursor.as_slice()
            && start.as_slice() >= self.range.start.as_slice()
        });
      match covered_start {
        Some(start) => {
          self.cursor = start;
          if paging_size != 0 {
            let _ = self.ramp.grow();
          }
        }
        None if route_start.as_slice() > self.range.start.as_slice() => self.cursor = route_start,
        None => {
          self.done = true;
          self.cursor = self.range.start.clone();
        }
      }
      if self.cursor.as_slice() <= self.range.start.as_slice() {
        self.done = true;
      }
      return Ok(Some(batch));
    }
    let covered_end = batch
      .next_range
      .as_ref()
      .map(|next| next.end.clone())
      .filter(|end| {
        end.as_slice() > self.cursor.as_slice()
          && (route_end.is_empty() || end.as_slice() < route_end.as_slice())
      });
    match covered_end {
      Some(end) => {
        self.cursor = end;
        if paging_size != 0 {
          let _ = self.ramp.grow();
        }
      }
      None if route_end.as_slice() > self.cursor.as_slice() => self.cursor = route_end,
      None => {
        self.done = true;
        self.cursor = self.range.end.clone();
      }
    }
    if self.cursor.as_slice() >= self.range.end.as_slice() {
      self.done = true;
    }
    Ok(Some(batch))
  }

  /// Resolves the contiguous covered prefix of `[start, end)` in one chunk.
  async fn route_chunk(&self, start: &[u8], end: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(start, end);
    if route_li
      .first()
      .is_none_or(|route| route.start.as_slice() != start)
    {
      self.backend.warm_range(start, end).await?;
      route_li = self.backend.route(start, end);
    }
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    for route in route_li {
      if route.start.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.end.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }

  /// Resolves the contiguous covered suffix of `[lower, upper)` in descending
  /// region order.
  async fn route_chunk_reverse(&self, upper: &[u8], lower: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(lower, upper);
    if route_li
      .last()
      .is_none_or(|route| route.end.as_slice() != upper && !route.end.is_empty())
    {
      self.backend.warm_range(lower, upper).await?;
      route_li = self.backend.route(lower, upper);
    }
    let mut out = Vec::new();
    let mut cursor = upper.to_vec();
    for route in route_li.into_iter().rev() {
      if route.end.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.start.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }
}
