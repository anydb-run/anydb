//! Coprocessor scheduling over one backend.

use std::rc::Rc;

use hipstr::LocalHipStr;

use super::{
  AnalyzeRun, COPR_CHUNK_REGION_CNT, CoprBatch, CoprRun, CoprStream, REQ_TYPE_ANALYZE,
  route_chunk_forward, task_from,
};
use crate::{
  backend::{CoprReq, CoprTask, KvClient, ScanRange},
  error::{KvError, KvResult},
  txn::ReadMode,
};

/// Coprocessor scheduling client over one backend.
pub struct CoprClient<B> {
  backend: Rc<B>,
}

impl<B: KvClient + 'static> CoprClient<B> {
  /// Wraps one backend.
  pub fn new(backend: B) -> Self {
    Self {
      backend: Rc::new(backend),
    }
  }

  /// Borrows the underlying KV backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Opens a lazy page stream over `run`'s range.
  ///
  /// Nothing is dispatched until the first [`CoprStream::next_page`] call; the
  /// stream keeps its own [`PagingRamp`] and bounded region prefetch window.
  pub fn open_stream(&self, run: CoprRun<'_>) -> CoprStream<B> {
    CoprStream::open(Rc::clone(&self.backend), run)
  }

  /// Opens a lazy page stream over multiple ordered logical sub-ranges.
  ///
  /// Regions that fall entirely inside gaps between sub-ranges are skipped, and
  /// paging continuations split the remaining sub-range list via
  /// `KeyRanges::split` (mirroring TiDB's `calculateRemain`).
  pub fn open_stream_ranges(&self, run: CoprRun<'_>, range_li: &[ScanRange]) -> CoprStream<B> {
    CoprStream::open_ranges(Rc::clone(&self.backend), run, range_li)
  }

  /// Dispatches a native `REQ_TYPE_ANALYZE` statistics request across matching regions.
  pub async fn execute_analyze(&self, run: AnalyzeRun<'_>) -> KvResult<CoprBatch> {
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    // The statistics payload is encoded by the caller; share the same buffer
    // across every region round instead of copying it per request.
    let dag_data: Rc<[u8]> = Rc::from(run.analyze_data);
    let mut out: Option<CoprBatch> = None;
    let mut cursor = range.start.clone();
    while cursor < range.end {
      let route_li = route_chunk_forward(
        self.backend.as_ref(),
        &cursor,
        &range.end,
        COPR_CHUNK_REGION_CNT,
        run.budget,
      )
      .await?;
      let Some(next) = route_li.last().map(|route| route.end.clone()) else {
        return Err(KvError::Coprocessor("no region covers the analyze range"));
      };
      if next <= cursor {
        break;
      }
      cursor = next;
      let single_region = route_li.len() == 1;
      let task_li: Vec<CoprTask> = route_li.iter().map(task_from).collect();
      let req = CoprReq {
        dag_data: Rc::clone(&dag_data),
        out_field_li: Vec::new(),
        task_li,
        desc: false,
        start_ts: run.start_ts,
        paging_size: 0,
        is_cache_enabled: false,
        cache_if_match_version: 0,
        req_type: REQ_TYPE_ANALYZE,
        single_region,
        single_page: false,
        read_mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("internal_stats"),
        budget: run.budget,
        now: run.now,
      };
      let batch = self.backend.coprocessor(req).await?;
      match out.as_mut() {
        Some(out) => out.merge(batch)?,
        None => out = Some(batch),
      }
    }
    out.ok_or(KvError::Coprocessor("no region covers the analyze range"))
  }
}
