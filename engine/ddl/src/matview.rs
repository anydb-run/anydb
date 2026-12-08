//! Materialized-view refresh: atomic full swap and streaming symmetric diff.
//!
//! A non-concurrent refresh only publishes a fully built staging table: the
//! visible `phys_table_id` is swapped atomically and the retired range is
//! enqueued in `SYS_GC_TASK`, so refresh cost is independent of row count and
//! no reader loses SSTs before the GC safe point passes.
//!
//! A concurrent refresh streams both snapshots in unique-key order, matches
//! rows on a non-partial, non-deferrable, simple-column unique index, and
//! flushes the minimal difference in bounded transactions instead of buffering
//! either full snapshot.

use core::{cmp::Ordering, future::Future, mem::take};
use std::collections::VecDeque;

use anydb_base::{ColId, TimeoutBudget};
use hipstr::{HipStr, LocalHipStr};
use log::warn;

use crate::error::{Error, Result};

/// Maximum rows a host returns from one snapshot page.
pub const MATVIEW_SCAN_PAGE: u32 = 1_024;
/// Maximum row operations committed by one diff transaction.
pub const MATVIEW_COMMIT_BATCH: usize = 512;

/// Deferred range destruction handed to the durable `SYS_GC_TASK` queue.
pub trait DestroyHost {
  /// Enqueues one physical table range for safe-point gated destruction.
  fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
}

/// One candidate unique index of a materialized view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueIndex {
  /// Index identifier.
  pub index_id: i64,
  /// Key columns in index order.
  pub key_col_li: Vec<ColId>,
  /// Whether the index has a `WHERE` clause.
  pub partial: bool,
  /// Whether a key column is an expression instead of a plain column.
  pub expression: bool,
  /// Whether SQL `NULL`s compare equal in this index.
  pub nulls_not_distinct: bool,
  /// Whether the index is a valid, fully published `Public` index.
  pub valid: bool,
  /// Whether the constraint is `DEFERRABLE`.
  pub deferrable: bool,
}

impl UniqueIndex {
  /// Whether the index can identify refresh rows.
  pub fn suitable(&self) -> bool {
    self.valid
      && !self.deferrable
      && !self.partial
      && !self.expression
      && !self.key_col_li.is_empty()
  }

  /// Host-facing constraint description.
  pub fn spec(&self) -> UniqueIndexSpec {
    UniqueIndexSpec {
      index_id: self.index_id,
      key_col_li: self.key_col_li.clone(),
      nulls_not_distinct: self.nulls_not_distinct,
      partitioned: false,
    }
  }
}

/// Materialized-view state owned by the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatView {
  /// View identifier.
  pub view_id: u64,
  /// View name used by diagnostics.
  pub name: LocalHipStr<'static>,
  /// Physical table readers currently see.
  pub phys_table_id: i64,
  /// Durable monotonic refresh epoch.
  pub refresh_epoch: u64,
  /// Whether the view has ever been populated.
  pub populated: bool,
  /// Candidate unique indexes.
  pub unique_index_li: Vec<UniqueIndex>,
}

impl MatView {
  /// Builds a populated view.
  pub fn new(view_id: u64, name: impl Into<LocalHipStr<'static>>, phys_table_id: i64) -> Self {
    Self {
      view_id,
      name: name.into(),
      phys_table_id,
      refresh_epoch: 0,
      populated: true,
      unique_index_li: Vec::new(),
    }
  }

  /// Builds a view created with `WITH NO DATA`.
  pub fn new_without_data(
    view_id: u64,
    name: impl Into<LocalHipStr<'static>>,
    phys_table_id: i64,
  ) -> Self {
    let mut view = Self::new(view_id, name, phys_table_id);
    view.populated = false;
    view
  }

  /// First index usable by a concurrent refresh.
  pub fn concurrent_index(&self) -> Option<&UniqueIndex> {
    self.unique_index_li.iter().find(|index| index.suitable())
  }
}

/// Unique identity of one snapshot row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueIndexSpec {
  /// Index identifier.
  pub index_id: i64,
  /// Key columns in index order.
  pub key_col_li: Vec<ColId>,
  /// Whether SQL `NULL`s compare equal in this index.
  pub nulls_not_distinct: bool,
  /// Whether the index spans every partition of the table.
  pub partitioned: bool,
}

/// One physical-table swap performed by a full materialized-view refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwapPhysReq {
  /// Materialized view identifier.
  pub view_id: u64,
  /// Physical table currently visible to readers.
  pub old_phys_table_id: i64,
  /// Staging table that becomes visible.
  pub new_phys_table_id: i64,
  /// Physical tables whose ranges are destroyed atomically with the swap.
  pub destroy_phys_li: Vec<i64>,
}

/// One row of a materialized-view snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
  /// Encoded unique key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
}

/// A snapshot scan keyed by one unique index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReq {
  /// Physical table holding the snapshot.
  pub phys_table_id: i64,
  /// Unique identity of the snapshot rows.
  pub index: UniqueIndexSpec,
  /// Pinned read timestamp both scans of one refresh share.
  pub read_ts: u64,
}

/// One bounded page request of a snapshot scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotPageReq {
  /// Physical table holding the snapshot.
  pub phys_table_id: i64,
  /// Unique identity of the snapshot rows.
  pub index: UniqueIndexSpec,
  /// Pinned read timestamp shared by both scans.
  pub read_ts: u64,
  /// Inclusive key the page starts from.
  pub cursor: Vec<u8>,
  /// Maximum rows to return.
  pub limit: u32,
}

/// One page of a snapshot scan in unique-key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotPage {
  /// Rows in ascending unique-key order.
  pub row_li: Vec<SnapshotRow>,
  /// Whether the scan reached the end of the snapshot.
  pub exhausted: bool,
}

/// One bounded symmetric-difference chunk applied in one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffReq {
  /// Materialized view identifier.
  pub view_id: u64,
  /// Physical table the diff was computed against.
  pub expected_phys_table_id: i64,
  /// Refresh epoch the diff was computed against.
  pub expected_refresh_epoch: u64,
  /// Unique keys to delete.
  pub delete_key_li: Vec<Vec<u8>>,
  /// Rows whose payload changed.
  pub update_li: Vec<SnapshotRow>,
  /// Rows absent from the old snapshot.
  pub insert_li: Vec<SnapshotRow>,
  /// Physical tables whose ranges are destroyed atomically with the diff.
  pub destroy_phys_li: Vec<i64>,
  /// Whether this chunk publishes the new refresh epoch.
  pub final_chunk: bool,
}

/// Number of rows touched by one applied chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DiffOutcome {
  /// Deleted rows.
  pub deleted: u64,
  /// Updated rows.
  pub updated: u64,
  /// Inserted rows.
  pub inserted: u64,
  /// New refresh epoch published by the transaction.
  pub refresh_epoch: u64,
}

/// Physical-table swap, paginated snapshot scan and diff application.
pub trait MatViewHost: DestroyHost {
  /// Atomically publishes the staging table as the visible view storage.
  fn swap_phys_table(
    &mut self,
    req: SwapPhysReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Allocates one PD TSO both snapshot scans share.
  fn read_ts(&self, budget: TimeoutBudget) -> impl Future<Output = Result<u64>>;

  /// Reads one page of a snapshot in unique-key order at `req.read_ts`.
  fn scan_page(
    &self,
    req: SnapshotPageReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<SnapshotPage>>;

  /// Applies one diff chunk inside one transaction, checking and optionally
  /// advancing the view's refresh epoch.
  ///
  /// The host must first verify that this refresh still owns the fence claimed
  /// by [`Self::begin_refresh`] and that `req.expected_refresh_epoch` is the
  /// visible epoch; otherwise it returns [`Error::RefreshEpochChanged`].
  fn apply_diff(
    &mut self,
    req: DiffReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DiffOutcome>>;

  /// Atomically claims the exclusive per-view refresh fence.
  ///
  /// A second concurrent refresh of the same `expected_refresh_epoch` must
  /// fail with [`Error::RefreshEpochChanged`] instead of interleaving chunks
  /// into the visible table.
  fn begin_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Releases a failed refresh fence.
  ///
  /// When `published_chunk` is set at least one chunk already changed the
  /// visible table, so the host must mark the view as needing a full reload
  /// before clearing the fence. A fence that already moved to another refresh
  /// is left untouched.
  fn abort_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    published_chunk: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
}

/// Result of a full refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullRefreshOutcome {
  /// Retired physical table.
  pub old_phys_table_id: i64,
  /// Newly visible physical table.
  pub new_phys_table_id: i64,
  /// Whether the view is now populated.
  pub populated: bool,
}

/// Result of a concurrent refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ConcurrentRefreshOutcome {
  /// Rows present in both snapshots with an identical payload.
  pub unchanged: u64,
  /// Rows deleted from the view.
  pub deleted: u64,
  /// Rows updated in place.
  pub updated: u64,
  /// Rows inserted into the view.
  pub inserted: u64,
}

/// Validates the prerequisites of a concurrent refresh.
pub fn validate_concurrent(view: &MatView) -> Result<&UniqueIndex> {
  if !view.populated {
    return Err(Error::MatViewNotPopulated(HipStr::from(view.name.as_str())));
  }
  view
    .concurrent_index()
    .ok_or_else(|| Error::NoSuitableUniqueIndex(HipStr::from(view.name.as_str())))
}

/// Publishes a fully built staging table and defers the retired range to GC.
pub async fn refresh_full<H: MatViewHost>(
  host: &mut H,
  view: &mut MatView,
  staging_phys_table_id: i64,
  budget: TimeoutBudget,
) -> Result<FullRefreshOutcome> {
  if staging_phys_table_id == view.phys_table_id {
    return Err(Error::InvalidMatView(
      "staging table must differ from the visible table",
    ));
  }
  let old_phys_table_id = view.phys_table_id;
  host
    .swap_phys_table(
      SwapPhysReq {
        view_id: view.view_id,
        old_phys_table_id,
        new_phys_table_id: staging_phys_table_id,
        destroy_phys_li: vec![old_phys_table_id],
      },
      budget,
    )
    .await?;
  view.phys_table_id = staging_phys_table_id;
  view.populated = true;
  // A full swap is itself a refresh generation, so a later concurrent diff
  // computed against the retired table is fenced by the new epoch.
  view.refresh_epoch = view.refresh_epoch.saturating_add(1);
  Ok(FullRefreshOutcome {
    old_phys_table_id,
    new_phys_table_id: staging_phys_table_id,
    populated: true,
  })
}

/// Applies the streaming symmetric difference of two snapshots in bounded
/// transactions.
pub async fn refresh_concurrently<H: MatViewHost>(
  host: &mut H,
  view: &mut MatView,
  snapshot_phys_table_id: i64,
  budget: TimeoutBudget,
) -> Result<ConcurrentRefreshOutcome> {
  let spec = validate_concurrent(view)?.spec();
  if snapshot_phys_table_id == view.phys_table_id {
    return Err(Error::InvalidMatView(
      "snapshot table must differ from the visible table",
    ));
  }
  let ctx = RefreshCtx {
    view_id: view.view_id,
    expected_phys_table_id: view.phys_table_id,
    expected_refresh_epoch: view.refresh_epoch,
    snapshot_phys_table_id,
  };
  // Claim the fence before allocating a TSO, so a rejected refresh costs no
  // extra round trip.
  if let Err(err) = host
    .begin_refresh(view.view_id, ctx.expected_refresh_epoch, budget)
    .await
  {
    // No scan ever read the staging table, so it is safe to collect now.
    if let Err(destroy) = host.enqueue_destroy(snapshot_phys_table_id, budget).await {
      warn!("failed concurrent refresh could not release its snapshot: {destroy}");
    }
    return Err(err);
  }
  let mut outcome = ConcurrentRefreshOutcome::default();
  let mut final_epoch = ctx.expected_refresh_epoch;
  let mut committed_chunk_n = 0_usize;
  let result: Result<()> = async {
    let read_ts = host.read_ts(budget).await?;
    let mut old = SnapshotScan::new(ctx.expected_phys_table_id, spec.clone(), read_ts);
    let mut new = SnapshotScan::new(snapshot_phys_table_id, spec, read_ts);
    let mut chunk = DiffChunk::default();
    loop {
      old.fill(host, budget).await?;
      new.fill(host, budget).await?;
      let order = match (old.buf.front(), new.buf.front()) {
        (Some(left), Some(right)) => Some(left.key.cmp(&right.key)),
        (Some(_), None) => Some(Ordering::Less),
        (None, Some(_)) => Some(Ordering::Greater),
        (None, None) => None,
      };
      let Some(order) = order else {
        break;
      };
      match order {
        Ordering::Less => {
          let row = old.pop().ok_or(Error::Host("snapshot iterator ended"))?;
          chunk.delete_key_li.push(row.key);
          outcome.deleted = outcome.deleted.saturating_add(1);
        }
        Ordering::Greater => {
          let row = new.pop().ok_or(Error::Host("snapshot iterator ended"))?;
          chunk.insert_li.push(row);
          outcome.inserted = outcome.inserted.saturating_add(1);
        }
        Ordering::Equal => {
          let left = old.pop().ok_or(Error::Host("snapshot iterator ended"))?;
          let right = new.pop().ok_or(Error::Host("snapshot iterator ended"))?;
          if left.value == right.value {
            outcome.unchanged = outcome.unchanged.saturating_add(1);
          } else {
            chunk.update_li.push(right);
            outcome.updated = outcome.updated.saturating_add(1);
          }
        }
      }
      if chunk.len() >= MATVIEW_COMMIT_BATCH {
        let applied = flush_chunk(host, &ctx, &mut chunk, false, budget).await?;
        final_epoch = applied.refresh_epoch;
        committed_chunk_n = committed_chunk_n.saturating_add(1);
      }
    }
    let applied = flush_chunk(host, &ctx, &mut chunk, true, budget).await?;
    final_epoch = applied.refresh_epoch;
    committed_chunk_n = committed_chunk_n.saturating_add(1);
    Ok(())
  }
  .await;
  match result {
    Ok(()) => {
      view.refresh_epoch = final_epoch;
      Ok(outcome)
    }
    Err(err) => {
      // The snapshot was never published, and a partially applied diff leaves
      // the visible table inconsistent with its epoch. Release both, telling
      // the host to force a full reload when any chunk already landed.
      if let Err(destroy) = host.enqueue_destroy(snapshot_phys_table_id, budget).await {
        warn!("failed concurrent refresh could not release its snapshot: {destroy}");
      }
      if let Err(abort) = host
        .abort_refresh(
          view.view_id,
          ctx.expected_refresh_epoch,
          committed_chunk_n > 0,
          budget,
        )
        .await
      {
        warn!("failed concurrent refresh could not release its fence: {abort}");
      }
      Err(err)
    }
  }
}

/// Immutable identity of one streaming refresh.
#[derive(Debug, Clone, Copy)]
struct RefreshCtx {
  view_id: u64,
  expected_phys_table_id: i64,
  expected_refresh_epoch: u64,
  snapshot_phys_table_id: i64,
}

/// Minimal operation set of one bounded chunk.
#[derive(Debug, Default)]
struct DiffChunk {
  delete_key_li: Vec<Vec<u8>>,
  update_li: Vec<SnapshotRow>,
  insert_li: Vec<SnapshotRow>,
}

impl DiffChunk {
  fn len(&self) -> usize {
    self.delete_key_li.len() + self.update_li.len() + self.insert_li.len()
  }
}

/// Commits one chunk, moving its operations into the host request.
async fn flush_chunk<H: MatViewHost>(
  host: &mut H,
  ctx: &RefreshCtx,
  chunk: &mut DiffChunk,
  final_chunk: bool,
  budget: TimeoutBudget,
) -> Result<DiffOutcome> {
  host
    .apply_diff(
      DiffReq {
        view_id: ctx.view_id,
        expected_phys_table_id: ctx.expected_phys_table_id,
        expected_refresh_epoch: ctx.expected_refresh_epoch,
        delete_key_li: take(&mut chunk.delete_key_li),
        update_li: take(&mut chunk.update_li),
        insert_li: take(&mut chunk.insert_li),
        destroy_phys_li: if final_chunk {
          vec![ctx.snapshot_phys_table_id]
        } else {
          Vec::new()
        },
        final_chunk,
      },
      budget,
    )
    .await
}

/// Lazy paginated reader of one snapshot in unique-key order.
struct SnapshotScan {
  phys_table_id: i64,
  index: UniqueIndexSpec,
  read_ts: u64,
  cursor: Vec<u8>,
  exhausted: bool,
  previous: Option<Vec<u8>>,
  buf: VecDeque<SnapshotRow>,
}

impl SnapshotScan {
  fn new(phys_table_id: i64, index: UniqueIndexSpec, read_ts: u64) -> Self {
    Self {
      phys_table_id,
      index,
      read_ts,
      cursor: Vec::new(),
      exhausted: false,
      previous: None,
      buf: VecDeque::new(),
    }
  }

  /// Refills the buffer when empty; keeps at most one page of rows.
  async fn fill<H: MatViewHost>(&mut self, host: &H, budget: TimeoutBudget) -> Result<()> {
    while self.buf.is_empty() && !self.exhausted {
      let page = host
        .scan_page(
          SnapshotPageReq {
            phys_table_id: self.phys_table_id,
            index: self.index.clone(),
            read_ts: self.read_ts,
            cursor: self.cursor.clone(),
            limit: MATVIEW_SCAN_PAGE,
          },
          budget,
        )
        .await?;
      if page.row_li.is_empty() {
        self.exhausted = true;
        break;
      }
      for row in page.row_li {
        if let Some(previous) = &self.previous {
          match previous.as_slice().cmp(&row.key) {
            Ordering::Less => {}
            Ordering::Equal => return Err(Error::DuplicateSnapshotKey),
            Ordering::Greater => {
              return Err(Error::Host("snapshot rows are not in unique-key order"));
            }
          }
        }
        self.previous = Some(row.key.clone());
        self.cursor = successor(&row.key);
        self.buf.push_back(row);
      }
      self.exhausted = page.exhausted;
    }
    Ok(())
  }

  fn pop(&mut self) -> Option<SnapshotRow> {
    self.buf.pop_front()
  }
}

/// Smallest key strictly above `key`.
fn successor(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len().saturating_add(1));
  out.extend_from_slice(key);
  out.push(0);
  out
}
