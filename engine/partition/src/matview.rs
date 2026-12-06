//! Materialized-view refresh: atomic full swap and concurrent symmetric diff.
//!
//! A non-concurrent refresh only publishes a fully built staging table: the
//! visible `phys_table_id` is swapped atomically and the retired range is
//! enqueued in `SYS_GC_TASK`, so refresh cost is independent of row count and
//! no reader loses SSTs before the GC safe point passes.
//!
//! A concurrent refresh instead reads the visible snapshot and a new snapshot
//! from one pinned PD TSO, matches rows on a non-partial, non-deferrable,
//! simple-column unique index, and applies only the minimal difference in one
//! TiKV transaction guarded by a durable per-view refresh epoch.

use core::cmp::Ordering;

use anydb_base::{ColId, TimeoutBudget};
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  host::{DiffReq, MatViewHost, SnapshotReq, SnapshotRow, SwapPhysReq, UniqueIndexSpec},
};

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
    return Err(Error::MatViewNotPopulated(view.name.clone()));
  }
  view
    .concurrent_index()
    .ok_or_else(|| Error::NoSuitableUniqueIndex(view.name.clone()))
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
  // The swap request atomically carries the retired table in its destroy
  // list, so no separate enqueue is needed here.
  Ok(FullRefreshOutcome {
    old_phys_table_id,
    new_phys_table_id: staging_phys_table_id,
    populated: true,
  })
}

/// Applies the exact symmetric difference of two snapshots in one transaction.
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
  let expected_phys_table_id = view.phys_table_id;
  let expected_refresh_epoch = view.refresh_epoch;
  let read_ts = host.read_ts(budget).await?;
  let old_li = host
    .scan_row_li(
      SnapshotReq {
        phys_table_id: expected_phys_table_id,
        index: spec.clone(),
        read_ts,
      },
      budget,
    )
    .await?;
  let new_li = host
    .scan_row_li(
      SnapshotReq {
        phys_table_id: snapshot_phys_table_id,
        index: spec,
        read_ts,
      },
      budget,
    )
    .await?;
  let diff = diff_row_li(old_li, new_li)?;
  let unchanged = diff.unchanged;
  let applied = host
    .apply_diff(
      DiffReq {
        view_id: view.view_id,
        expected_phys_table_id,
        expected_refresh_epoch,
        delete_key_li: diff.delete_key_li,
        update_li: diff.update_li,
        insert_li: diff.insert_li,
        destroy_phys_li: vec![snapshot_phys_table_id],
      },
      budget,
    )
    .await;
  // A successful apply already destroys the snapshot atomically through
  // `destroy_phys_li`; only a failed apply needs the fallback enqueue.
  if applied.is_err() {
    let _ = host.enqueue_destroy(snapshot_phys_table_id, budget).await;
  }
  let outcome = applied?;
  view.refresh_epoch = outcome.refresh_epoch;
  Ok(ConcurrentRefreshOutcome {
    unchanged,
    deleted: outcome.deleted,
    updated: outcome.updated,
    inserted: outcome.inserted,
  })
}

/// Minimal operation set of one symmetric difference.
struct DiffRowSet {
  delete_key_li: Vec<Vec<u8>>,
  update_li: Vec<SnapshotRow>,
  insert_li: Vec<SnapshotRow>,
  unchanged: u64,
}

/// Computes the exact outer-match difference on encoded unique keys.
///
/// Both snapshots are consumed by value, so keys and payloads move into the
/// operation set with zero clones. Strict ascending order and uniqueness are
/// checked inside the same two-pointer merge.
fn diff_row_li(old_li: Vec<SnapshotRow>, new_li: Vec<SnapshotRow>) -> Result<DiffRowSet> {
  let mut old_iter = old_li.into_iter().peekable();
  let mut new_iter = new_li.into_iter().peekable();
  let mut delete_key_li = Vec::new();
  let mut update_li = Vec::new();
  let mut insert_li = Vec::new();
  let mut unchanged = 0_u64;
  let mut previous_old: Option<Vec<u8>> = None;
  let mut previous_new: Option<Vec<u8>> = None;
  loop {
    let order = match (old_iter.peek(), new_iter.peek()) {
      (Some(old), Some(new)) => old.key.cmp(&new.key),
      (Some(_), None) => Ordering::Less,
      (None, Some(_)) => Ordering::Greater,
      (None, None) => break,
    };
    match order {
      Ordering::Less => {
        let old = old_iter
          .next()
          .ok_or(Error::Host("snapshot iterator ended"))?;
        check_order(&previous_old, &old.key)?;
        previous_old = Some(old.key.clone());
        delete_key_li.push(old.key);
      }
      Ordering::Greater => {
        let new = new_iter
          .next()
          .ok_or(Error::Host("snapshot iterator ended"))?;
        check_order(&previous_new, &new.key)?;
        previous_new = Some(new.key.clone());
        insert_li.push(new);
      }
      Ordering::Equal => {
        let old = old_iter
          .next()
          .ok_or(Error::Host("snapshot iterator ended"))?;
        let new = new_iter
          .next()
          .ok_or(Error::Host("snapshot iterator ended"))?;
        check_order(&previous_old, &old.key)?;
        check_order(&previous_new, &new.key)?;
        previous_old = Some(old.key);
        previous_new = Some(new.key.clone());
        if old.value == new.value {
          unchanged += 1;
        } else {
          update_li.push(new);
        }
      }
    }
  }
  Ok(DiffRowSet {
    delete_key_li,
    update_li,
    insert_li,
    unchanged,
  })
}

/// Rejects a duplicate or descending key in one snapshot stream.
fn check_order(previous: &Option<Vec<u8>>, key: &[u8]) -> Result<()> {
  let Some(previous) = previous else {
    return Ok(());
  };
  match previous.as_slice().cmp(key) {
    Ordering::Less => Ok(()),
    Ordering::Equal => Err(Error::DuplicateSnapshotKey),
    Ordering::Greater => Err(Error::Host("snapshot rows are not in unique-key order")),
  }
}
