//! Materialized-view refresh: atomic full swap and concurrent symmetric diff.
//!
//! A non-concurrent refresh only publishes a fully built staging table: the
//! visible `phys_table_id` is swapped atomically and the retired range is
//! destroyed in one `unsafe_destroy_range`, so refresh cost is independent of
//! row count.
//!
//! A concurrent refresh instead reads the visible snapshot and a new snapshot,
//! matches rows with `IS NOT DISTINCT FROM` semantics on a non-partial,
//! simple-column unique index, and applies only the minimal `DELETE` / `UPDATE`
//! / `INSERT` set in one TiKV transaction. Readers keep their MVCC snapshot, so
//! the refresh never blocks them.

use core::cmp::Ordering;

use anydb_base::ColId;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  host::{
    DiffOutcome, DiffReq, MatViewHost, SnapshotReq, SnapshotRow, SwapPhysReq, UniqueIndexSpec,
  },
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
}

impl UniqueIndex {
  /// Whether the index can identify refresh rows.
  pub fn suitable(&self) -> bool {
    !self.partial && !self.expression && !self.key_col_li.is_empty()
  }

  /// Host-facing constraint description.
  pub fn spec(&self) -> UniqueIndexSpec {
    UniqueIndexSpec {
      index_id: self.index_id,
      key_col_li: self.key_col_li.clone(),
      nulls_not_distinct: self.nulls_not_distinct,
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
///
/// Returns the unique index used for the outer match.
pub fn validate_concurrent(view: &MatView) -> Result<&UniqueIndex> {
  if !view.populated {
    return Err(Error::MatViewNotPopulated(view.name.clone()));
  }
  view
    .concurrent_index()
    .ok_or_else(|| Error::NoSuitableUniqueIndex(view.name.clone()))
}

/// Publishes a fully built staging table and destroys the retired range.
pub async fn refresh_full<H: MatViewHost>(
  host: &mut H,
  view: &mut MatView,
  staging_phys_table_id: i64,
) -> Result<FullRefreshOutcome> {
  if staging_phys_table_id == view.phys_table_id {
    return Err(Error::InvalidMatView(
      "staging table must differ from the visible table",
    ));
  }
  let old_phys_table_id = view.phys_table_id;
  host
    .swap_phys_table(SwapPhysReq {
      view_id: view.view_id,
      old_phys_table_id,
      new_phys_table_id: staging_phys_table_id,
    })
    .await?;
  view.phys_table_id = staging_phys_table_id;
  view.populated = true;
  host.destroy_range(old_phys_table_id).await?;
  Ok(FullRefreshOutcome {
    old_phys_table_id,
    new_phys_table_id: staging_phys_table_id,
    populated: true,
  })
}

/// Applies the exact symmetric difference of two snapshots in one transaction.
pub async fn refresh_concurrently<H: MatViewHost>(
  host: &mut H,
  view: &MatView,
  snapshot_phys_table_id: i64,
) -> Result<ConcurrentRefreshOutcome> {
  let unique = validate_concurrent(view)?;
  if snapshot_phys_table_id == view.phys_table_id {
    return Err(Error::InvalidMatView(
      "snapshot table must differ from the visible table",
    ));
  }
  let spec = unique.spec();
  let expected_phys_table_id = view.phys_table_id;
  let old_li = host
    .scan_row_li(SnapshotReq {
      phys_table_id: expected_phys_table_id,
      index: spec.clone(),
    })
    .await?;
  let new_li = host
    .scan_row_li(SnapshotReq {
      phys_table_id: snapshot_phys_table_id,
      index: spec,
    })
    .await?;
  let diff = diff_row_li(&old_li, &new_li)?;
  let unchanged = diff.unchanged;
  let outcome: DiffOutcome = host
    .apply_diff(DiffReq {
      view_id: view.view_id,
      expected_phys_table_id,
      delete_key_li: diff.delete_key_li,
      update_li: diff.update_li,
      insert_li: diff.insert_li,
    })
    .await?;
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
/// Both snapshots arrive sorted by unique key, so one two-pointer merge yields
/// the difference in `O(n + m)` time and no key clones beyond the operations
/// themselves. Key and payload equality is byte equality. Since the host
/// encodes SQL `NULL` with one canonical representation, byte equality is
/// exactly `IS NOT DISTINCT FROM` for the matched columns.
fn diff_row_li(old_li: &[SnapshotRow], new_li: &[SnapshotRow]) -> Result<DiffRowSet> {
  ensure_unique_key_order(old_li)?;
  ensure_unique_key_order(new_li)?;
  let mut delete_key_li = Vec::new();
  let mut update_li = Vec::new();
  let mut insert_li = Vec::new();
  let mut unchanged = 0_u64;
  let (mut old_idx, mut new_idx) = (0, 0);
  while let (Some(old), Some(new)) = (old_li.get(old_idx), new_li.get(new_idx)) {
    match old.key.cmp(&new.key) {
      Ordering::Less => {
        delete_key_li.push(old.key.clone());
        old_idx += 1;
      }
      Ordering::Greater => {
        insert_li.push(new.clone());
        new_idx += 1;
      }
      Ordering::Equal => {
        if old.value == new.value {
          unchanged += 1;
        } else {
          update_li.push(new.clone());
        }
        old_idx += 1;
        new_idx += 1;
      }
    }
  }
  delete_key_li.extend(old_li[old_idx..].iter().map(|row| row.key.clone()));
  insert_li.extend_from_slice(&new_li[new_idx..]);
  Ok(DiffRowSet {
    delete_key_li,
    update_li,
    insert_li,
    unchanged,
  })
}

/// Rejects a snapshot that is not strictly ordered by unique key.
fn ensure_unique_key_order(row_li: &[SnapshotRow]) -> Result<()> {
  for pair in row_li.windows(2) {
    match pair[0].key.cmp(&pair[1].key) {
      Ordering::Less => {}
      Ordering::Equal => return Err(Error::DuplicateSnapshotKey),
      Ordering::Greater => {
        return Err(Error::Host("snapshot rows are not in unique-key order"));
      }
    }
  }
  Ok(())
}
