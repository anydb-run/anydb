//! Atomic cross-partition row movement.
//!
//! When an `UPDATE` changes the partition key, the old row lives in one
//! physical table and the new row in another. One-phase commit is forbidden
//! for that shape because it cannot span two physical tables atomically. The
//! coordinator instead uses one Percolator transaction with the classic 2PC or
//! async-commit path:
//!
//! 1. pessimistically lock the old row with a forced single-key lock;
//! 2. delete the old row and its index entries;
//! 3. re-check destination bounds and every unique constraint;
//! 4. insert the new row and its index entries;
//! 5. fire `BEFORE UPDATE`, `BEFORE/AFTER DELETE`, `BEFORE/AFTER INSERT` and
//!    `RETURNING` in PostgreSQL order.

use log::debug;

use crate::{
  error::{Error, Result},
  host::{
    CommitReq, CommitShape, IndexKey, MoveHost, MoveTxnReq, RowImage, TriggerEvent, TriggerKind,
    UniqueIndexSpec, UniqueProbe,
  },
  scheme::{Partition, PartitionDirectory},
  value::PartValue,
};

/// Everything the coordinator needs to move one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovePlan {
  /// Source partition path.
  pub src_path: Vec<usize>,
  /// Destination partition path.
  pub dst_path: Vec<usize>,
  /// Source partition key, one tuple per level.
  pub src_key_li: Vec<Vec<PartValue>>,
  /// Destination partition key, one tuple per level.
  pub dst_key_li: Vec<Vec<PartValue>>,
  /// Old row plus its index entries.
  pub src_row: RowImage,
  /// New row plus its index entries.
  pub dst_row: RowImage,
  /// Unique constraints the destination must re-check.
  pub unique_index_li: Vec<UniqueIndexSpec>,
}

/// Result of one cross-partition move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveOutcome {
  /// Commit shape returned by the host.
  pub commit: CommitShape,
  /// Whether one-phase commit was forbidden for this move.
  pub one_pc_forbidden: bool,
  /// Trigger events in firing order.
  pub trigger_li: Vec<TriggerKind>,
}

/// Moves one row between two partitions.
///
/// The destination key must route to `dst_path`, the destination bound must
/// still accept it, every unique index must contain all partition key columns,
/// and no destination unique entry may conflict. The locked source row must
/// still equal `src_row.value`, so a stale planner image cannot overwrite a
/// concurrent modification. Any failure before commit rolls the host
/// transaction back; a backend that already committed with one phase reports
/// [`Error::OnePcForbidden`] without a rollback.
pub async fn move_row<H: MoveHost>(
  host: &mut H,
  dir: &PartitionDirectory,
  plan: &MovePlan,
) -> Result<MoveOutcome> {
  let src = dir
    .part(&plan.src_path)
    .ok_or(Error::InvalidPartitionPath)?;
  let dst = dir
    .part(&plan.dst_path)
    .ok_or(Error::InvalidPartitionPath)?;
  if !src.meta.state.accepts_write() {
    return Err(Error::NotAttached(src.meta.name.clone()));
  }
  if !dst.meta.state.accepts_write() {
    return Err(Error::NotAttached(dst.meta.name.clone()));
  }
  let src_route = dir.route(&plan.src_key_li)?;
  if src_route.path != plan.src_path {
    return Err(Error::InvalidBound(
      "source key does not belong to the source partition",
    ));
  }
  let dst_route = dir.route(&plan.dst_key_li)?;
  if dst_route.path != plan.dst_path {
    return Err(Error::InvalidBound(
      "destination key does not belong to the destination partition",
    ));
  }
  for index in &plan.unique_index_li {
    dir.validate_unique_index(&plan.dst_path, index.index_id, &index.key_col_li)?;
  }
  let cross = src.meta.phys_table_id != dst.meta.phys_table_id;
  host
    .begin_move(MoveTxnReq {
      src_phys_table_id: src.meta.phys_table_id,
      dst_phys_table_id: dst.meta.phys_table_id,
      forbid_one_pc: cross,
    })
    .await?;
  match execute_move(host, plan, src, dst, cross).await {
    Ok(outcome) => Ok(outcome),
    Err(err) => {
      // A backend that already reported a successful one-phase commit has
      // finished the transaction; rolling back is meaningless and would hide
      // the contract violation.
      if !matches!(err, Error::OnePcForbidden) {
        let _ = host.rollback_move().await;
      }
      Err(err)
    }
  }
}

/// Runs the ordered mutation and trigger sequence inside one transaction.
async fn execute_move<H: MoveHost>(
  host: &mut H,
  plan: &MovePlan,
  src: &Partition,
  dst: &Partition,
  cross: bool,
) -> Result<MoveOutcome> {
  let mut trigger_li = Vec::with_capacity(6);
  let locked = host
    .lock_row(src.meta.phys_table_id, &plan.src_row.key)
    .await?;
  let Some(locked_value) = locked else {
    return Err(Error::SourceRowMissing);
  };
  if locked_value != plan.src_row.value {
    // The planner image is stale: another transaction rewrote the row between
    // the read and the pessimistic lock. Moving the plan bytes would silently
    // discard that write.
    return Err(Error::SourceRowChanged);
  }
  debug!(
    "move row src_phys={} dst_phys={} key_len={}",
    src.meta.phys_table_id,
    dst.meta.phys_table_id,
    plan.src_row.key.len()
  );
  fire(
    host,
    TriggerKind::BeforeUpdate,
    src.meta.phys_table_id,
    &plan.src_row,
    Some(&plan.dst_row.value),
  )
  .await?;
  trigger_li.push(TriggerKind::BeforeUpdate);

  fire(
    host,
    TriggerKind::BeforeDelete,
    src.meta.phys_table_id,
    &plan.src_row,
    None,
  )
  .await?;
  trigger_li.push(TriggerKind::BeforeDelete);
  for index in &plan.src_row.index_li {
    host
      .delete_index(src.meta.phys_table_id, index.index_id, &index.key)
      .await?;
  }
  host
    .delete_row(src.meta.phys_table_id, &plan.src_row.key)
    .await?;
  fire(
    host,
    TriggerKind::AfterDelete,
    src.meta.phys_table_id,
    &plan.src_row,
    None,
  )
  .await?;
  trigger_li.push(TriggerKind::AfterDelete);

  for index in &plan.unique_index_li {
    let key = unique_key(&plan.dst_row, index.index_id)?;
    let conflict = host
      .unique_probe(UniqueProbe {
        phys_table_id: dst.meta.phys_table_id,
        index: index.clone(),
        key,
        exclude_row_key: (!cross).then(|| plan.src_row.key.clone()),
      })
      .await?;
    if conflict {
      return Err(Error::UniqueViolation(index.index_id));
    }
  }

  fire(
    host,
    TriggerKind::BeforeInsert,
    dst.meta.phys_table_id,
    &plan.dst_row,
    None,
  )
  .await?;
  trigger_li.push(TriggerKind::BeforeInsert);
  for index in &plan.dst_row.index_li {
    host
      .insert_index(dst.meta.phys_table_id, index.index_id, &index.key)
      .await?;
  }
  host
    .insert_row(
      dst.meta.phys_table_id,
      &plan.dst_row.key,
      &plan.dst_row.value,
    )
    .await?;
  fire(
    host,
    TriggerKind::AfterInsert,
    dst.meta.phys_table_id,
    &plan.dst_row,
    None,
  )
  .await?;
  trigger_li.push(TriggerKind::AfterInsert);
  fire(
    host,
    TriggerKind::Returning,
    dst.meta.phys_table_id,
    &plan.dst_row,
    None,
  )
  .await?;
  trigger_li.push(TriggerKind::Returning);

  let commit = host
    .commit_move(CommitReq {
      forbid_one_pc: cross,
    })
    .await?;
  if cross && commit == CommitShape::OnePc {
    return Err(Error::OnePcForbidden);
  }
  Ok(MoveOutcome {
    commit,
    one_pc_forbidden: cross,
    trigger_li,
  })
}

/// Fires one trigger event.
async fn fire<H: MoveHost>(
  host: &mut H,
  kind: TriggerKind,
  phys_table_id: i64,
  row: &RowImage,
  new_value: Option<&[u8]>,
) -> Result<()> {
  host
    .fire_trigger(TriggerEvent {
      kind,
      phys_table_id,
      key: row.key.clone(),
      value: row.value.clone(),
      new_value: new_value.map(<[u8]>::to_vec),
    })
    .await
}

/// Encoded key of one unique index in a row image.
fn unique_key(row: &RowImage, index_id: i64) -> Result<Vec<u8>> {
  row
    .index_li
    .iter()
    .find(|entry| entry.index_id == index_id)
    .map(|entry: &IndexKey| entry.key.clone())
    .ok_or(Error::Host(
      "destination row is missing a unique index entry",
    ))
}
