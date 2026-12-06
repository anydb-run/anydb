//! Atomic cross-partition row movement.
//!
//! A row move never opens or commits its own transaction: it runs inside the
//! caller's enclosing Percolator transaction behind a savepoint, so a multi-row
//! `UPDATE` keeps statement atomicity and an explicit `BEGIN ... ROLLBACK`
//! keeps transaction atomicity. Uniqueness is enforced with an atomic
//! `Assertion::NotExist` index insert, and PostgreSQL `AFTER` triggers fire
//! only after every mutation and constraint check succeeded.

use anydb_base::TimeoutBudget;
use log::{debug, warn};

use crate::{
  error::{Error, Result},
  host::{IndexKey, MoveHost, RowImage, TriggerEvent, TriggerKind, UniqueIndexSpec, UniqueProbe},
  scheme::{Partition, PartitionDirectory},
  value::PartValue,
};

/// Everything the coordinator needs to move one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovePlan {
  /// Catalog epoch the statement was planned against.
  pub catalog_epoch: u64,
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
  /// Whether the move crossed physical tables.
  pub cross_partition: bool,
  /// Trigger events in firing order.
  pub trigger_li: Vec<TriggerKind>,
}

/// Moves one row between two partitions inside the caller's transaction.
pub async fn move_row<H: MoveHost>(
  host: &mut H,
  dir: &PartitionDirectory,
  plan: &MovePlan,
  budget: TimeoutBudget,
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
    dir.validate_unique_index(
      &plan.dst_path,
      index.index_id,
      &index.key_col_li,
      index.partitioned,
    )?;
  }
  let cross = src.meta.phys_table_id != dst.meta.phys_table_id;
  host.savepoint(budget).await?;
  if let Err(err) = host.verify_catalog_epoch(plan.catalog_epoch, budget).await {
    if let Err(rollback) = host.rollback_to_savepoint(budget).await {
      warn!("move row savepoint rollback failed: {rollback}");
    }
    return Err(err);
  }
  match execute_move(host, plan, src, dst, cross, budget).await {
    Ok(outcome) => {
      host.release_savepoint(budget).await?;
      Ok(outcome)
    }
    Err(err) => {
      if let Err(rollback) = host.rollback_to_savepoint(budget).await {
        warn!("move row savepoint rollback failed: {rollback}");
      }
      Err(err)
    }
  }
}

/// Runs the ordered mutation and trigger sequence inside one savepoint.
async fn execute_move<H: MoveHost>(
  host: &mut H,
  plan: &MovePlan,
  src: &Partition,
  dst: &Partition,
  cross: bool,
  budget: TimeoutBudget,
) -> Result<MoveOutcome> {
  let mut trigger_li = Vec::with_capacity(7);
  let locked = host
    .lock_row(src.meta.phys_table_id, &plan.src_row.key, budget)
    .await?;
  let Some(locked_value) = locked else {
    return Err(Error::SourceRowMissing);
  };
  if locked_value != plan.src_row.value {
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
    budget,
  )
  .await?;
  trigger_li.push(TriggerKind::BeforeUpdate);
  if cross {
    fire(
      host,
      TriggerKind::BeforeDelete,
      src.meta.phys_table_id,
      &plan.src_row,
      None,
      budget,
    )
    .await?;
    trigger_li.push(TriggerKind::BeforeDelete);
  }

  for index in &plan.src_row.index_li {
    host
      .delete_index(src.meta.phys_table_id, index.index_id, &index.key, budget)
      .await?;
  }
  host
    .delete_row(src.meta.phys_table_id, &plan.src_row.key, budget)
    .await?;

  // Constraint checks run after the old row is gone but before the new one is
  // written, so the statement's own old entry never self-collides.
  for index in &plan.unique_index_li {
    let Some(key) = unique_key(&plan.dst_row, index.index_id)? else {
      continue;
    };
    let conflict = host
      .unique_probe(
        UniqueProbe {
          phys_table_id: dst.meta.phys_table_id,
          index: index.clone(),
          key: Some(key),
          exclude_row_key: (!cross).then(|| plan.src_row.key.clone()),
        },
        budget,
      )
      .await?;
    if conflict {
      return Err(Error::UniqueViolation(index.index_id));
    }
  }

  if cross {
    fire(
      host,
      TriggerKind::BeforeInsert,
      dst.meta.phys_table_id,
      &plan.dst_row,
      None,
      budget,
    )
    .await?;
    trigger_li.push(TriggerKind::BeforeInsert);
  }
  for index in &plan.dst_row.index_li {
    let unique = plan
      .unique_index_li
      .iter()
      .any(|spec| spec.index_id == index.index_id);
    host
      .insert_index(dst.meta.phys_table_id, index, unique, budget)
      .await?;
  }
  host
    .insert_row(
      dst.meta.phys_table_id,
      &plan.dst_row.key,
      &plan.dst_row.value,
      budget,
    )
    .await?;

  // PostgreSQL defers AFTER triggers until the mutations succeeded.
  if cross {
    fire(
      host,
      TriggerKind::AfterDelete,
      src.meta.phys_table_id,
      &plan.src_row,
      None,
      budget,
    )
    .await?;
    trigger_li.push(TriggerKind::AfterDelete);
    fire(
      host,
      TriggerKind::AfterInsert,
      dst.meta.phys_table_id,
      &plan.dst_row,
      None,
      budget,
    )
    .await?;
    trigger_li.push(TriggerKind::AfterInsert);
  } else {
    fire(
      host,
      TriggerKind::AfterUpdate,
      dst.meta.phys_table_id,
      &plan.dst_row,
      None,
      budget,
    )
    .await?;
    trigger_li.push(TriggerKind::AfterUpdate);
  }
  fire(
    host,
    TriggerKind::Returning,
    dst.meta.phys_table_id,
    &plan.dst_row,
    None,
    budget,
  )
  .await?;
  trigger_li.push(TriggerKind::Returning);
  Ok(MoveOutcome {
    cross_partition: cross,
    trigger_li,
  })
}

/// Fires one trigger event without cloning the row payloads.
async fn fire<H: MoveHost>(
  host: &mut H,
  kind: TriggerKind,
  phys_table_id: i64,
  row: &RowImage,
  new_value: Option<&[u8]>,
  budget: TimeoutBudget,
) -> Result<()> {
  host
    .fire_trigger(
      TriggerEvent {
        kind,
        phys_table_id,
        key: &row.key,
        value: &row.value,
        new_value,
      },
      budget,
    )
    .await
}

/// Encoded key of one unique index in a destination row image.
///
/// A partial index, or a row whose key contains a SQL `NULL` where the index is
/// not `NULLS NOT DISTINCT`, carries no entry and needs no probe.
fn unique_key(row: &RowImage, index_id: i64) -> Result<Option<Vec<u8>>> {
  Ok(
    row
      .index_li
      .iter()
      .find(|entry| entry.index_id == index_id)
      .map(|entry: &IndexKey| entry.key.clone()),
  )
}
