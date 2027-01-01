//! Initial copy replay and slot snapshot re-alignment for subscription sessions.

use hio_exec::{cold_pin, cold_stack};
use log::warn;

use super::*;

#[inline(never)]
pub(super) async fn run_initial_copy<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B, P>,
  snapshot_txn: bool,
) -> ReplResult<()> {
  sink.guard.check()?;
  let table_li = match cold_stack(sub.discover_publication_table_li()).await {
    Ok(table_li) => table_li,
    Err(err) => {
      if snapshot_txn {
        let _ = cold_stack(sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
  };
  let mut target_li = Vec::new();
  for published in table_li {
    if !sink.has_local_table(&published.schema, &published.table) {
      if snapshot_txn {
        let _ = cold_stack(sub.abort_snapshot_txn()).await;
      }
      return Err(ReplError::Hook(format!(
        "target table \"{}.{}\" not found in local database",
        published.schema, published.table
      )));
    }
    if !sink.is_table_copy_ready(&published.schema, &published.table) {
      target_li.push(published);
    }
  }
  if target_li.is_empty() {
    if snapshot_txn {
      sink.guard.check()?;
      cold_stack(sub.commit_snapshot_txn()).await?;
    }
    return Ok(());
  }

  // Persist every pending target as `Init` before the copy loop so a partial
  // multi-table failure can never leave only `Ready` tables in the sync row.
  let pending_li: Vec<(String, String)> = target_li
    .iter()
    .map(|published| (published.schema.clone(), published.table.clone()))
    .collect();
  if let Err(err) = cold_stack(sink.register_pending_tables(&pending_li)).await {
    if snapshot_txn {
      let _ = cold_stack(sub.abort_snapshot_txn()).await;
    }
    return Err(err);
  }

  for published in &target_li {
    sink.guard.check()?;
    sink.begin_table_copy(&published.schema, &published.table);
    if let Err(err) = cold_pin(|| {
      sub.copy_initial_table(
        &published.schema,
        &published.table,
        &published.row_filter,
        &mut *sink,
      )
    })
    .await
    {
      if snapshot_txn {
        let _ = cold_stack(sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
    sink.guard.check()?;
    if let Err(err) = cold_stack(sink.finish_table_copy(&published.schema, &published.table)).await
    {
      if snapshot_txn {
        let _ = cold_stack(sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
  }

  if snapshot_txn {
    // A failed remote COMMIT must abort the copy so the caller resets the
    // durable phases instead of marking the tables complete.
    sink.guard.check()?;
    cold_stack(sub.commit_snapshot_txn()).await.map_err(|err| {
      warn!("subscription snapshot transaction commit failed, aborting initial copy: {err}");
      err
    })?;
  }
  Ok(())
}

#[inline(never)]
pub(super) async fn reset_and_pin_slot_snapshot<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B, P>,
  entry: &SubscriptionEntry,
  start_lsn: &mut u64,
) -> ReplResult<()> {
  let (consistent_point, snapshot_opt) =
    cold_stack(sub.read_slot_snapshot(&entry.slot_name)).await?;
  if consistent_point == 0 {
    return Err(ReplError::Protocol(format!(
      "replication slot \"{}\" has no consistent point for initial copy",
      entry.slot_name
    )));
  }
  let Some(snapshot_name) = snapshot_opt else {
    return Err(ReplError::Protocol(format!(
      "replication slot \"{}\" has no reusable exported snapshot",
      entry.slot_name
    )));
  };
  cold_stack(sub.begin_imported_snapshot_txn(&snapshot_name)).await?;
  let sub_ref = &mut *sub;
  let sink_ref = &mut *sink;
  let snapshot_ref = snapshot_name.as_str();
  let result: ReplResult<()> = cold_pin(move || async move {
    // Re-read the slot right after importing its snapshot and before touching
    // any local sync state: a slot recreated or advanced in between no longer
    // describes this cutover.
    let (confirm_point, confirm_snapshot) =
      cold_stack(sub_ref.read_slot_snapshot(&entry.slot_name))
        .await
        .map_err(|err| {
          ReplError::Protocol(format!(
            "replication slot \"{}\" cutover re-read failed: {err}",
            entry.slot_name
          ))
        })?;
    if confirm_point != consistent_point || confirm_snapshot.as_deref() != Some(snapshot_ref) {
      return Err(ReplError::Protocol(format!(
        "replication slot \"{}\" cutover changed while importing its snapshot",
        entry.slot_name
      )));
    }
    sink_ref.guard.check()?;
    if sink_ref.initial_copy_needs_reset() {
      cold_pin(|| sink_ref.reset_initial_copy()).await?;
    }
    sink_ref.inner.set_applied_lsn(consistent_point);
    cold_stack(sink_ref.inner.persist_subscription_sync()).await?;
    Ok(())
  })
  .await;
  if let Err(err) = result {
    let _ = cold_stack(sub.abort_snapshot_txn()).await;
    return Err(err);
  }
  *start_lsn = consistent_point;
  Ok(())
}
