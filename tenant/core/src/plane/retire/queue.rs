//! Durable task ownership and bounded retire queue paging.

use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, TenantRetireTaskRow, TenantRetireTaskRowKey, TenantRow,
  TenantRowKey,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_type::{RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::{AllocCategory, ROUTE_KIND_RETIRE_DONE, decode_row_buf},
  model::tenant_meta_from_row,
  plane::{TenantPlane, now_ms, retire_done_route_key},
};

const SCAN_LIMIT: usize = 256;
// The tenant's existing completion key also serializes competing task producers.
// Readers only treat ROUTE_KIND_RETIRE_DONE as a completed retirement.
pub(super) const ROUTE_KIND_RETIRE_PENDING: u8 = 4;
// A durable claim survives a restart between cleanup steps. Resource cursors
// remain independent and must not downgrade an existing claim.
pub(super) const FINALIZING: u8 = 3;
pub(super) const SUPERSEDED: u8 = 4;
// A non-cascading request must remain non-cascading after a lost response.
pub(super) const DIRECT: u8 = 5;

fn queue_error(err: anydb_spi_rel::RelErr) -> Error {
  match Error::from(err) {
    Error::Kv(KvErr::Conflict | KvErr::AlreadyExists) => Error::Conflict,
    other => other,
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Enqueue {
  Cascade,
  ScannedChild,
  Prepare,
  Direct,
  Descendant,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Direct deletion only releases a previously empty tenant. Its recovery
  /// must not drain databases or resources created by a concurrent request.
  pub fn is_direct_retirement(task: &TenantRetireTaskRow) -> bool {
    task.phase == DIRECT
  }

  // Check a page entry without claiming a parent that still has children.
  pub(super) async fn checked_retire_task(
    &self,
    target: TenantId,
    token: u64,
    recovery: Option<&TenantRetireTaskRow>,
  ) -> Result<Option<TenantRetireTaskRow>> {
    self.retire_task(target, token, recovery, false).await
  }

  // Keep the durable mode so recovery never widens a non-cascading request.
  pub(super) async fn begin_retire_finish(
    &self,
    target: TenantId,
    token: u64,
  ) -> Result<Option<TenantRetireTaskRow>> {
    self.retire_task(target, token, None, true).await
  }

  async fn retire_task(
    &self,
    target: TenantId,
    token: u64,
    recovery: Option<&TenantRetireTaskRow>,
    claim: bool,
  ) -> Result<Option<TenantRetireTaskRow>> {
    if target.is_root() || token == 0 {
      return Err(Error::PermissionDenied);
    }
    let mut txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await?;
    let key = TenantRetireTaskRowKey {
      root_id: TenantId::ROOT.get(),
      task_id: token,
    };
    let task = TenantRetireTaskRow::get(&txn, &key).await?;
    let marker_key = GlobalRouteRowKey {
      route_key: retire_done_route_key(target),
    };
    let marker = GlobalRouteRow::get(&txn, &marker_key).await?;
    if (recovery.is_some() && task.as_ref() != recovery)
      || task
        .as_ref()
        .is_some_and(|row| row.tenant_id != target.get() || row.key() != key)
    {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    if let Some(row) = &marker {
      if row.tenant_id != target.get()
        || row.route_key != marker_key.route_key
        || !matches!(row.kind, ROUTE_KIND_RETIRE_PENDING | ROUTE_KIND_RETIRE_DONE)
        || (row.resource_id != token && !(row.kind == ROUTE_KIND_RETIRE_DONE && recovery.is_some()))
      {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      if row.kind == ROUTE_KIND_RETIRE_DONE {
        // A crash may have left the completed row in the queue. Only recovery
        // may also prune a different token, never an explicit stale finish.
        if task.is_some() && (claim || recovery.is_some()) {
          if TenantRow::get(
            &txn,
            &TenantRowKey {
              tenant_id: target.get(),
            },
          )
          .await?
          .is_some()
          {
            txn.rollback().await?;
            return Err(Error::Conflict);
          }
          TenantRetireTaskRow::remove(&mut txn, &key).await?;
          txn.commit().await.map_err(queue_error)?;
        } else {
          txn.rollback().await?;
        }
        return Ok(None);
      }
    }
    let Some(mut task) = task else {
      txn.rollback().await?;
      return if marker.is_some() || self.load_tenant(target).await?.is_some() {
        Err(Error::Conflict)
      } else {
        Err(Error::NotFound)
      };
    };
    if !claim || (matches!(task.phase, FINALIZING | DIRECT) && marker.is_some()) {
      txn.rollback().await?;
      return Ok(Some(task));
    }
    // Re-prepare removes this exact row. Writing the phase in the checking
    // transaction makes the two commits mutually exclusive, even across shards.
    task.phase = FINALIZING;
    TenantRetireTaskRow::put(&mut txn, &task).await?;
    if marker.is_none() {
      // Publish one owner atomically when recovery claims an unmarked row so
      // no competing token can start cleanup.
      GlobalRouteRow::put(&mut txn, &pending_marker(marker_key, target, token)).await?;
    }
    txn.commit().await.map_err(queue_error)?;
    Ok(Some(task))
  }

  /// Validates a recovery page entry before engine cleanup. If a direct child
  /// was absent from the completed frozen sweep, queues it instead. Returns
  /// false for a stale task or a child already added by another producer.
  /// A stale row is removed only after the tenant is gone and its completion
  /// receipt identifies another token.
  pub async fn resume_retire_task(
    &self,
    task: &TenantRetireTaskRow,
    missing_child: Option<TenantId>,
  ) -> Result<bool> {
    let parent = TenantId::new(task.tenant_id)
      .filter(|id| !id.is_root() && task.task_id != 0)
      .ok_or(Error::PermissionDenied)?;
    match self
      .checked_retire_task(parent, task.task_id, Some(task))
      .await
    {
      Ok(current) if current.as_ref() == Some(task) => {}
      Ok(_) | Err(Error::NotFound | Error::Conflict) => return Ok(false),
      Err(err) => return Err(err),
    }
    if task.phase == DIRECT && (missing_child.is_some() || !self.direct_leaf(parent).await?) {
      return Ok(false);
    }
    if let Some(child) = missing_child {
      let meta = self
        .load_tenant_uncached(child)
        .await?
        .ok_or(Error::NotFound)?;
      if child.is_root() || meta.parent_id != parent.get() {
        return Err(Error::PermissionDenied);
      }
    } else {
      self.ensure_children_retired(parent).await?;
    }
    // A parent must own the durable cleanup claim before it can suspend
    // a child. A concurrent direct deletion writes the same task row.
    match self
      .retire_task(parent, task.task_id, Some(task), true)
      .await
    {
      Ok(Some(_)) => {}
      Ok(None) | Err(Error::NotFound | Error::Conflict) => return Ok(false),
      Err(err) => return Err(err),
    }
    let Some(child) = missing_child else {
      return Ok(true);
    };
    Ok(
      self
        .enqueue_retire_task(child, Enqueue::ScannedChild)
        .await?
        .is_some(),
    )
  }

  // Recovery queues only children that lack a pending task. The per-tenant key
  // covers the task in the same commit as the task itself. Only explicit
  // re-preparation may replace an existing token.
  pub(super) async fn enqueue_retire_task(
    &self,
    target: TenantId,
    mode: Enqueue,
  ) -> Result<Option<u64>> {
    let task_id = self.alloc_id(AllocCategory::RetireTask).await?;
    let mut txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await?;
    let marker = GlobalRouteRowKey {
      route_key: retire_done_route_key(target),
    };
    if let Some(row) = GlobalRouteRow::get(&txn, &marker).await? {
      if row.kind != ROUTE_KIND_RETIRE_PENDING
        || row.tenant_id != target.get()
        || row.route_key != marker.route_key
      {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      let old_key = TenantRetireTaskRowKey {
        root_id: TenantId::ROOT.get(),
        task_id: row.resource_id,
      };
      let Some(old) = TenantRetireTaskRow::get(&txn, &old_key).await? else {
        txn.rollback().await?;
        return Err(Error::Conflict);
      };
      if old.tenant_id != target.get() || old.key() != old_key {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      if mode == Enqueue::Descendant || (mode == Enqueue::Direct && old.phase == DIRECT) {
        txn.rollback().await?;
        return Ok(Some(old.task_id));
      }
      if mode == Enqueue::Cascade && old.phase == DIRECT {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      if !matches!(mode, Enqueue::Prepare | Enqueue::Direct) {
        txn.rollback().await?;
        return Ok(None);
      }
      if row.resource_id >= task_id || matches!(old.phase, FINALIZING | DIRECT) {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      // Direct removal invalidates earlier prepared tokens. Recovery prunes
      // their old rows only after it observes the winning receipt.
      if mode == Enqueue::Prepare {
        TenantRetireTaskRow::remove(&mut txn, &old_key).await?;
      } else {
        // Serialize direct deletion with an in-flight phase change on this
        // exact row. Preserve its identity until recovery observes the receipt.
        let mut stale = old;
        stale.phase = SUPERSEDED;
        TenantRetireTaskRow::put(&mut txn, &stale).await?;
      }
    }
    // Publish the suspension and the task together. A rejected cascade or
    // a lost race with direct removal must leave the tenant unchanged.
    let suspended = if matches!(
      mode,
      Enqueue::Cascade | Enqueue::Prepare | Enqueue::ScannedChild | Enqueue::Descendant
    ) {
      let key = TenantRowKey {
        tenant_id: target.get(),
      };
      if let Some(mut row) = TenantRow::get(&txn, &key).await? {
        if !row.suspended || mode == Enqueue::Prepare {
          row.suspended = true;
          row.epoch = row.epoch.saturating_add(1);
          row.updated_ms = now_ms();
          TenantRow::put(&mut txn, &row).await?;
        }
        Some(tenant_meta_from_row(row))
      } else if mode == Enqueue::Descendant {
        None
      } else {
        txn.rollback().await?;
        return Err(Error::NotFound);
      }
    } else {
      None
    };
    TenantRetireTaskRow::put(
      &mut txn,
      &TenantRetireTaskRow {
        root_id: TenantId::ROOT.get(),
        task_id,
        tenant_id: target.get(),
        phase: if mode == Enqueue::Direct { DIRECT } else { 1 },
        cursor: Vec::new(),
        created_ms: now_ms(),
      },
    )
    .await?;
    GlobalRouteRow::put(&mut txn, &pending_marker(marker, target, task_id)).await?;
    txn.commit().await.map_err(queue_error)?;
    if let Some(meta) = suspended {
      self.cache_committed_tenant(meta).await?;
    }
    Ok(Some(task_id))
  }

  pub(super) async fn list_retire_tasks(
    &self,
    after_task_id: u64,
  ) -> Result<Vec<TenantRetireTaskRow>> {
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let start = if after_task_id == 0 {
      Vec::new()
    } else {
      let Some(next_id) = after_task_id.checked_add(1) else {
        return Ok(Vec::new());
      };
      TenantRetireTaskRowKey {
        root_id: TenantId::ROOT.get(),
        task_id: next_id,
      }
      .to_handle()
      .into_vec()
    };
    let txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await?;
    let range = RowRange::forward(shard, start, Vec::new(), SCAN_LIMIT);
    let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    while out.len() < SCAN_LIMIT && scan.next_batch(&mut batch, SCAN_LIMIT - out.len()).await? > 0 {
      for raw in batch.iter() {
        let row: TenantRetireTaskRow = decode_row_buf(raw, &mut scratch)?;
        out.push(row);
      }
    }
    txn.rollback().await?;
    Ok(out)
  }
}

fn pending_marker(key: GlobalRouteRowKey, target: TenantId, token: u64) -> GlobalRouteRow {
  GlobalRouteRow {
    route_key: key.route_key,
    tenant_id: target.get(),
    engine_id: 0,
    resource_id: token,
    kind: ROUTE_KIND_RETIRE_PENDING,
  }
}
