//! Tenant deletion, cascade retirement queue, and `TenantDestroySpi` implementation.

use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, TenantChildRow, TenantChildRowKey, TenantRetireTaskRow,
  TenantRetireTaskRowKey,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::{Error as SpiError, Result as SpiResult, TenantDestroySpi};
use anydb_spi_type::{DeadlineMs, RowScratch, TenantId};

use crate::{
  auth::to_spi_err,
  error::{Error, Result},
  key::{
    ALLOC_RETIRE_TASK, child_quota_key, decode_quota_cnt, decode_row_bytes,
    tenant_colocation_range,
  },
  plane::{TenantPlane, now_ms, push_unique_fence, resource_owner_route_key, slug_route_key},
};

const SCAN_LIMIT: usize = 4096;

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Deletes a tenant subtree entry immediately after it is empty, or queues cascade retirement.
  pub async fn delete_tenant(&self, caller: TenantId, target: TenantId, cascade: bool) -> Result<bool> {
    if target.is_root() {
      return Err(Error::PermissionDenied);
    }
    let meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if !meta.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    let child_li = self.children_of(target).await?;
    if !child_li.is_empty() && !cascade {
      return Err(Error::Conflict);
    }
    let resource_li = self.resources_of(target).await?;
    if !resource_li.is_empty() && !cascade {
      return Err(Error::Conflict);
    }
    if cascade {
      self.set_suspended(caller, target, true).await?;
      let task_id = self.alloc_global_u8(ALLOC_RETIRE_TASK).await?;
      let mut txn = self.begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE).await?;
      TenantRetireTaskRow::put(
        &mut txn,
        &TenantRetireTaskRow {
          root_id: TenantId::ROOT.get(),
          task_id,
          tenant_id: target.get(),
          phase: 1,
          cursor: Vec::new(),
          created_ms: now_ms(),
        },
      )
      .await?;
      txn.commit().await?;
      return Ok(false);
    }
    self.finalize_tenant(target).await?;
    Ok(true)
  }

  /// Advances the background cascade retirement state machine by one step.
  pub async fn retire_step(&self) -> Result<bool> {
    let txn = self.begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE).await?;
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut task_li = Vec::new();
    while scan.next_batch(&mut batch, SCAN_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: TenantRetireTaskRow = decode_row_bytes(raw.val, &mut scratch)?;
        task_li.push(row);
      }
    }
    txn.rollback().await?;

    if task_li.is_empty() {
      return Ok(false);
    }
    let mut queued_children = Vec::new();
    for task in &task_li {
      let Some(target) = TenantId::new(task.tenant_id) else {
        self.delete_retire_task(TenantId::ROOT, task.task_id).await?;
        return Ok(true);
      };
      if self.load_tenant(target).await?.is_none() {
        self.delete_retire_task(TenantId::ROOT, task.task_id).await?;
        return Ok(true);
      }
      let child_li = self.children_of(target).await?;
      if child_li.is_empty() {
        self.finalize_tenant(target).await?;
        self.delete_retire_task(TenantId::ROOT, task.task_id).await?;
        return Ok(true);
      }
      queued_children.push((target, child_li));
    }

    if !queued_children.is_empty() {
      let existing_targets: Vec<u64> = task_li.iter().map(|t| t.tenant_id).collect();
      let mut added = false;
      for (_parent, child_li) in queued_children {
        for child in child_li {
          match self.set_suspended(TenantId::ROOT, child, true).await {
            Ok(_) | Err(Error::NotFound) => {}
            Err(err) => return Err(err),
          }
          if !existing_targets.contains(&child.get()) {
            let task_id = self.alloc_global_u8(ALLOC_RETIRE_TASK).await?;
            let mut wtxn = self.begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE).await?;
            TenantRetireTaskRow::put(
              &mut wtxn,
              &TenantRetireTaskRow {
                root_id: TenantId::ROOT.get(),
                task_id,
                tenant_id: child.get(),
                phase: 1,
                cursor: Vec::new(),
                created_ms: now_ms(),
              },
            )
            .await?;
            wtxn.commit().await?;
            added = true;
          }
        }
      }
      return Ok(added);
    }
    Ok(false)
  }

  /// Drains the cascade retirement queue completely.
  pub async fn drain_retire(&self) -> Result<usize> {
    let mut steps = 0usize;
    while self.retire_step().await? {
      steps += 1;
      if steps > 1_000_000 {
        return Err(Error::Unsupported("retire queue did not terminate"));
      }
    }
    Ok(steps)
  }

  async fn delete_retire_task(&self, root_id: TenantId, task_id: u64) -> Result<()> {
    let mut txn = self.begin_rel(root_id, TenantRetireTaskRow::TABLE).await?;
    TenantRetireTaskRow::remove(
      &mut txn,
      &TenantRetireTaskRowKey {
        root_id: root_id.get(),
        task_id,
      },
    )
    .await?;
    txn.commit().await?;
    Ok(())
  }

  async fn finalize_tenant(&self, target: TenantId) -> Result<()> {
    let Some(meta) = self.load_tenant(target).await? else {
      return Ok(());
    };
    let resource_li = self.resources_of(target).await?;

    if let Some(parent_id) = TenantId::new(meta.parent_id)
      && parent_id != target
    {
      let edge_key_parts = TenantChildRowKey {
        parent_id: parent_id.get(),
        name: meta.name.clone(),
      };
      let table = self.rel.table_handle(TenantChildRow::TABLE)?;
      let edge_key = table
        .row_key(&edge_key_parts.shard_key(), &edge_key_parts.to_handle())?
        .into_vec();
      let qkey = child_quota_key(parent_id);
      let mut ptxn = self.store().begin(None).await?;
      if let Some(raw_edge) = ptxn.get(&edge_key, None).await? {
        let edge: TenantChildRow = decode_row_bytes(&raw_edge, &mut RowScratch::new())?;
        if edge.child_id == target.get() {
          let mut fence_li = Vec::new();
          push_unique_fence(self.store(), &mut fence_li, &edge_key)?;
          ptxn.delete(edge_key)?;
          if let Some(raw_used) = ptxn.get(&qkey, None).await? {
            let used = decode_quota_cnt(Some(&raw_used))?;
            let next_used = used
              .checked_sub(1)
              .ok_or(Error::InvalidRow("child quota underflow"))?
              .to_be_bytes()
              .to_vec();
            push_unique_fence(self.store(), &mut fence_li, &qkey)?;
            ptxn.put_cond(qkey, next_used, WriteCond::IfPresent)?;
          }
          match ptxn.commit(&fence_li, None).await {
            Ok(_) => {}
            Err(KvErr::Conflict | KvErr::AlreadyExists) => return Err(Error::Conflict),
            Err(err) => return Err(Error::Kv(err)),
          }
        } else {
          ptxn.rollback().await?;
        }
      } else {
        ptxn.rollback().await?;
      }
    }

    if meta.route_slug.is_some() || !resource_li.is_empty() {
      let mut rtxn = self.begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE).await?;
      let mut dirty = false;
      if let Some(slug) = &meta.route_slug {
        let key = GlobalRouteRowKey {
          route_key: slug_route_key(slug),
        };
        if let Some(route) = GlobalRouteRow::get(&rtxn, &key).await?
          && route.tenant_id == target.get()
        {
          GlobalRouteRow::remove(&mut rtxn, &key).await?;
          dirty = true;
        }
      }
      for res in &resource_li {
        let key = GlobalRouteRowKey {
          route_key: resource_owner_route_key(res.resource_id),
        };
        if let Some(route) = GlobalRouteRow::get(&rtxn, &key).await?
          && route.tenant_id == target.get()
        {
          GlobalRouteRow::remove(&mut rtxn, &key).await?;
          dirty = true;
        }
      }
      if dirty {
        rtxn.commit().await?;
      } else {
        rtxn.rollback().await?;
      }
    }

    let (start, end) = tenant_colocation_range(target)?;
    let fence = self.rel.kv().shard_fence(&start)?;
    self
      .rel
      .kv()
      .delete_range(&[fence], &start, &end, None)
      .await?;
    self.gate_cache.borrow_mut().remove(&target.get());
    self.meta_cache.borrow_mut().remove(&target.get());
    self.rule_cache.borrow_mut().remove(&target.get());
    self.rule_epoch.borrow_mut().remove(&target.get());
    Ok(())
  }
}

impl<S: KvStore + Clone> TenantDestroySpi for TenantPlane<S> {
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    _deadline: Option<DeadlineMs>,
  ) -> SpiResult<u64> {
    if tenant_id.is_root() {
      return Err(SpiError::PermissionDenied);
    }
    let _ = self
      .set_suspended(TenantId::ROOT, tenant_id, true)
      .await
      .map_err(to_spi_err)?;
    let task_id = self
      .alloc_global_u8(ALLOC_RETIRE_TASK)
      .await
      .map_err(to_spi_err)?;
    let mut txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await
      .map_err(to_spi_err)?;
    TenantRetireTaskRow::put(
      &mut txn,
      &TenantRetireTaskRow {
        root_id: TenantId::ROOT.get(),
        task_id,
        tenant_id: tenant_id.get(),
        phase: 1,
        cursor: Vec::new(),
        created_ms: now_ms(),
      },
    )
    .await
    .map_err(|e| to_spi_err(Error::from(e)))?;
    txn
      .commit()
      .await
      .map_err(|e| to_spi_err(Error::from(e)))?;
    Ok(task_id)
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    _deadline: Option<DeadlineMs>,
  ) -> SpiResult<()> {
    if tenant_id.is_root() {
      return Err(SpiError::PermissionDenied);
    }
    let child_li = self.children_of(tenant_id).await.map_err(to_spi_err)?;
    if !child_li.is_empty() {
      let _ = self.drain_retire().await.map_err(to_spi_err)?;
    }
    if self.load_tenant(tenant_id).await.map_err(to_spi_err)?.is_some() {
      self.finalize_tenant(tenant_id).await.map_err(to_spi_err)?;
    }
    let _ = self
      .delete_retire_task(TenantId::ROOT, reclaim_token)
      .await;
    Ok(())
  }
}
