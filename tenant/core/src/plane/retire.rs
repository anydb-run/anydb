//! Tenant deletion, cascade retirement queue, and `TenantDestroySpi` implementation.

use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, ResourceRow, ResourceRowKey, TenantChildRow,
  TenantChildRowKey, TenantRetireTaskRow, TenantRetireTaskRowKey,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineChain, EngineEnd, EngineHub, TenantDestroySpi, TenantErr,
  TenantResult, TriggerCtx,
};
use anydb_spi_type::{DeadlineMs, EngineId, PrincipalId, RowScratch, TenantId};
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::to_spi_err,
  error::{Error, Result},
  key::{
    ALLOC_RETIRE_TASK, ROUTE_KIND_RETIRE_DONE, child_quota_key, decode_quota_cnt, decode_row_bytes,
    tenant_colocation_range,
  },
  model::{RESOURCE_PROVISIONING, RESOURCE_RETIRED},
  plane::{
    TenantPlane, now_ms, push_unique_fence, resource_owner_route_key, retire_done_route_key,
    slug_route_key,
  },
  resource::RESOURCE_RECOVERY_PAGE_LIMIT,
};

const SCAN_LIMIT: usize = 256;

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Deletes a tenant subtree entry immediately after it is empty, or queues cascade retirement.
  pub async fn delete_tenant(
    &self,
    caller: TenantId,
    target: TenantId,
    cascade: bool,
  ) -> Result<bool> {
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
    let resource_li = self.pending_retire_resources_of(target).await?;
    if !resource_li.is_empty() && !cascade {
      return Err(Error::Conflict);
    }
    if cascade {
      self.set_suspended(caller, target, true).await?;
      let task_id = self.alloc_global_u8(ALLOC_RETIRE_TASK).await?;
      let mut txn = self
        .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
        .await?;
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
    self.record_retire_done(target, 0).await?;
    Ok(true)
  }

  async fn list_retire_tasks(&self) -> Result<Vec<TenantRetireTaskRow>> {
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let mut start = Vec::new();
    let mut out = Vec::new();
    loop {
      let txn = self
        .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
        .await?;
      let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), SCAN_LIMIT);
      let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut page_cnt = 0usize;
      let mut last_task_id = 0u64;
      while scan.next_batch(&mut batch, SCAN_LIMIT).await? > 0 {
        for raw in batch.iter() {
          let row: TenantRetireTaskRow = decode_row_bytes(raw.val, &mut scratch)?;
          last_task_id = row.task_id;
          page_cnt = page_cnt.saturating_add(1);
          out.push(row);
        }
      }
      txn.rollback().await?;
      if page_cnt < SCAN_LIMIT {
        break;
      }
      let Some(next_id) = last_task_id.checked_add(1) else {
        break;
      };
      start = TenantRetireTaskRowKey {
        root_id: TenantId::ROOT.get(),
        task_id: next_id,
      }
      .to_handle()
      .into_vec();
    }
    Ok(out)
  }

  /// Advances the background cascade retirement state machine by one step.
  pub async fn retire_step(&self) -> Result<bool> {
    self.retire_step_inner(None::<&EngineHub<EngineEnd>>).await
  }

  /// Advances the background cascade retirement state machine by one step, retiring
  /// engine resources via `hub` before deleting the tenant directory.
  pub async fn retire_step_with_hub<H: EngineChain>(&self, hub: &EngineHub<H>) -> Result<bool> {
    self.retire_step_inner(Some(hub)).await
  }

  async fn retire_step_inner<H: EngineChain>(&self, hub: Option<&EngineHub<H>>) -> Result<bool> {
    let task_li = self.list_retire_tasks().await?;

    if task_li.is_empty() {
      return Ok(false);
    }
    let mut queued_children = Vec::new();
    for task in &task_li {
      let Some(target) = TenantId::new(task.tenant_id) else {
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        return Ok(true);
      };
      if self.load_tenant_uncached(target).await?.is_none() {
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        return Ok(true);
      }
      let child_li = self.children_of(target).await?;
      if child_li.is_empty() {
        self.retire_leaf_resources(target, task, hub).await?;
        self.finalize_tenant(target).await?;
        self.record_retire_done(target, 0).await?;
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        return Ok(true);
      }
      queued_children.push((target, child_li));
    }

    if !queued_children.is_empty() {
      let existing_targets: HashSet<u64> = task_li.iter().map(|t| t.tenant_id).collect();
      let mut added = false;
      for (_parent, child_li) in queued_children {
        for child in child_li {
          match self.set_suspended(TenantId::ROOT, child, true).await {
            Ok(_) | Err(Error::NotFound) => {}
            Err(err) => return Err(err),
          }
          if !existing_targets.contains(&child.get()) {
            let task_id = self.alloc_global_u8(ALLOC_RETIRE_TASK).await?;
            let mut wtxn = self
              .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
              .await?;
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

  /// Drains the cascade retirement queue completely while retiring leaf engine resources via `hub`.
  pub async fn drain_retire_with_hub<H: EngineChain>(&self, hub: &EngineHub<H>) -> Result<usize> {
    let mut steps = 0usize;
    while self.retire_step_with_hub(hub).await? {
      steps += 1;
      if steps > 1_000_000 {
        return Err(Error::Unsupported("retire queue did not terminate"));
      }
    }
    Ok(steps)
  }

  async fn advance_retire_task_cursor(
    &self,
    task: &TenantRetireTaskRow,
    resource_id: u64,
  ) -> Result<()> {
    let mut txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await?;
    let key = TenantRetireTaskRowKey {
      root_id: task.root_id,
      task_id: task.task_id,
    };
    if let Some(mut row) = TenantRetireTaskRow::get(&txn, &key).await? {
      row.phase = 2;
      row.cursor = resource_id.to_be_bytes().to_vec();
      TenantRetireTaskRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    } else {
      txn.rollback().await?;
    }
    Ok(())
  }

  async fn retire_leaf_resources<H: EngineChain>(
    &self,
    target: TenantId,
    task: &TenantRetireTaskRow,
    hub: Option<&EngineHub<H>>,
  ) -> Result<()> {
    let mut cursor_id = decode_retire_cursor(&task.cursor)?;
    let shard = ShardKey::from_u64(target.get());
    let sys_caller = AuthSession {
      tenant_id: target,
      principal_id: PrincipalId::new(1).ok_or(Error::InvalidRow("zero principal id"))?,
      engine_id: EngineId::SYS,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: true,
    };
    loop {
      let start = if cursor_id > 0 {
        let Some(next_id) = cursor_id.checked_add(1) else {
          break;
        };
        ResourceRowKey {
          tenant_id: target.get(),
          resource_id: next_id,
        }
        .to_handle()
        .into_vec()
      } else {
        Vec::new()
      };
      let txn = self.begin_rel(target, ResourceRow::TABLE).await?;
      let range = RowRange::forward(
        shard.clone(),
        start,
        Vec::new(),
        RESOURCE_RECOVERY_PAGE_LIMIT,
      );
      let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut scanned_cnt = 0usize;
      let mut last_resource_id = cursor_id;
      let mut pending_li = Vec::new();
      while scanned_cnt < RESOURCE_RECOVERY_PAGE_LIMIT
        && scan
          .next_batch(&mut batch, RESOURCE_RECOVERY_PAGE_LIMIT - scanned_cnt)
          .await?
          > 0
      {
        for raw in batch.iter() {
          let row: ResourceRow = decode_row_bytes(raw.val, &mut scratch)?;
          last_resource_id = row.resource_id;
          scanned_cnt = scanned_cnt.saturating_add(1);
          if row.state != RESOURCE_RETIRED {
            pending_li.push((row.resource_id, row.engine_id, row.incarnation, row.state));
          }
        }
      }
      txn.rollback().await?;

      if !pending_li.is_empty() {
        let Some(engine_hub) = hub else {
          return Err(Error::Spi(TenantErr::EngineNotRegistered));
        };
        pending_li.sort_unstable_by_key(|(id, _, inc, _)| (*id, *inc));
        for (resource_id, engine_id, incarnation, state) in pending_li {
          if state == RESOURCE_PROVISIONING {
            let cleaned = self
              .cleanup_incomplete_resource(
                engine_hub,
                target,
                EngineId::new(engine_id),
                resource_id,
                incarnation,
              )
              .await?;
            if !cleaned {
              let _ = self
                .retire_resource(engine_hub, &sys_caller, resource_id, true)
                .await?;
            }
          } else {
            let _ = self
              .retire_resource(engine_hub, &sys_caller, resource_id, true)
              .await?;
          }
          self.advance_retire_task_cursor(task, resource_id).await?;
        }
      }

      if scanned_cnt < RESOURCE_RECOVERY_PAGE_LIMIT {
        break;
      }
      cursor_id = last_resource_id;
    }
    Ok(())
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
    let Some(meta) = self.load_tenant_uncached(target).await? else {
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
      let mut rtxn = self
        .begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE)
        .await?;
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
    self.retire_local_tenant(target);
    Ok(())
  }

  pub(crate) async fn load_retire_done_token(&self, tenant_id: TenantId) -> Result<Option<u64>> {
    let txn = self
      .begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE)
      .await?;
    let row = GlobalRouteRow::get(
      &txn,
      &GlobalRouteRowKey {
        route_key: retire_done_route_key(tenant_id),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.and_then(|r| (r.kind == ROUTE_KIND_RETIRE_DONE).then_some(r.resource_id)))
  }

  async fn record_retire_done(&self, tenant_id: TenantId, reclaim_token: u64) -> Result<()> {
    let mut txn = self
      .begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE)
      .await?;
    GlobalRouteRow::put(
      &mut txn,
      &GlobalRouteRow {
        route_key: retire_done_route_key(tenant_id),
        tenant_id: tenant_id.get(),
        engine_id: 0,
        resource_id: reclaim_token,
        kind: ROUTE_KIND_RETIRE_DONE,
      },
    )
    .await?;
    txn.commit().await?;
    Ok(())
  }

  async fn collect_subtree_postorder(&self, root_id: TenantId) -> Result<Vec<TenantId>> {
    let mut order = Vec::new();
    let mut visited = HashSet::new();
    let mut stack = vec![(root_id, false)];
    while let Some((node, expanded)) = stack.pop() {
      if expanded {
        order.push(node);
        continue;
      }
      if !visited.insert(node.get()) {
        continue;
      }
      stack.push((node, true));
      let child_li = self.children_of(node).await?;
      for child in child_li.into_iter().rev() {
        if !visited.contains(&child.get()) {
          stack.push((child, false));
        }
      }
    }
    Ok(order)
  }

  async fn retire_subtree_for(&self, root_id: TenantId, reclaim_token: u64) -> Result<()> {
    if self.load_tenant_uncached(root_id).await?.is_none() {
      return Ok(());
    }
    let order = self.collect_subtree_postorder(root_id).await?;
    let mut subtree_set = HashSet::new();
    for &node_id in &order {
      if !self.pending_retire_resources_of(node_id).await?.is_empty() {
        return Err(Error::Spi(TenantErr::EngineNotRegistered));
      }
      subtree_set.insert(node_id.get());
      self.finalize_tenant(node_id).await?;
      if node_id != root_id {
        self.record_retire_done(node_id, 0).await?;
      }
    }
    let task_li = self.list_retire_tasks().await?;
    let stale_child_task_li: Vec<u64> = task_li
      .into_iter()
      .filter(|t| {
        t.task_id != reclaim_token
          && t.tenant_id != root_id.get()
          && subtree_set.contains(&t.tenant_id)
      })
      .map(|t| t.task_id)
      .collect();
    if !stale_child_task_li.is_empty() {
      let mut txn = self
        .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
        .await?;
      for task_id in stale_child_task_li {
        TenantRetireTaskRow::remove(
          &mut txn,
          &TenantRetireTaskRowKey {
            root_id: TenantId::ROOT.get(),
            task_id,
          },
        )
        .await?;
      }
      txn.commit().await?;
    }
    Ok(())
  }
}

fn decode_retire_cursor(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() {
    return Ok(0);
  }
  let arr: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::InvalidRow("corrupt retire task cursor"))?;
  Ok(u64::from_be_bytes(arr))
}

impl<S: KvStore + Clone> TenantDestroySpi for TenantPlane<S> {
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<u64> {
    if let Some(dl) = deadline
      && now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if tenant_id.is_root() {
      return Err(TenantErr::PermissionDenied);
    }
    if self
      .load_retire_done_token(tenant_id)
      .await
      .map_err(to_spi_err)?
      .is_some()
    {
      return Err(TenantErr::Conflict);
    }
    let _ = self
      .set_suspended(TenantId::ROOT, tenant_id, true)
      .await
      .map_err(to_spi_err)?;
    let task_id = self
      .alloc_global_u8(ALLOC_RETIRE_TASK)
      .await
      .map_err(to_spi_err)?;
    let old_task_li: Vec<u64> = self
      .list_retire_tasks()
      .await
      .map_err(to_spi_err)?
      .into_iter()
      .filter(|row| row.tenant_id == tenant_id.get())
      .map(|row| row.task_id)
      .collect();
    let mut txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await
      .map_err(to_spi_err)?;
    for old_id in old_task_li {
      TenantRetireTaskRow::remove(
        &mut txn,
        &TenantRetireTaskRowKey {
          root_id: TenantId::ROOT.get(),
          task_id: old_id,
        },
      )
      .await
      .map_err(|e| to_spi_err(Error::from(e)))?;
    }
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
    txn.commit().await.map_err(|e| to_spi_err(Error::from(e)))?;
    Ok(task_id)
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    if let Some(dl) = deadline
      && now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if tenant_id.is_root() {
      return Err(TenantErr::PermissionDenied);
    }
    if reclaim_token == 0 {
      return Err(TenantErr::InvalidArgument("reclaim token must be non-zero"));
    }
    let task_txn = self
      .begin_rel(TenantId::ROOT, TenantRetireTaskRow::TABLE)
      .await
      .map_err(to_spi_err)?;
    let task = TenantRetireTaskRow::get(
      &task_txn,
      &TenantRetireTaskRowKey {
        root_id: TenantId::ROOT.get(),
        task_id: reclaim_token,
      },
    )
    .await
    .map_err(|e| to_spi_err(Error::from(e)))?;
    task_txn
      .rollback()
      .await
      .map_err(|e| to_spi_err(Error::from(e)))?;

    let Some(task) = task else {
      if let Some(done_token) = self
        .load_retire_done_token(tenant_id)
        .await
        .map_err(to_spi_err)?
      {
        return if done_token == reclaim_token {
          Ok(())
        } else {
          Err(TenantErr::Conflict)
        };
      }
      return if self
        .load_tenant(tenant_id)
        .await
        .map_err(to_spi_err)?
        .is_some()
      {
        Err(TenantErr::Conflict)
      } else {
        Err(TenantErr::NotFound)
      };
    };

    if task.tenant_id != tenant_id.get() {
      return Err(TenantErr::Conflict);
    }

    self
      .retire_subtree_for(tenant_id, reclaim_token)
      .await
      .map_err(to_spi_err)?;
    self
      .record_retire_done(tenant_id, reclaim_token)
      .await
      .map_err(to_spi_err)?;
    self
      .delete_retire_task(TenantId::ROOT, reclaim_token)
      .await
      .map_err(to_spi_err)?;
    Ok(())
  }
}
