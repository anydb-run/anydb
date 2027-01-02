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
  AuthSession, CapMask, EngineChain, EngineHub, TenantDestroySpi, TenantErr, TenantResult,
  TriggerCtx,
};
use anydb_spi_type::{DeadlineMs, EngineId, PrincipalId, RowScratch, TenantId};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{
    ROUTE_KIND_RETIRE_DONE, child_quota_key, decode_quota_cnt, decode_row_buf, decode_row_bytes,
    tenant_colocation_range,
  },
  model::{RESOURCE_PROVISIONING, RESOURCE_RETIRED},
  plane::{
    TenantPlane, push_unique_fence, resource_owner_route_key, retire_done_route_key, slug_route_key,
  },
  resource::{IncompleteResourceRef, RESOURCE_RECOVERY_PAGE_LIMIT},
};

mod dependencies;
mod queue;
use queue::Enqueue;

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
      self.enqueue_retire_task(target, Enqueue::Cascade).await?;
      return Ok(false);
    }
    self.finish_direct(target).await?;
    Ok(true)
  }

  /// Advances the background cascade retirement state machine by one step, retiring
  /// engine resources via `hub` before deleting the tenant directory.
  pub async fn retire_step_with_hub<H: EngineChain>(&self, hub: &EngineHub<H>) -> Result<bool> {
    let mut cursor = 0u64;
    loop {
      let task_li = self.list_retire_tasks(cursor).await?;
      let Some(last) = task_li.last() else {
        return Ok(false);
      };
      cursor = last.task_id;
      if self.process_retire_page(&task_li, hub).await? {
        return Ok(true);
      }
    }
  }

  // Consume every executable leaf on one bounded queue page.
  async fn process_retire_page<H: EngineChain>(
    &self,
    task_li: &[TenantRetireTaskRow],
    hub: &EngineHub<H>,
  ) -> Result<bool> {
    if task_li.is_empty() {
      return Ok(false);
    }
    let mut progressed = false;
    let mut queued_children = Vec::new();
    for task in task_li {
      let Some(target) = TenantId::new(task.tenant_id) else {
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        progressed = true;
        continue;
      };
      if self.load_tenant_uncached(target).await?.is_none() {
        if !self.resume_retire_task(task, None).await? {
          continue;
        }
        self.record_retire_done(target, task.task_id).await?;
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        progressed = true;
        continue;
      }
      let child_li = self.children_of(target).await?;
      if child_li.is_empty() {
        match self.resume_retire_task(task, None).await {
          Ok(true) => {}
          Ok(false) | Err(Error::Conflict) => continue,
          Err(err) => return Err(err),
        }
        if task.phase != queue::DIRECT {
          self.retire_leaf_resources(target, task, hub, None).await?;
        }
        self.finalize_tenant(target).await?;
        self.record_retire_done(target, task.task_id).await?;
        self
          .delete_retire_task(TenantId::ROOT, task.task_id)
          .await?;
        progressed = true;
        continue;
      }
      if !matches!(task.phase, queue::DIRECT | queue::SUPERSEDED) {
        queued_children.push((task, child_li));
      }
    }

    if !queued_children.is_empty() {
      let existing_targets: HashSet<u64> = task_li.iter().map(|t| t.tenant_id).collect();
      for (task, child_li) in queued_children {
        for child in child_li {
          if !existing_targets.contains(&child.get()) {
            // Revalidate ownership before suspending a child. A replacement
            // may have made the scanned task stale since the page was read.
            progressed |= self.resume_retire_task(task, Some(child)).await?;
          }
        }
      }
    }
    Ok(progressed)
  }

  /// Drains the cascade retirement queue completely while retiring leaf engine resources via `hub`.
  pub async fn drain_retire_with_hub<H: EngineChain>(&self, hub: &EngineHub<H>) -> Result<usize> {
    let mut steps = 0usize;
    let mut cursor = 0u64;
    let mut pass_progressed = false;
    loop {
      let task_li = self.list_retire_tasks(cursor).await?;
      let Some(last) = task_li.last() else {
        if !pass_progressed {
          break;
        }
        cursor = 0;
        pass_progressed = false;
        continue;
      };
      cursor = last.task_id;
      if self.process_retire_page(&task_li, hub).await? {
        steps += 1;
        pass_progressed = true;
        if steps > 1_000_000 {
          return Err(Error::Unsupported("retire queue did not terminate"));
        }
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
      if !matches!(row.phase, queue::FINALIZING | queue::DIRECT) {
        row.phase = 2;
      }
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
    hub: &EngineHub<H>,
    deadline: Option<DeadlineMs>,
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
      if let Some(dl) = deadline
        && self.lease_now_ms() > dl.get()
      {
        return Err(Error::Spi(TenantErr::Timeout));
      }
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
          let row: ResourceRow = decode_row_buf(raw, &mut scratch)?;
          last_resource_id = row.resource_id;
          scanned_cnt = scanned_cnt.saturating_add(1);
          if row.state != RESOURCE_RETIRED {
            pending_li.push((row.resource_id, row.engine_id, row.incarnation, row.state));
          }
        }
      }
      txn.rollback().await?;

      if !pending_li.is_empty() {
        pending_li.sort_unstable_by_key(|(id, _, inc, _)| (*id, *inc));
        for (resource_id, engine_id, incarnation, state) in pending_li {
          if let Some(dl) = deadline
            && self.lease_now_ms() > dl.get()
          {
            return Err(Error::Spi(TenantErr::Timeout));
          }
          let engine = EngineId::new(engine_id);
          if !hub.is_registered(engine) {
            return Err(Error::Spi(TenantErr::EngineNotRegistered));
          }
          if state == RESOURCE_PROVISIONING {
            let target_res = IncompleteResourceRef {
              tenant_id: target,
              engine_id: engine,
              resource_id,
              incarnation,
            };
            let cleaned = self
              .cleanup_incomplete_resource(hub, target_res, None)
              .await?;
            if !cleaned {
              let _ = self
                .retire_resource(hub, &sys_caller, resource_id, true)
                .await?;
            }
          } else {
            let _ = self
              .retire_resource(hub, &sys_caller, resource_id, true)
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

  async fn direct_leaf(&self, target: TenantId) -> Result<bool> {
    Ok(
      self.children_of(target).await?.is_empty()
        && self.pending_retire_resources_of(target).await?.is_empty(),
    )
  }

  // Direct deletion needs a recovery owner before releasing an edge.
  // A crash can erase the last child-side row.
  async fn finish_direct(&self, target: TenantId) -> Result<()> {
    self.ensure_children_retired(target).await?;
    let token = self
      .enqueue_retire_task(target, Enqueue::Direct)
      .await?
      .ok_or(Error::Conflict)?;
    if !self.direct_leaf(target).await? {
      return Err(Error::Conflict);
    }
    self.finalize_tenant(target).await?;
    self.record_retire_done(target, token).await?;
    self.delete_retire_task(TenantId::ROOT, token).await
  }

  async fn finalize_tenant(&self, target: TenantId) -> Result<()> {
    self.ensure_children_retired(target).await?;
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
        let edge: TenantChildRow = decode_row_bytes(&edge_key, &raw_edge, &mut RowScratch::new())?;
        if edge.child_id == target.get() {
          let mut fence_li = Vec::new();
          push_unique_fence(self.store(), &mut fence_li, &edge_key)?;
          self
            .seal_empty_tenant(&mut ptxn, &mut fence_li, target)
            .await?;
          self
            .detach_child(&mut ptxn, &mut fence_li, parent_id, target)
            .await?;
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

  /// Collects only the requested subtree, with descendants before their parent.
  pub async fn collect_subtree_postorder(&self, root_id: TenantId) -> Result<Vec<TenantId>> {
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

  async fn retire_subtree_for<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    root_id: TenantId,
    root_task: &TenantRetireTaskRow,
    deadline: Option<DeadlineMs>,
  ) -> Result<()> {
    for node_id in self.collect_subtree_postorder(root_id).await? {
      if node_id == root_id {
        self
          .retire_leaf_resources(node_id, root_task, hub, deadline)
          .await?;
        self.finalize_tenant(node_id).await?;
      } else {
        self
          .finish_descendant_with_hub(hub, node_id, deadline)
          .await?;
      }
    }
    Ok(())
  }

  async fn finish_descendant_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    target: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> Result<()> {
    self.ensure_children_retired(target).await?;
    let token = self
      .enqueue_retire_task(target, Enqueue::Descendant)
      .await?
      .ok_or(Error::Conflict)?;
    let Some(task) = self.begin_retire_finish(target, token).await? else {
      return Ok(());
    };
    if task.phase != queue::DIRECT {
      self
        .retire_leaf_resources(target, &task, hub, deadline)
        .await?;
    }
    if !self.direct_leaf(target).await? {
      return Err(Error::Conflict);
    }
    self.finalize_tenant(target).await?;
    self.record_retire_done(target, token).await?;
    self.delete_retire_task(TenantId::ROOT, token).await
  }

  /// Finishes a durable retirement using registered adapters for this subtree only.
  pub async fn finish_tenant_destroy_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    if let Some(dl) = deadline
      && self.lease_now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if tenant_id.is_root() {
      return Err(TenantErr::PermissionDenied);
    }
    if reclaim_token == 0 {
      return Err(TenantErr::InvalidArgument("reclaim token must be non-zero"));
    }
    let Some(task) = self.begin_retire_finish(tenant_id, reclaim_token).await? else {
      return Ok(());
    };
    if task.phase == queue::DIRECT {
      if !self.direct_leaf(tenant_id).await? {
        return Err(TenantErr::Conflict);
      }
      self.finalize_tenant(tenant_id).await?;
    } else {
      self
        .retire_subtree_for(hub, tenant_id, &task, deadline)
        .await?;
    }
    self.record_retire_done(tenant_id, reclaim_token).await?;
    self
      .delete_retire_task(TenantId::ROOT, reclaim_token)
      .await
      .map_err(TenantErr::from)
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
      && self.lease_now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if tenant_id.is_root() {
      return Err(TenantErr::PermissionDenied);
    }
    if self.load_retire_done_token(tenant_id).await?.is_some() {
      return Err(TenantErr::Conflict);
    }
    self
      .enqueue_retire_task(tenant_id, Enqueue::Prepare)
      .await?
      .ok_or(TenantErr::Conflict)
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    self
      .finish_tenant_destroy_with_hub(&EngineHub::empty(), tenant_id, reclaim_token, deadline)
      .await
  }
}
