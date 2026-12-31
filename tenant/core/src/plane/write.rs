//! One transaction for tenant metadata, secondary keys, allocation and quota.

use anydb_rel_sys::{
  GlobalNameRow, GlobalRouteRow, GlobalRouteRowKey, TenantChildRow, TenantChildRowKey, TenantRow,
  TenantRowKey,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, ShardFence, WriteCond};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_tenant::{CreateChildReq, TenantErr};
use anydb_spi_type::{RowScratch, TenantId};

use super::{
  RuleCacheEntry, TenantPlane, now_ms, push_unique_fence, retire_done_route_key, slug_route_key,
};
use crate::{
  GLOBAL_NAME_SOURCE_BINDING, GLOBAL_NAME_TENANT_DIR,
  error::{Error, Result},
  event::stage_tenant_created_in_txn,
  key::{
    AllocCategory, ROUTE_KIND_TENANT_SLUG, child_quota_key, decode_quota_cnt, decode_row_bytes,
    encode_static_row,
  },
  model::{TenantMeta, is_valid_route_slug, tenant_meta_from_row, tenant_meta_into_row},
};

fn validate_identity(name: &str, slug: Option<&str>) -> Result<()> {
  if TenantRow::VARCHAR_LIMIT.overflow_start(name).is_some() {
    return Err(Error::InvalidRow(
      "tenant name exceeds the declared character limit",
    ));
  }
  if name.trim().is_empty() {
    return Err(Error::InvalidRow("tenant name cannot be empty"));
  }
  if slug.is_some_and(|s| !is_valid_route_slug(s)) {
    return Err(Error::Spi(TenantErr::InvalidArgument(
      "invalid tenant route slug",
    )));
  }
  Ok(())
}

#[derive(Default)]
struct ChildInit<'a> {
  requested: Option<TenantId>,
  timeout: Option<u64>,
  binding: Option<&'a str>,
}

struct TenantWrite<'a, S: KvStore + Clone> {
  plane: &'a TenantPlane<S>,
  txn: S::Txn,
  fence_li: Vec<ShardFence>,
}

impl<'a, S: KvStore + Clone> TenantWrite<'a, S> {
  async fn begin(plane: &'a TenantPlane<S>) -> Result<Self> {
    Ok(Self {
      plane,
      txn: plane.store().begin(None).await?,
      fence_li: Vec::new(),
    })
  }

  fn row_key<R: RelRow>(&self, key: R::Key) -> Result<Vec<u8>> {
    let table = self.plane.rel.table_handle(R::TABLE)?;
    Ok(
      table
        .row_key(&key.shard_key(), &key.to_handle())?
        .into_vec(),
    )
  }

  async fn load<R: RelRow>(&self, key: R::Key) -> Result<(Vec<u8>, R)> {
    let raw_key = self.row_key::<R>(key)?;
    let raw = self.txn.get(&raw_key, None).await?.ok_or(Error::NotFound)?;
    let decoded = decode_row_bytes(&raw_key, &raw, &mut RowScratch::new())?;
    Ok((raw_key, decoded))
  }

  fn put<R: RelRow>(&mut self, row: &R, cond: WriteCond) -> Result<()> {
    let (key, value) = encode_static_row(&self.plane.rel, row)?;
    push_unique_fence(self.plane.store(), &mut self.fence_li, &key)?;
    self.txn.put_cond(key, value, cond)?;
    Ok(())
  }

  fn remove(&mut self, key: Vec<u8>) -> Result<()> {
    push_unique_fence(self.plane.store(), &mut self.fence_li, &key)?;
    self.txn.delete(key)?;
    Ok(())
  }

  async fn finish(self, staged: Result<TenantRow>) -> Result<TenantMeta> {
    let row = match staged {
      Ok(row) => row,
      Err(err) => {
        self.txn.rollback().await?;
        return Err(err);
      }
    };
    match self.txn.commit(&self.fence_li, None).await {
      Ok(_) => Ok(tenant_meta_from_row(row)),
      Err(KvErr::AlreadyExists | KvErr::Conflict) => Err(Error::Conflict),
      Err(err) => Err(Error::Kv(err)),
    }
  }

  async fn reserve_id(&mut self, requested: Option<TenantId>) -> Result<TenantId> {
    if let Some(id) = requested {
      // Reserved gaps are assignable, but retirement receipts permanently own their id.
      let receipt = self.row_key::<GlobalRouteRow>(GlobalRouteRowKey {
        route_key: retire_done_route_key(id),
      })?;
      if self.txn.get(&receipt, None).await?.is_some() {
        return Err(Error::Conflict);
      }
      let next = id
        .get()
        .checked_add(1)
        .ok_or(Error::InvalidRow("tenant id exhausted"))?;
      self
        .plane
        .raise_alloc_floor(AllocCategory::Tenant, next)
        .await?;
      return Ok(id);
    }
    let raw = self.plane.next_global_seq(AllocCategory::Tenant).await?;
    if raw == TenantId::ROOT.get() {
      // Never hand out the root identifier even when bootstrap floors were not seeded.
      self
        .plane
        .raise_alloc_floor(AllocCategory::Tenant, 2)
        .await?;
      let seeded = self.plane.next_global_seq(AllocCategory::Tenant).await?;
      return TenantId::new(seeded).ok_or(Error::InvalidRow("zero tenant id"));
    }
    TenantId::new(raw).ok_or(Error::InvalidRow("zero tenant id"))
  }

  async fn reserve_quota(&mut self, parent: TenantId, limit: u32) -> Result<()> {
    let key = child_quota_key(parent);
    let raw = self.txn.get(&key, None).await?;
    let used = decode_quota_cnt(raw.as_deref())?;
    if limit > 0 && used >= u64::from(limit) {
      return Err(Error::Spi(TenantErr::QuotaExceeded));
    }
    let next = used.checked_add(1).ok_or(Error::Conflict)?;
    push_unique_fence(self.plane.store(), &mut self.fence_li, &key)?;
    self.txn.put(key, next.to_be_bytes().to_vec())?;
    Ok(())
  }

  fn bind(&mut self, tenant_id: u64, binding: &str) -> Result<()> {
    for (kind, name) in [
      (GLOBAL_NAME_SOURCE_BINDING, binding.to_owned()),
      (GLOBAL_NAME_TENANT_DIR, format!("{tenant_id:020}:{binding}")),
    ] {
      self.put(
        &GlobalNameRow {
          kind,
          engine_id: 0,
          name,
          tenant_id,
          subject_id: tenant_id,
        },
        WriteCond::IfAbsent,
      )?;
    }
    Ok(())
  }

  // Uniqueness is decided at commit, including competing inserts from other cores.
  async fn index(&mut self, old: Option<&TenantMeta>, meta: &TenantMeta) -> Result<()> {
    if meta.tenant_id != TenantId::ROOT.get() && old.is_none_or(|prev| prev.name != meta.name) {
      if let Some(prev) = old {
        let (key, edge) = self
          .load::<TenantChildRow>(TenantChildRowKey {
            parent_id: prev.parent_id,
            name: prev.name.clone(),
          })
          .await?;
        if edge.child_id != meta.tenant_id {
          return Err(Error::Conflict);
        }
        self.remove(key)?;
      }
      self.put(
        &TenantChildRow {
          parent_id: meta.parent_id,
          name: meta.name.clone(),
          child_id: meta.tenant_id,
        },
        WriteCond::IfAbsent,
      )?;
    }
    let previous = old.and_then(|prev| prev.route_slug.as_deref());
    if previous == meta.route_slug.as_deref() {
      return Ok(());
    }
    if let Some(slug) = previous {
      let (key, route) = self
        .load::<GlobalRouteRow>(GlobalRouteRowKey {
          route_key: slug_route_key(slug),
        })
        .await?;
      if route.tenant_id != meta.tenant_id {
        return Err(Error::Conflict);
      }
      self.remove(key)?;
    }
    if let Some(slug) = &meta.route_slug {
      self.put(
        &GlobalRouteRow {
          route_key: slug_route_key(slug),
          tenant_id: meta.tenant_id,
          engine_id: 0,
          resource_id: 0,
          kind: ROUTE_KIND_TENANT_SLUG,
        },
        WriteCond::IfAbsent,
      )?;
    }
    Ok(())
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Creates a child with an allocated id and its parent's timeout.
  pub async fn create_tenant(
    &self,
    caller: TenantId,
    parent_id: TenantId,
    name: &str,
    route_slug: Option<&str>,
  ) -> Result<TenantMeta> {
    self
      .create_child(CreateChildReq {
        caller,
        parent_id,
        name,
        route_slug,
        requested: None,
        timeout: None,
      })
      .await
  }

  /// Creates a child with optional control-plane id and statement timeout.
  pub async fn create_child(&self, req: CreateChildReq<'_>) -> Result<TenantMeta> {
    self
      .create_child_inner(
        req.caller,
        req.parent_id,
        req.name,
        req.route_slug,
        ChildInit {
          requested: req.requested,
          timeout: req.timeout,
          binding: None,
        },
      )
      .await
  }

  /// Reserves a canonical `source:binding` and its directory entry with the new child.
  pub async fn create_bound_child(
    &self,
    caller: TenantId,
    parent_id: TenantId,
    name: &str,
    route_slug: &str,
    binding: &str,
  ) -> Result<TenantMeta> {
    let valid_id = |s: &str| !s.starts_with(['0', '+']) && s.parse::<u64>().is_ok();
    if !binding
      .split_once(':')
      .is_some_and(|(source, id)| valid_id(source) && valid_id(id))
    {
      return Err(Error::InvalidRow("invalid tenant binding"));
    }
    self
      .create_child_inner(
        caller,
        parent_id,
        name,
        Some(route_slug),
        ChildInit {
          binding: Some(binding),
          ..ChildInit::default()
        },
      )
      .await
  }

  async fn create_child_inner(
    &self,
    caller: TenantId,
    parent_id: TenantId,
    name: &str,
    route_slug: Option<&str>,
    init: ChildInit<'_>,
  ) -> Result<TenantMeta> {
    validate_identity(name, route_slug)?;
    self.prepare_tenant(parent_id).await?;
    let mut write = TenantWrite::begin(self).await?;
    let staged = async {
      let (_, parent) = write
        .load::<TenantRow>(TenantRowKey {
          tenant_id: parent_id.get(),
        })
        .await?;
      let parent = tenant_meta_from_row(parent);
      let path = parent.ancestor_path()?;
      if !path.contains(caller) {
        return Err(Error::PermissionDenied);
      }
      let child_id = write.reserve_id(init.requested).await?;
      let path = path.push(child_id)?;
      write.reserve_quota(parent_id, parent.child_limit).await?;
      let ts = now_ms();
      let meta = TenantMeta {
        tenant_id: child_id.get(),
        parent_id: parent_id.get(),
        ancestor_li: path.as_slice().iter().map(|id| id.get()).collect(),
        name: name.to_owned(),
        route_slug: route_slug.map(str::to_owned),
        require_tls: parent.require_tls,
        engine_mask: parent.engine_mask,
        timeout_ceiling: init.timeout.unwrap_or(parent.timeout_ceiling),
        child_limit: parent.child_limit,
        resource_limit: parent.resource_limit,
        has_subtree_sys_rule: parent.has_subtree_sys_rule,
        epoch: 1,
        created_ms: ts,
        updated_ms: ts,
        ..TenantMeta::default()
      };
      write.index(None, &meta).await?;
      if let Some(binding) = init.binding {
        write.bind(meta.tenant_id, binding)?;
      }
      stage_tenant_created_in_txn(self, &mut write.txn, &meta, &path)?;
      let row = tenant_meta_into_row(meta)?;
      write.put(&row, WriteCond::IfAbsent)?;
      Ok(row)
    }
    .await;
    let meta = write.finish(staged).await?;
    self.rule_cache.borrow_mut().insert(
      meta.tenant_id,
      RuleCacheEntry {
        epoch: Some(meta.epoch),
        rules: Vec::new(),
      },
    );
    self.cache_committed_tenant(meta).await
  }

  /// Updates a tenant and its unique keys atomically. A rename alone never changes the route.
  pub async fn mutate_tenant(
    &self,
    caller: TenantId,
    target: TenantId,
    mutate: impl FnOnce(&mut TenantMeta),
  ) -> Result<TenantMeta> {
    let mut write = TenantWrite::begin(self).await?;
    let staged = async {
      let (_, row) = write
        .load::<TenantRow>(TenantRowKey {
          tenant_id: target.get(),
        })
        .await?;
      let old = tenant_meta_from_row(row);
      if !old.managed_by(caller) {
        return Err(Error::PermissionDenied);
      }
      let mut meta = old.clone();
      mutate(&mut meta);
      if meta.tenant_id != old.tenant_id
        || meta.parent_id != old.parent_id
        || meta.ancestor_li != old.ancestor_li
        || meta.created_ms != old.created_ms
      {
        return Err(Error::InvalidRow(
          "tenant identity and ancestry are immutable",
        ));
      }
      if meta.epoch != old.epoch {
        return Err(Error::Conflict);
      }
      if meta.name != old.name || meta.route_slug != old.route_slug {
        validate_identity(&meta.name, meta.route_slug.as_deref())?;
        write.index(Some(&old), &meta).await?;
      }
      meta.epoch = old
        .epoch
        .checked_add(1)
        .ok_or(Error::InvalidRow("tenant epoch exhausted"))?;
      meta.updated_ms = now_ms();
      let row = tenant_meta_into_row(meta)?;
      write.put(&row, WriteCond::IfPresent)?;
      Ok(row)
    }
    .await;
    self
      .cache_committed_tenant(write.finish(staged).await?)
      .await
  }
}
