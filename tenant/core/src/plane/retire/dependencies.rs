//! Detached children still block parent deletion until their receipts commit.

use anydb_rel_sys::GlobalRouteRow;
use anydb_spi_kv::{KvStore, KvTxn, ShardFence, WriteCond};
use anydb_spi_type::{RowScratch, TenantId};

use super::queue::ROUTE_KIND_RETIRE_PENDING;
use crate::{
  error::{Error, Result},
  key::{
    ROUTE_KIND_RETIRE_DONE, child_quota_key, decode_quota_cnt, decode_row_bytes, encode_static_row,
    resource_quota_key,
  },
  plane::{TenantPlane, push_unique_fence, retire_done_route_key},
};

// The quota key has a fixed length. Its extensions are not rows or index entries.
fn detached_count(parent: TenantId) -> Vec<u8> {
  let mut key = child_quota_key(parent);
  key.push(b'd');
  key
}

// This key survives deletion of the child shard. The root cannot be retired.
fn detached_parent(child: TenantId) -> Vec<u8> {
  let mut key = child_quota_key(TenantId::ROOT);
  key.push(b'p');
  key.extend_from_slice(&child.get().to_be_bytes());
  key
}

impl<S: KvStore + Clone> TenantPlane<S> {
  pub(super) async fn ensure_children_retired(&self, target: TenantId) -> Result<()> {
    let txn = self.store().begin(None).await?;
    let raw = txn.get(&detached_count(target), None).await?;
    txn.rollback().await?;
    if decode_quota_cnt(raw.as_deref())? != 0 {
      return Err(Error::Conflict);
    }
    Ok(())
  }

  // Quota reservations write these same keys. Publishing a full counter
  // closes both namespaces until delete_range removes the tenant. A concurrent
  // reservation either wins first or conflicts with the edge transaction.
  pub(super) async fn seal_empty_tenant(
    &self,
    txn: &mut impl KvTxn,
    fences: &mut Vec<ShardFence>,
    target: TenantId,
  ) -> Result<()> {
    let detached = txn.get(&detached_count(target), None).await?;
    if decode_quota_cnt(detached.as_deref())? != 0 {
      return Err(Error::Conflict);
    }
    for key in [child_quota_key(target), resource_quota_key(target)] {
      let raw = txn.get(&key, None).await?;
      if decode_quota_cnt(raw.as_deref())? != 0 {
        return Err(Error::Conflict);
      }
      push_unique_fence(self.store(), fences, &key)?;
      txn.put(key, u64::MAX.to_be_bytes().to_vec())?;
    }
    Ok(())
  }

  // Register once, in the same transaction that releases the name and quota.
  pub(super) async fn detach_child(
    &self,
    txn: &mut impl KvTxn,
    fences: &mut Vec<ShardFence>,
    parent: TenantId,
    child: TenantId,
  ) -> Result<()> {
    if parent.is_root() {
      return Ok(());
    }
    let reverse = detached_parent(child);
    let count = detached_count(parent);
    let raw = txn.get(&count, None).await?;
    let next = decode_quota_cnt(raw.as_deref())?
      .checked_add(1)
      .ok_or(Error::InvalidRow("detached child count overflow"))?;
    push_unique_fence(self.store(), fences, &count)?;
    push_unique_fence(self.store(), fences, &reverse)?;
    txn.put_cond(
      reverse,
      parent.get().to_be_bytes().to_vec(),
      WriteCond::IfAbsent,
    )?;
    txn.put(count, next.to_be_bytes().to_vec())?;
    Ok(())
  }

  // Publish the receipt and release the parent in one transaction. Never
  // infer parentage from the child's name: it may already have been reused.
  pub(super) async fn record_retire_done(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
  ) -> Result<()> {
    let (key, value) = encode_static_row(
      &self.rel,
      &GlobalRouteRow {
        route_key: retire_done_route_key(tenant_id),
        tenant_id: tenant_id.get(),
        engine_id: 0,
        resource_id: reclaim_token,
        kind: ROUTE_KIND_RETIRE_DONE,
      },
    )?;
    let mut txn = self.store().begin(None).await?;
    let mut fences = Vec::new();
    if let Some(bytes) = txn.get(&key, None).await? {
      let row: GlobalRouteRow = decode_row_bytes(&key, &bytes, &mut RowScratch::new())?;
      if row.tenant_id != tenant_id.get()
        || !matches!(row.kind, ROUTE_KIND_RETIRE_PENDING | ROUTE_KIND_RETIRE_DONE)
        || row.resource_id != reclaim_token
        || reclaim_token == 0
      {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
    } else {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    let reverse = detached_parent(tenant_id);
    if let Some(bytes) = txn.get(&reverse, None).await? {
      let parent = TenantId::new(decode_quota_cnt(Some(&bytes))?)
        .filter(|id| !id.is_root() && *id != tenant_id)
        .ok_or(Error::InvalidRow("invalid detached parent"))?;
      let count = detached_count(parent);
      let raw = txn.get(&count, None).await?;
      let next = decode_quota_cnt(raw.as_deref())?
        .checked_sub(1)
        .ok_or(Error::InvalidRow("detached child count underflow"))?;
      push_unique_fence(self.store(), &mut fences, &count)?;
      push_unique_fence(self.store(), &mut fences, &reverse)?;
      if next == 0 {
        txn.delete(count)?;
      } else {
        txn.put(count, next.to_be_bytes().to_vec())?;
      }
      txn.delete(reverse)?;
    }
    self.unbind_tenant(&mut txn, &mut fences, tenant_id).await?;
    push_unique_fence(self.store(), &mut fences, &key)?;
    txn.put(key, value)?;
    txn.commit(&fences, None).await?;
    Ok(())
  }
}
