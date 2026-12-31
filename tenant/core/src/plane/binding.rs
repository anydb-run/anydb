//! Reverse lookup and retirement of a tenant's external source binding.

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, ShardFence};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_type::{RowScratch, TenantId};

use super::{TenantPlane, push_unique_fence};
use crate::{
  GLOBAL_NAME_SOURCE_BINDING, GLOBAL_NAME_TENANT_DIR,
  error::{Error, Result},
  key::decode_row_bytes,
};

impl<S: KvStore + Clone> TenantPlane<S> {
  fn global_name_key(&self, kind: u8, name: String) -> Result<Vec<u8>> {
    let key = GlobalNameRowKey {
      kind,
      engine_id: 0,
      name,
    };
    Ok(
      self
        .rel
        .table_handle(GlobalNameRow::TABLE)?
        .row_key(&key.shard_key(), &key.to_handle())?
        .into_vec(),
    )
  }

  async fn binding_entry(
    &self,
    txn: &impl KvTxn,
    tenant_id: TenantId,
  ) -> Result<Option<(Vec<u8>, String)>> {
    let id = tenant_id.get();
    // ':' and ';' are adjacent bytes, so the interval contains only this tenant's directory.
    let range = KeyRange::forward(
      self.global_name_key(GLOBAL_NAME_TENANT_DIR, format!("{id:020}:"))?,
      self.global_name_key(GLOBAL_NAME_TENANT_DIR, format!("{id:020};"))?,
      1,
    );
    let Some(pair) = txn.scan(&range, None).await?.pop() else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_row_bytes(&pair.key, &pair.val, &mut RowScratch::new())?;
    if row.tenant_id != id || row.subject_id != id {
      return Err(Error::Conflict);
    }
    let (_, binding) = row
      .name
      .split_once(':')
      .ok_or(Error::InvalidRow("invalid tenant directory entry"))?;
    Ok(Some((pair.key, binding.to_owned())))
  }

  /// Reads the canonical `source:binding` independently of the tenant's route.
  pub async fn source_binding(&self, tenant_id: TenantId) -> Result<Option<String>> {
    let txn = self.store().begin(None).await?;
    let entry = self.binding_entry(&txn, tenant_id).await;
    txn.rollback().await?;
    Ok(entry?.map(|(_, binding)| binding))
  }

  pub(super) async fn unbind_tenant(
    &self,
    txn: &mut impl KvTxn,
    fences: &mut Vec<ShardFence>,
    tenant_id: TenantId,
  ) -> Result<()> {
    let Some((dir, binding)) = self.binding_entry(txn, tenant_id).await? else {
      return Ok(());
    };
    let key = self.global_name_key(GLOBAL_NAME_SOURCE_BINDING, binding)?;
    if let Some(raw) = txn.get(&key, None).await? {
      let row: GlobalNameRow = decode_row_bytes(&key, &raw, &mut RowScratch::new())?;
      if row.tenant_id == tenant_id.get() {
        push_unique_fence(self.store(), fences, &key)?;
        txn.delete(key)?;
      }
    }
    push_unique_fence(self.store(), fences, &dir)?;
    txn.delete(dir)?;
    Ok(())
  }
}
