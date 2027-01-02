//! Reverse lookup and retirement of a tenant's external source binding.

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, ShardFence};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_type::{RowScratch, TenantId};

use super::{TenantPlane, push_unique_fence};
use crate::{
  GLOBAL_NAME_SOURCE_BINDING, GLOBAL_NAME_TENANT_DIR,
  error::{Error, Result},
  key::{
    decode_row_bytes, decode_tenant_dir_global_name, source_binding_global_name,
    tenant_dir_prefix_bounds,
  },
  model::SourceBinding,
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
  ) -> Result<Option<(Vec<u8>, SourceBinding)>> {
    let id = tenant_id.get();
    let (start_name, end_name) = tenant_dir_prefix_bounds(id)?;
    let range = KeyRange::forward(
      self.global_name_key(GLOBAL_NAME_TENANT_DIR, start_name)?,
      self.global_name_key(GLOBAL_NAME_TENANT_DIR, end_name)?,
      1,
    );
    let Some(pair) = txn.scan(&range, None).await?.pop() else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_row_bytes(&pair.key, &pair.val, &mut RowScratch::new())?;
    let binding = decode_tenant_dir_global_name(&row.name, id)?;
    if row.tenant_id != id || row.subject_id != binding.binding {
      return Err(Error::Conflict);
    }
    Ok(Some((pair.key, binding)))
  }

  /// Reads the split `(source, binding)` identity independently of the tenant's route.
  pub async fn source_binding(&self, tenant_id: TenantId) -> Result<Option<SourceBinding>> {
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
    let key = self.global_name_key(
      GLOBAL_NAME_SOURCE_BINDING,
      source_binding_global_name(binding),
    )?;
    if let Some(raw) = txn.get(&key, None).await? {
      let row: GlobalNameRow = decode_row_bytes(&key, &raw, &mut RowScratch::new())?;
      if row.tenant_id == tenant_id.get() && row.subject_id == binding.binding {
        push_unique_fence(self.store(), fences, &key)?;
        txn.delete(key)?;
      }
    }
    push_unique_fence(self.store(), fences, &dir)?;
    txn.delete(dir)?;
    Ok(())
  }
}
