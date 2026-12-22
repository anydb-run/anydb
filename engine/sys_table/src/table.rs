//! Declarative record table with atomic multi-index maintenance.

use anydb_spi_kv::{KeyRange, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysScanReq, SysTableId};
use ordkey::encode_bytes;

use crate::{
  Error, IndexEntry, Result, StoredValue, SysCursor, ValueVer, decode_stored, encode_stored,
  prefix_upper, tenant_index_key, tenant_index_prefix, tenant_row_key,
};

/// Secondary index declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexDef {
  /// Secondary index id.
  pub id: u8,
  /// Whether duplicate index values are rejected.
  pub unique: bool,
}

/// Write precondition policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePolicy {
  /// Rejects the write when a primary row already exists.
  CreateOnly,
  /// Replaces an existing row and updates its secondary indexes.
  Upsert,
}

/// One atomic record write request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutReq {
  /// Owning tenant shard.
  pub tenant_id: TenantId,
  /// Order-preserving encoded primary key.
  pub primary_key: Vec<u8>,
  /// Caller payload bytes.
  pub payload: Vec<u8>,
  /// Secondary index entries to maintain.
  pub index_li: Vec<IndexEntry>,
  /// Create or upsert policy.
  pub policy: WritePolicy,
}

/// Declarative system record table over a shared KV store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysRecordTable {
  table: SysTableId,
  index_li: Vec<IndexDef>,
}

impl SysRecordTable {
  /// Creates a table definition after validating index ids are unique.
  pub fn new(table: SysTableId, index_li: Vec<IndexDef>) -> Result<Self> {
    for (idx, def) in index_li.iter().enumerate() {
      if index_li
        .iter()
        .skip(idx + 1)
        .any(|other| other.id == def.id)
      {
        return Err(Error::InvalidKey("duplicate index id"));
      }
    }
    Ok(Self { table, index_li })
  }

  /// Returns the table id.
  #[inline]
  pub const fn table_id(&self) -> SysTableId {
    self.table
  }

  /// Returns declared index definitions.
  #[inline]
  pub fn index_def_li(&self) -> &[IndexDef] {
    &self.index_li
  }

  /// Looks up one index definition.
  pub fn index_def(&self, id: u8) -> Option<IndexDef> {
    self.index_li.iter().copied().find(|def| def.id == id)
  }

  /// Reads one row payload.
  pub async fn get<S: KvStore>(
    &self,
    store: &S,
    tenant_id: TenantId,
    primary_key: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let key = tenant_row_key(tenant_id, self.table, primary_key);
    let Some(raw) = store.get(&key, None, None).await? else {
      return Ok(None);
    };
    Ok(Some(decode_stored(&raw)?.payload))
  }

  /// Reads one row payload and maintained index entries.
  pub async fn get_stored<S: KvStore>(
    &self,
    store: &S,
    tenant_id: TenantId,
    primary_key: &[u8],
  ) -> Result<Option<(Vec<u8>, Vec<IndexEntry>)>> {
    let key = tenant_row_key(tenant_id, self.table, primary_key);
    let Some(raw) = store.get(&key, None, None).await? else {
      return Ok(None);
    };
    let stored = decode_stored(&raw)?;
    Ok(Some((stored.payload, stored.index_li)))
  }

  /// Inserts or updates one row and all secondary indexes atomically.
  pub async fn put<S: KvStore>(&self, store: &S, req: PutReq) -> Result<u64> {
    for (idx, entry) in req.index_li.iter().enumerate() {
      if self.index_def(entry.id).is_none() {
        return Err(Error::InvalidKey("unknown index id"));
      }
      if req
        .index_li
        .iter()
        .skip(idx + 1)
        .any(|other| other.id == entry.id && other.key == entry.key)
      {
        return Err(Error::Conflict);
      }
    }
    let row_key = tenant_row_key(req.tenant_id, self.table, &req.primary_key);
    let new_key_li = self.index_keys_of(req.tenant_id, &req.primary_key, &req.index_li);

    let mut txn = store.begin(None).await?;
    txn
      .lock_keys(
        &[row_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await?;
    let old_raw = txn.get(&row_key, None).await?;
    if req.policy == WritePolicy::CreateOnly && old_raw.is_some() {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    let old_key_li = match &old_raw {
      Some(raw) => self.index_keys_of(
        req.tenant_id,
        &req.primary_key,
        &decode_stored(raw)?.index_li,
      ),
      None => Vec::new(),
    };
    let old_only_li: Vec<Vec<u8>> = old_key_li
      .iter()
      .filter(|key| !new_key_li.contains(key))
      .cloned()
      .collect();
    let mut new_only_li: Vec<Vec<u8>> = new_key_li
      .iter()
      .filter(|key| !old_key_li.contains(key))
      .cloned()
      .collect();
    new_only_li.sort();
    if !new_only_li.is_empty() {
      let ref_li: Vec<&[u8]> = new_only_li.iter().map(Vec::as_slice).collect();
      txn
        .lock_keys(&ref_li, LockMode::Exclusive, LockWaitPolicy::Block, None)
        .await?;
    }
    for key in &new_only_li {
      if let Some(existing) = txn.get(key, None).await?
        && existing != req.primary_key.as_slice()
      {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
    }
    for key in &old_only_li {
      txn.delete(key.clone())?;
    }
    for key in &new_only_li {
      txn.put_cond(key.clone(), req.primary_key.clone(), WriteCond::IfAbsent)?;
    }
    let stored = StoredValue {
      ver: ValueVer::V1,
      payload: req.payload,
      index_li: req.index_li,
    };
    let encoded = encode_stored(&stored);
    let row_cond = if req.policy == WritePolicy::CreateOnly {
      WriteCond::IfAbsent
    } else {
      WriteCond::None
    };
    txn.put_cond(row_key, encoded, row_cond)?;
    let res = txn.commit(None).await?;
    Ok(res.commit_ts.physical_ms)
  }

  /// Deletes one row and its secondary indexes atomically.
  pub async fn delete<S: KvStore>(
    &self,
    store: &S,
    tenant_id: TenantId,
    primary_key: &[u8],
  ) -> Result<bool> {
    let row_key = tenant_row_key(tenant_id, self.table, primary_key);
    let mut txn = store.begin(None).await?;
    txn
      .lock_keys(
        &[row_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await?;
    let Some(raw) = txn.get(&row_key, None).await? else {
      txn.rollback().await?;
      return Ok(false);
    };
    let stored = decode_stored(&raw)?;
    let old_key_li = self.index_keys_of(tenant_id, primary_key, &stored.index_li);
    for key in &old_key_li {
      txn.delete(key.clone())?;
    }
    txn.delete(row_key)?;
    txn.commit(None).await?;
    Ok(true)
  }

  /// Reads one row through a secondary index key.
  pub async fn get_by_index<S: KvStore>(
    &self,
    store: &S,
    tenant_id: TenantId,
    index_id: u8,
    index_value: &[u8],
  ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    let def = self
      .index_def(index_id)
      .ok_or(Error::InvalidKey("unknown index id"))?;
    let index_key = if def.unique {
      tenant_index_key(tenant_id, self.table, index_id, index_value, &[], true)
    } else {
      let mut prefix = tenant_index_prefix(tenant_id, self.table, index_id);
      encode_bytes(index_value, &mut prefix);
      let end = prefix_upper(&prefix).ok_or(Error::InvalidKey("unbounded index prefix"))?;
      let pair_li = store
        .scan(
          &KeyRange {
            start: prefix,
            end,
            reverse: false,
            limit: 1,
          },
          None,
          None,
        )
        .await?;
      let Some(pair) = pair_li.into_iter().next() else {
        return Ok(None);
      };
      pair.key
    };
    let Some(primary_key) = store.get(&index_key, None, None).await? else {
      return Ok(None);
    };
    let row_key = tenant_row_key(tenant_id, self.table, &primary_key);
    let Some(raw) = store.get(&row_key, None, None).await? else {
      return Ok(None);
    };
    let stored = decode_stored(&raw)?;
    Ok(Some((primary_key, stored.payload)))
  }

  /// Opens a bounded streaming primary-row cursor.
  pub async fn scan<S: KvStore + Clone>(&self, store: S, req: SysScanReq) -> Result<SysCursor<S>> {
    if req.table.get() != self.table.get() {
      return Err(Error::InvalidKey("scan table mismatch"));
    }
    SysCursor::new(store, req).await
  }

  fn index_keys_of(
    &self,
    tenant_id: TenantId,
    primary_key: &[u8],
    index_li: &[IndexEntry],
  ) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(index_li.len());
    for entry in index_li {
      if let Some(def) = self.index_def(entry.id) {
        out.push(tenant_index_key(
          tenant_id,
          self.table,
          entry.id,
          &entry.key,
          primary_key,
          def.unique,
        ));
      }
    }
    out
  }
}
