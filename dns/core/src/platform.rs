//! Per-core DNS control plane over tenant-sharded system tables.

use anydb_spi_type::TableId;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_sys_table::{IndexDef, SysRecordTable, global_entry_key};

use crate::error::{Error, Result};

/// Internal allocator table id.
pub const DNS_ALLOC_TABLE: TableId = sys_table_id::DNS_ALLOC;

/// Per-core authoritative DNS control plane.
pub struct DnsPlane<S: KvStore + Clone> {
  pub(crate) store: S,
  pub(crate) zone: SysRecordTable,
  pub(crate) record: SysRecordTable,
  pub(crate) cname_base: SysRecordTable,
}

impl<S: KvStore + Clone> DnsPlane<S> {
  /// Constructs the three DNS system tables.
  pub fn new(store: S) -> Result<Self> {
    Ok(Self {
      store,
      zone: SysRecordTable::new(
        sys_table_id::DNS_ZONE,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      record: SysRecordTable::new(
        sys_table_id::DNS_RECORD,
        vec![IndexDef {
          id: 1,
          unique: false,
        }],
      )?,
      cname_base: SysRecordTable::new(
        sys_table_id::MAIL_CNAME_BASE,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
    })
  }

  /// Borrows the shared KV store.
  pub fn store(&self) -> &S {
    &self.store
  }

  pub(crate) fn table_of(&self, table: TableId) -> Option<&SysRecordTable> {
    match table.get() {
      v if v == sys_table_id::DNS_ZONE.get() => Some(&self.zone),
      v if v == sys_table_id::DNS_RECORD.get() => Some(&self.record),
      v if v == sys_table_id::MAIL_CNAME_BASE.get() => Some(&self.cname_base),
      _ => None,
    }
  }

  /// Allocates a monotonic id for one category.
  pub async fn alloc_id(&self, category: &[u8]) -> Result<u64> {
    let key = global_entry_key(DNS_ALLOC_TABLE, category, &[]);
    let mut txn = self.store.begin(None).await?;
    txn
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await?;
    let old = txn.get(&key, None).await?;
    let next = match old {
      Some(raw) => parse_be_u64(&raw)?.saturating_add(1),
      None => 1,
    };
    txn.put(key, next.to_be_bytes().to_vec())?;
    txn.commit(None).await?;
    Ok(next)
  }
}

pub(crate) fn parse_be_u64(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::InvalidRow("u64 value length"))?;
  Ok(u64::from_be_bytes(bytes))
}
