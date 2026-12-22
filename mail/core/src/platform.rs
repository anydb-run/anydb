//! Mail control plane backed by tenant-sharded system tables and object storage.

use std::time::{SystemTime, UNIX_EPOCH};

use anydb_spi_type::TableId;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::ObjStore;
use anydb_sys_table::{IndexDef, SysRecordTable, global_entry_key};

use crate::error::{Error, Result};

/// Internal allocator table id.
pub const MAIL_ALLOC_TABLE: TableId = sys_table_id::MAIL_ALLOC;

/// Per-core mail control plane over a shared KV store and object store.
pub struct MailPlane<S: KvStore + Clone, O: ObjStore> {
  pub(crate) store: S,
  pub(crate) obj: O,
  pub(crate) domain: SysRecordTable,
  pub(crate) domain_check: SysRecordTable,
  pub(crate) dkim: SysRecordTable,
  pub(crate) account: SysRecordTable,
  pub(crate) route_rule: SysRecordTable,
  pub(crate) message: SysRecordTable,
  pub(crate) attachment: SysRecordTable,
  pub(crate) outbox: SysRecordTable,
  pub(crate) host_ip: SysRecordTable,
  pub(crate) host_health: SysRecordTable,
  pub(crate) ip_pool: SysRecordTable,
  pub(crate) pool_member: SysRecordTable,
  pub(crate) v6_lease: SysRecordTable,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Constructs all 13 mail system tables.
  pub fn new(store: S, obj: O) -> Result<Self> {
    Ok(Self {
      store,
      obj,
      domain: SysRecordTable::new(
        sys_table_id::MAIL_DOMAIN,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      domain_check: SysRecordTable::new(
        sys_table_id::MAIL_DOMAIN_CHECK,
        vec![IndexDef {
          id: 1,
          unique: false,
        }],
      )?,
      dkim: SysRecordTable::new(sys_table_id::MAIL_DKIM_KEY, Vec::new())?,
      account: SysRecordTable::new(
        sys_table_id::MAIL_ACCOUNT,
        vec![
          IndexDef {
            id: 1,
            unique: true,
          },
          IndexDef {
            id: 2,
            unique: false,
          },
        ],
      )?,
      route_rule: SysRecordTable::new(sys_table_id::MAIL_ROUTE_RULE, Vec::new())?,
      message: SysRecordTable::new(
        sys_table_id::MAIL_MESSAGE,
        vec![
          IndexDef {
            id: 1,
            unique: false,
          },
          IndexDef {
            id: 2,
            unique: false,
          },
          IndexDef {
            id: 3,
            unique: false,
          },
        ],
      )?,
      attachment: SysRecordTable::new(sys_table_id::MAIL_ATTACHMENT, Vec::new())?,
      outbox: SysRecordTable::new(
        sys_table_id::MAIL_OUTBOX,
        vec![IndexDef {
          id: 1,
          unique: false,
        }],
      )?,
      host_ip: SysRecordTable::new(
        sys_table_id::MAIL_HOST_IP,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      host_health: SysRecordTable::new(sys_table_id::MAIL_HOST_HEALTH, Vec::new())?,
      ip_pool: SysRecordTable::new(
        sys_table_id::MAIL_IP_POOL,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      pool_member: SysRecordTable::new(sys_table_id::MAIL_IP_POOL_MEMBER, Vec::new())?,
      v6_lease: SysRecordTable::new(
        sys_table_id::MAIL_V6_LEASE,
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

  /// Borrows the object store.
  pub fn obj(&self) -> &O {
    &self.obj
  }

  pub(crate) fn table_of(&self, table: TableId) -> Option<&SysRecordTable> {
    match table.get() {
      v if v == sys_table_id::MAIL_DOMAIN.get() => Some(&self.domain),
      v if v == sys_table_id::MAIL_DOMAIN_CHECK.get() => Some(&self.domain_check),
      v if v == sys_table_id::MAIL_DKIM_KEY.get() => Some(&self.dkim),
      v if v == sys_table_id::MAIL_ACCOUNT.get() => Some(&self.account),
      v if v == sys_table_id::MAIL_ROUTE_RULE.get() => Some(&self.route_rule),
      v if v == sys_table_id::MAIL_MESSAGE.get() => Some(&self.message),
      v if v == sys_table_id::MAIL_ATTACHMENT.get() => Some(&self.attachment),
      v if v == sys_table_id::MAIL_OUTBOX.get() => Some(&self.outbox),
      v if v == sys_table_id::MAIL_HOST_IP.get() => Some(&self.host_ip),
      v if v == sys_table_id::MAIL_HOST_HEALTH.get() => Some(&self.host_health),
      v if v == sys_table_id::MAIL_IP_POOL.get() => Some(&self.ip_pool),
      v if v == sys_table_id::MAIL_IP_POOL_MEMBER.get() => Some(&self.pool_member),
      v if v == sys_table_id::MAIL_V6_LEASE.get() => Some(&self.v6_lease),
      _ => None,
    }
  }

  /// Allocates a monotonically increasing identifier for `category`.
  pub async fn alloc_id(&self, category: &[u8]) -> Result<u64> {
    let key = global_entry_key(MAIL_ALLOC_TABLE, category, &[]);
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

pub(crate) fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_millis() as u64)
    .unwrap_or(0)
}
