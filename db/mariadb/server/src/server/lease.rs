//! Inbound replication slot lease over the shared engine backend.

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{SubLease, sub_lease_key};
use anydb_kv::KvClient;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};

use crate::{
  engine::{MariaDbEngine, SqlErr},
  error::{Error, Result},
  module::repl::SLOT_ID,
};

/// Lease time-to-live for the inbound subscription.
pub(crate) const REPL_LEASE_TTL_MS: u64 = 15_000;

pub(crate) async fn renew_replica_lease<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
  owner: LeaseOwnerId,
  acquire: bool,
) -> Result<bool> {
  let now = engine
    .backend()
    .tso()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease timestamp: {err}"))))?;
  let key = sub_lease_key(tenant_id, db_id, SLOT_ID);
  let cfg = SqlTxnCfg::new()
    .with_isolation(IsolationLevel::Serializable)
    .with_budget(TimeoutBudget::empty());
  let mut txn = SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease transaction: {err}"))))?;
  let raw = txn
    .get(&key)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease read: {err}"))))?;
  if let Some(raw) = &raw {
    let lease = SubLease::decode(raw)
      .map_err(|err| Error::from(SqlErr::internal(format!("lease decode: {err}"))))?;
    if lease.owner_id != owner && lease.is_live(now) {
      txn
        .rollback()
        .await
        .map_err(|err| Error::from(SqlErr::internal(format!("lease rollback: {err}"))))?;
      return Ok(false);
    }
  } else if !acquire {
    txn
      .rollback()
      .await
      .map_err(|err| Error::from(SqlErr::internal(format!("lease rollback: {err}"))))?;
    return Ok(false);
  }
  let next = SubLease {
    owner_id: owner,
    expire_ts_ms: now.saturating_add(REPL_LEASE_TTL_MS),
    slot_id: SLOT_ID,
  };
  txn
    .put(&key, &next.encode())
    .map_err(|err| Error::from(SqlErr::internal(format!("lease write: {err}"))))?;
  match txn.commit().await {
    Ok(_) => Ok(true),
    Err(_) => Ok(false),
  }
}

pub(crate) async fn release_replica_lease<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
  owner: LeaseOwnerId,
) -> Result<()> {
  let key = sub_lease_key(tenant_id, db_id, SLOT_ID);
  let cfg = SqlTxnCfg::new()
    .with_isolation(IsolationLevel::Serializable)
    .with_budget(TimeoutBudget::empty());
  let mut txn = SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease transaction: {err}"))))?;
  if let Some(raw) = txn
    .get(&key)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease read: {err}"))))?
  {
    let lease = SubLease::decode(&raw)
      .map_err(|err| Error::from(SqlErr::internal(format!("lease decode: {err}"))))?;
    if lease.owner_id == owner {
      txn
        .delete(&key)
        .map_err(|err| Error::from(SqlErr::internal(format!("lease delete: {err}"))))?;
    }
  }
  txn
    .commit()
    .await
    .map(|_| ())
    .map_err(|err| Error::from(SqlErr::internal(format!("lease commit: {err}"))))
}
