//! Per-database schema generation fencing for the write hooks.
//!
//! The generation row is bumped by every index-definition transaction. A hook
//! reads that single row first: its absence proves the database has no search
//! index at all, while an unchanged value lets the engine reuse its cached
//! index list instead of scanning every record.

use anydb_kv::{KvClient, TiKvTxn};

use crate::error::{Error, Result};

/// Reads the current generation, or `None` when no index was ever created.
pub(crate) async fn read<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<Option<u64>> {
  let Some(raw) = txn.get(key).await? else {
    return Ok(None);
  };
  let raw: [u8; 8] = raw
    .as_slice()
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("schema generation")))?;
  Ok(Some(u64::from_be_bytes(raw)))
}

/// Atomically increments the generation inside `txn`.
pub(crate) async fn bump<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  key: &[u8],
) -> Result<u64> {
  let next = read(txn, key).await?.unwrap_or(0).saturating_add(1);
  txn.put(key, &next.to_be_bytes())?;
  Ok(next)
}
