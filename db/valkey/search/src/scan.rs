//! Prefix scans shared by the `FT.*` command handlers.

use anydb_base::strinc;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{codec::SCAN_BATCH, error::Result, plan::after_key};

/// Scans every pair under one logical prefix.
pub(crate) async fn scan_prefix<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let end = strinc(prefix).unwrap_or_default();
  let limit = u32::try_from(SCAN_BATCH).unwrap_or(u32::MAX);
  let mut cursor = prefix.to_vec();
  let mut out = Vec::new();
  loop {
    let page = txn.scan(&cursor, &end, limit).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_BATCH;
    cursor = after_key(last);
    out.extend(page);
    if short {
      break;
    }
  }
  Ok(out)
}

/// Deletes every pair under one logical prefix.
pub(crate) async fn delete_prefix<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
) -> Result<()> {
  let pair_li = scan_prefix(txn, prefix).await?;
  for (key, _) in pair_li {
    txn.delete(&key)?;
  }
  Ok(())
}
