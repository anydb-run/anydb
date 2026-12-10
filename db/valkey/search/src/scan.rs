//! Prefix scans shared by the `FT.*` command handlers.

use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  codec::{SCAN_PAGE, prefix_end},
  error::Result,
  plan::after_key,
};

/// Scans every pair under one logical prefix.
pub(crate) async fn scan_prefix<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let end = prefix_end(prefix)?;
  let mut cursor = prefix.to_vec();
  let mut out = Vec::new();
  loop {
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    out.extend(page);
    if short {
      break;
    }
  }
  Ok(out)
}
