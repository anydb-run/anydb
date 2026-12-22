//! Paged key scan shared by the tests that assert exact key sets.

use std::error::Error as StdError;

use anydb_base::TimeoutBudget;
use anydb_fts::{
  KvPair,
  error::Result as GinResult,
  gin::ShardedGin,
  store::{GinStore, KvGinStore, SCAN_PAGE},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_store::SqlTxn;
use ordkey::next_key;

/// Scans at most `max` key/value pairs of `[begin, end)` page by page.
pub async fn page_li(
  txn: &mut SqlTxn<ScopedMemKvStore>,
  begin: &[u8],
  end: Option<&[u8]>,
  max: u32,
) -> GinResult<Vec<KvPair>> {
  let mut store = KvGinStore::new(txn);
  let mut out = Vec::new();
  let mut cursor = begin.to_vec();
  while out.len() < max as usize {
    let limit = SCAN_PAGE.min(max - out.len() as u32);
    let page = store
      .scan(&cursor, end, limit, TimeoutBudget::empty())
      .await?;
    let Some((last_key, _)) = page.last() else {
      break;
    };
    cursor = next_key(last_key);
    let short = page.len() < limit as usize;
    out.extend(page);
    if short {
      break;
    }
  }
  Ok(out)
}

/// Pending delta rows of one lexeme, capped at `max`.
pub async fn delta_row_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  lexeme: &str,
  max: u32,
) -> Result<Vec<Vec<u8>>, Box<dyn StdError>> {
  let span = gin.key().delta_lexeme_span(lexeme);
  let pair_li = page_li(txn, &span.begin, span.end.as_deref(), max).await?;
  Ok(pair_li.into_iter().map(|(key, _)| key).collect())
}
