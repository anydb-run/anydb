//! Paged key scan shared by the tests that assert exact key sets.
//!
//! This is a submodule file, not a test target: each test crate that needs it
//! declares it with `#[path = "support/scan.rs"]`, so a crate that does not use
//! the helper never compiles it and never reports it as dead code.

use anydb_base::{TimeoutBudget, next_key};
use anydb_fts::{
  KvPair, Result as GinResult,
  gin::{GinStore, SCAN_PAGE, TiKvGinStore},
};
use anydb_kv_mock::MockTiKvClient;
use anydb_store::SqlTxn;

/// Scans at most `max` key/value pairs of `[begin, end)` page by page.
pub async fn page_li(
  txn: &mut SqlTxn<MockTiKvClient>,
  begin: &[u8],
  end: Option<&[u8]>,
  max: u32,
) -> GinResult<Vec<KvPair>> {
  let mut store = TiKvGinStore::new(txn);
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
