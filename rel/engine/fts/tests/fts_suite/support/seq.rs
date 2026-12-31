use std::cell::Cell;

use anydb_base::TimeoutBudget;
use anydb_fts::{
  error::Result as GinResult,
  store::{GinDocAlloc, GinDocKey},
};

/// Hands out a caller-chosen document number sequence so a test can place
/// documents in explicit shards without indexing 65k rows.
pub struct SeqAlloc(Cell<u64>);

impl SeqAlloc {
  pub fn new(first: u64) -> Self {
    Self(Cell::new(first))
  }
}

impl GinDocAlloc for SeqAlloc {
  async fn next_doc_id(
    &self,
    _key: GinDocKey,
    _now_ms: u64,
    _budget: TimeoutBudget,
  ) -> GinResult<u64> {
    let id = self.0.get();
    self.0.set(id + 1);
    Ok(id)
  }
}
