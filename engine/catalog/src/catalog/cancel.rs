//! Cross-node cancel-signal rows addressed to one owning node.

use super::*;

impl<B: KvStore> Catalog<B> {
  /// Writes one cross-node cancel signal into the owning node's prefix.
  pub async fn put_cancel_signal(
    &self,
    target_node_id: u64,
    pid: u32,
    signal: &CancelSignal,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .put_raw(
        &cancel_signal_key(target_node_id, pid),
        &signal.encode(),
        budget,
      )
      .await
  }

  /// Loads one cross-node cancel signal addressed to `target_node_id`.
  pub async fn get_cancel_signal(
    &self,
    target_node_id: u64,
    pid: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<CancelSignal>> {
    let raw = self
      .get_raw(&cancel_signal_key(target_node_id, pid), budget)
      .await?;
    raw.map(|raw| CancelSignal::decode(&raw)).transpose()
  }

  /// Lists every cancel signal of one owning node as `(pid, signal)`.
  pub async fn list_cancel_signal_li(
    &self,
    target_node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u32, CancelSignal)>> {
    let begin = cancel_signal_prefix(target_node_id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut signal_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (_, pid) = parse_cancel_signal_key(&key).ok_or(Error::CorruptKey)?;
      signal_li.push((pid, CancelSignal::decode(&raw)?));
    }
    Ok(signal_li)
  }
}
