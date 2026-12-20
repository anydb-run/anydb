//! Node lease reconciliation for quota slices.

use std::time::Instant;

use anydb_base::{NodeId, TimeoutBudget};
use anydb_catalog::{NodeLease, node_lease_key};
use anydb_kv::{GetReq, KvClient, ReadMode};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{REQUEST_SOURCE, TiKvOrgStore, host_node_id};
use crate::error::{Error, Result};

/// Node lease keys fetched by one point-read request during reconciliation.
const NODE_LEASE_BATCH: usize = 64;

impl<B: KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Maps the given slice owners to their node lease expiry.
  ///
  /// A missing entry means the node never registered a lease, so its quota rows
  /// are left alone; only an explicit expired lease proves the holder crashed.
  ///
  /// Reconciliation only needs the leases of nodes that own slices in the
  /// current scope, so each owner contributes at most two candidate keys (its
  /// host and its raw identifier) and the keys are fetched in bounded batches.
  pub(super) async fn node_expire_slot(
    &self,
    owner_li: &[NodeId],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<HashMap<u64, u64>> {
    let mut seen = HashSet::with_capacity(owner_li.len().saturating_mul(2));
    for node_id in owner_li {
      let host = host_node_id(*node_id);
      if host != 0 {
        seen.insert(host);
      }
      let raw = node_id.get();
      if raw != host {
        seen.insert(raw);
      }
    }
    let mut probe_li: Vec<u64> = seen.into_iter().collect();
    probe_li.sort_unstable();
    let mut slot = HashMap::with_capacity(probe_li.len());
    for chunk in probe_li.chunks(NODE_LEASE_BATCH) {
      let key_li: Vec<Vec<u8>> = chunk.iter().map(|id| node_lease_key(*id)).collect();
      let value_li = self
        .backend
        .get(GetReq {
          key_li: key_li.clone(),
          ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
        .await?;
      if value_li.len() != key_li.len() {
        return Err(Error::CorruptValue);
      }
      for (idx, value) in value_li.into_iter().enumerate() {
        let Some(raw) = value else {
          continue;
        };
        let lease = NodeLease::decode(&raw).map_err(|_| Error::CorruptValue)?;
        if lease.node_id.get() != chunk[idx] {
          return Err(Error::CorruptValue);
        }
        slot.insert(lease.node_id.get(), lease.expire_ts_ms);
      }
    }
    Ok(slot)
  }
}
