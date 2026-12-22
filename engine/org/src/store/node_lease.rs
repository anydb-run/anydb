//! Node lease reconciliation for quota slices.

use anydb_base::{NodeId, TimeoutBudget};
use anydb_catalog::{NodeLease, node_lease_key};
use anydb_spi_kv::KvStore;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{OrgMetaRecorder, OrgStore};
use crate::{
  cluster_node_id_of,
  error::{Error, Result},
};

/// Node lease keys fetched by one point-read request during reconciliation.
const NODE_LEASE_BATCH: usize = 64;

/// Host compute-node id that registered the `SYS_NODE_LEASE` of `node_id`.
///
/// Quota rows are keyed by the per-worker pack while the heartbeat table is
/// keyed by the raw compute-node id, so every liveness probe must translate.
pub(super) fn host_node_id(node_id: NodeId) -> u64 {
  u64::from(cluster_node_id_of(node_id))
}

/// Expiry of the heartbeat that owns `node_id`, if one was registered.
///
/// Every quota slice is keyed by a packed worker id and resolves through its
/// host compute-node heartbeat; a missing row still means "never registered",
/// never "dead".
pub(super) fn node_expire_of(node_expire: &HashMap<u64, u64>, node_id: NodeId) -> Option<u64> {
  node_expire.get(&host_node_id(node_id)).copied()
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Maps the given slice owners to their node lease expiry.
  ///
  /// A missing entry means the node never registered a lease, so its quota rows
  /// are left alone; only an explicit expired lease proves the holder crashed.
  ///
  /// Reconciliation only needs the host compute-node lease of each slice owner
  /// in the current scope, fetched in bounded batches.
  pub(super) async fn node_expire_slot_txn(
    &self,
    txn: &B::Txn,
    owner_li: &[NodeId],
    budget: TimeoutBudget,
  ) -> Result<HashMap<u64, u64>> {
    let mut seen = HashSet::with_capacity(owner_li.len());
    for node_id in owner_li {
      let host = host_node_id(*node_id);
      if host != 0 {
        seen.insert(host);
      }
    }
    let mut probe_li: Vec<u64> = seen.into_iter().collect();
    probe_li.sort_unstable();
    let mut slot = HashMap::with_capacity(probe_li.len());
    for chunk in probe_li.chunks(NODE_LEASE_BATCH) {
      let key_li: Vec<Vec<u8>> = chunk.iter().map(|id| node_lease_key(*id)).collect();
      let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      let value_li = self.get_many_txn(txn, &key_refs, budget).await?;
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
