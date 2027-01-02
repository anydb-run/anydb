//! Direct-lookup `bucket_table` and fault-domain / capacity-weight aware placer (`FD2_33`).

use std::collections::BTreeMap;

use anydb_cluster_topo::{TopoView, hash64_seeded};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DcId, Jurisdiction, NodeId, PlaneMask, RackId, RegionId, ShardId};
use memento_hash::ShardId as RingShardId;

/// Maximum precomputed flat `BucketTable` length kept resident in L1/L2 cache.
pub const MAX_BUCKET_TABLE_LEN: usize = 65_536;

/// Source of relative node capacity weight for [`FaultDomainPlacer`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WeightSource {
  /// Uses the maximum endpoint weight declared by each member (default `100` if empty).
  #[default]
  EndpointMax,
  /// Uses the sum of `DATA`-plane endpoint weights declared by each member.
  EndpointDataSum,
  /// Uses an explicit sorted `(NodeId, weight)` map with `100` fallback weight for unlisted nodes.
  Explicit(Vec<(NodeId, u32)>),
}

/// Configuration for [`FaultDomainPlacer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WeightedPlacementCfg {
  /// Strategy used to derive positive per-node capacity weights.
  pub weight_source: WeightSource,
  /// Optional regulatory jurisdiction filter; members outside this jurisdiction are excluded.
  pub required_jurisdiction: Option<Jurisdiction>,
  /// Deterministic HRW tie-breaking seed.
  pub hash_seed: u64,
}

impl Default for WeightedPlacementCfg {
  fn default() -> Self {
    Self {
      weight_source: WeightSource::EndpointMax,
      required_jurisdiction: None,
      hash_seed: 0x414E_5944_425F_5254,
    }
  }
}

/// Placement policy governing how default shard ownership is materialized into [`BucketTable`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum PlacementPolicy {
  /// Precomputes `TopoView::ring()` (`MementoHash`) into a flat O(1) lookup table.
  #[default]
  DefaultMemento,
  /// Uses [`FaultDomainPlacer`] with capacity weights, locality spread, and minimal churn.
  FaultDomainWeighted(WeightedPlacementCfg),
}

/// Dense flat O(1) virtual-shard-to-node lookup table (`bucket_table`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BucketTable {
  owners: Box<[NodeId]>,
}

impl BucketTable {
  /// Creates an empty table representing zero routable members.
  #[inline]
  pub fn empty() -> Self {
    Self {
      owners: Box::new([]),
    }
  }

  /// Precomputes an O(1) flat table from an active `NodeRing`.
  pub fn from_ring(ring: &memento_hash::NodeRing, table_len: usize) -> Self {
    let mut owners = Vec::with_capacity(table_len);
    for idx in 0..table_len {
      let owner = ring.route_shard(RingShardId(idx as u64));
      owners.push(NodeId(owner.0));
    }
    Self {
      owners: owners.into_boxed_slice(),
    }
  }

  /// Number of precomputed shard slots in this table.
  #[inline]
  pub fn len(&self) -> usize {
    self.owners.len()
  }

  /// Returns `true` when no routable nodes exist.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.owners.is_empty()
  }

  /// Resolves the default owner for `shard` in O(1) with a single slice bounds check.
  #[inline]
  pub fn owner_of(&self, shard: ShardId) -> Option<NodeId> {
    if shard.0 >= self.owners.len() as u64 {
      return None;
    }
    Some(self.owners[shard.0 as usize])
  }

  /// Borrows the underlying dense owner array.
  #[inline]
  pub fn as_slice(&self) -> &[NodeId] {
    &self.owners
  }
}

/// Diagnostic distribution and churn metrics for a computed [`BucketTable`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PlacementReport {
  /// Number of virtual shards covered by the table.
  pub bucket_count: usize,
  /// Number of eligible `Active && DATA`-ready nodes included in placement.
  pub routable_nodes: usize,
  /// Assigned shard counts keyed by `NodeId`.
  pub per_node_counts: BTreeMap<NodeId, usize>,
  /// Assigned shard counts keyed by `(RegionId, DcId)`.
  pub per_dc_counts: BTreeMap<(RegionId, DcId), usize>,
  /// Assigned shard counts keyed by `(RegionId, DcId, RackId)`.
  pub per_rack_counts: BTreeMap<(RegionId, DcId, RackId), usize>,
  /// Number of buckets whose owner changed compared to the previous table.
  pub moved_buckets: usize,
}

#[derive(Clone, Copy)]
struct Candidate {
  id: NodeId,
  region: RegionId,
  dc: DcId,
  rack: RackId,
  weight: u64,
  quota: usize,
  assigned: usize,
}

#[inline]
fn member_weight(member: &MemberInfo, source: &WeightSource) -> u64 {
  match source {
    WeightSource::EndpointMax => {
      let mut best = 0_u64;
      for ep in member.endpoint_li.iter() {
        best = best.max(u64::from(ep.weight));
      }
      best.max(1)
    }
    WeightSource::EndpointDataSum => {
      let mut sum = 0_u64;
      for ep in member.endpoint_li.for_plane(PlaneMask::DATA) {
        sum = sum.saturating_add(u64::from(ep.weight));
      }
      sum.max(1)
    }
    WeightSource::Explicit(entries) => {
      for &(id, w) in entries {
        if id == member.id {
          return u64::from(w.max(1));
        }
      }
      100
    }
  }
}

/// Fault-domain and capacity-weight aware deterministic shard placer.
pub struct FaultDomainPlacer;

impl FaultDomainPlacer {
  /// Builds a [`BucketTable`] over `table_len` shards using `topo` and `cfg`,
  /// preserving existing assignments from `prev` up to each node's target weight quota.
  pub fn build(
    topo: &TopoView,
    table_len: usize,
    cfg: &WeightedPlacementCfg,
    prev: Option<&BucketTable>,
  ) -> BucketTable {
    if table_len == 0 {
      return BucketTable::empty();
    }
    let cluster = topo.cluster_topo();
    let mut cands: Vec<Candidate> = cluster
      .member_li
      .iter()
      .filter(|m| {
        m.is_role_routable(NodeRoleMask::DATA)
          && cfg
            .required_jurisdiction
            .is_none_or(|req| m.locality.jurisdiction == req)
      })
      .map(|m| Candidate {
        id: m.id,
        region: m.locality.region,
        dc: m.locality.dc,
        rack: m.locality.rack,
        weight: member_weight(m, &cfg.weight_source),
        quota: 0,
        assigned: 0,
      })
      .collect();
    if cands.is_empty() {
      return BucketTable::empty();
    }
    cands.sort_unstable_by_key(|c| c.id);

    // 1. Apportion target bucket quotas strictly proportional to node weights.
    let total_weight: u128 = cands.iter().map(|c| u128::from(c.weight)).sum();
    let mut remainders: Vec<(u128, usize)> = Vec::with_capacity(cands.len());
    let mut assigned_quota = 0_usize;
    for (idx, c) in cands.iter_mut().enumerate() {
      let scaled = u128::from(c.weight) * (table_len as u128);
      let base = (scaled / total_weight) as usize;
      c.quota = base;
      assigned_quota += base;
      remainders.push((scaled % total_weight, idx));
    }
    remainders.sort_unstable_by(|a, b| {
      b.0
        .cmp(&a.0)
        .then_with(|| cands[a.1].id.cmp(&cands[b.1].id))
    });
    let leftover = table_len.saturating_sub(assigned_quota);
    for &(_, idx) in remainders.iter().take(leftover) {
      cands[idx].quota += 1;
    }

    let mut id_to_idx: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut dc_quota: BTreeMap<(RegionId, DcId), usize> = BTreeMap::new();
    let mut rack_quota: BTreeMap<(RegionId, DcId, RackId), usize> = BTreeMap::new();
    for (idx, c) in cands.iter().enumerate() {
      id_to_idx.insert(c.id, idx);
      *dc_quota.entry((c.region, c.dc)).or_insert(0) += c.quota;
      *rack_quota.entry((c.region, c.dc, c.rack)).or_insert(0) += c.quota;
    }

    let mut owners: Vec<Option<NodeId>> = vec![None; table_len];
    let mut dc_assigned: BTreeMap<(RegionId, DcId), usize> = BTreeMap::new();
    let mut rack_assigned: BTreeMap<(RegionId, DcId, RackId), usize> = BTreeMap::new();

    // 2. Preserve compatible prior assignments up to each node's updated quota for minimal churn.
    if let Some(old) = prev {
      for (shard, &old_node) in old.as_slice().iter().take(table_len).enumerate() {
        if let Some(&idx) = id_to_idx.get(&old_node)
          && cands[idx].assigned < cands[idx].quota
        {
          owners[shard] = Some(old_node);
          cands[idx].assigned += 1;
          let c = &cands[idx];
          *dc_assigned.entry((c.region, c.dc)).or_insert(0) += 1;
          *rack_assigned.entry((c.region, c.dc, c.rack)).or_insert(0) += 1;
        }
      }
    }

    // 3. Assign remaining shards favoring the least-filled fault domain, breaking ties by HRW.
    for (shard, slot) in owners.iter_mut().enumerate() {
      if slot.is_some() {
        continue;
      }
      let shard_bytes = (shard as u64).to_le_bytes();
      let mut best_idx = 0_usize;
      let mut found = false;
      let mut best_key = (u128::MAX, u128::MAX, 0_u64);
      for (idx, c) in cands.iter().enumerate() {
        if c.assigned >= c.quota {
          continue;
        }
        let dc_q = match dc_quota.get(&(c.region, c.dc)) {
          Some(&v) => v.max(1) as u128,
          None => 1,
        };
        let dc_a = match dc_assigned.get(&(c.region, c.dc)) {
          Some(&v) => v as u128,
          None => 0,
        };
        let rack_q = match rack_quota.get(&(c.region, c.dc, c.rack)) {
          Some(&v) => v.max(1) as u128,
          None => 1,
        };
        let rack_a = match rack_assigned.get(&(c.region, c.dc, c.rack)) {
          Some(&v) => v as u128,
          None => 0,
        };
        let dc_ratio = (dc_a * 1_000_000) / dc_q;
        let rack_ratio = (rack_a * 1_000_000) / rack_q;
        let hrw = hash64_seeded(&shard_bytes, cfg.hash_seed ^ c.id.0);
        // Minimize (dc_ratio, rack_ratio, !hrw) so higher HRW wins within equally loaded domains.
        let key = (dc_ratio, rack_ratio, !hrw);
        if !found || key < best_key {
          best_key = key;
          best_idx = idx;
          found = true;
        }
      }
      let chosen = &mut cands[best_idx];
      chosen.assigned += 1;
      *slot = Some(chosen.id);
      *dc_assigned.entry((chosen.region, chosen.dc)).or_insert(0) += 1;
      *rack_assigned
        .entry((chosen.region, chosen.dc, chosen.rack))
        .or_insert(0) += 1;
    }

    let resolved: Vec<NodeId> = owners
      .into_iter()
      .map(|opt| match opt {
        Some(id) => id,
        None => cands[0].id,
      })
      .collect();
    BucketTable {
      owners: resolved.into_boxed_slice(),
    }
  }

  /// Resolves a single overflow shard beyond `MAX_BUCKET_TABLE_LEN` via deterministic weighted HRW.
  pub fn route_overflow(
    topo: &TopoView,
    shard: ShardId,
    cfg: &WeightedPlacementCfg,
  ) -> Option<NodeId> {
    let shard_bytes = shard.0.to_le_bytes();
    let cluster = topo.cluster_topo();
    let mut best: Option<(u128, NodeId)> = None;
    for m in cluster.member_li.iter() {
      if !m.is_role_routable(NodeRoleMask::DATA)
        || !cfg
          .required_jurisdiction
          .is_none_or(|req| m.locality.jurisdiction == req)
      {
        continue;
      }
      let w = u128::from(member_weight(m, &cfg.weight_source));
      let h = u128::from(hash64_seeded(&shard_bytes, cfg.hash_seed ^ m.id.0).max(1));
      let score = w.saturating_mul(h);
      if best.is_none_or(|(b_score, b_id)| score > b_score || (score == b_score && m.id < b_id)) {
        best = Some((score, m.id));
      }
    }
    best.map(|(_, id)| id)
  }

  /// Computes a [`PlacementReport`] summarizing bucket distribution and churn vs `prev`.
  pub fn report(
    topo: &TopoView,
    table: &BucketTable,
    prev: Option<&BucketTable>,
  ) -> PlacementReport {
    let mut per_node_counts: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut per_dc_counts: BTreeMap<(RegionId, DcId), usize> = BTreeMap::new();
    let mut per_rack_counts: BTreeMap<(RegionId, DcId, RackId), usize> = BTreeMap::new();

    for &owner in table.as_slice() {
      *per_node_counts.entry(owner).or_insert(0) += 1;
      if let Some(m) = topo.member(owner) {
        *per_dc_counts
          .entry((m.locality.region, m.locality.dc))
          .or_insert(0) += 1;
        *per_rack_counts
          .entry((m.locality.region, m.locality.dc, m.locality.rack))
          .or_insert(0) += 1;
      }
    }

    let moved_buckets = match prev {
      Some(old) => {
        let overlap = old.len().min(table.len());
        let overlap_moved = old
          .as_slice()
          .iter()
          .take(overlap)
          .zip(table.as_slice().iter().take(overlap))
          .filter(|(a, b)| a != b)
          .count();
        overlap_moved + table.len().saturating_sub(overlap)
      }
      None => table.len(),
    };

    PlacementReport {
      bucket_count: table.len(),
      routable_nodes: per_node_counts.len(),
      per_node_counts,
      per_dc_counts,
      per_rack_counts,
      moved_buckets,
    }
  }
}
