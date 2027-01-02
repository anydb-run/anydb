//! Direct-lookup `bucket_table` and fault-domain / capacity-weight aware placer (`FD2_33`).

use std::collections::BTreeMap;

use anydb_cluster_topo::{TopoView, hash64_seeded};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DcId, Jurisdiction, NodeId, PlaneMask, RackId, RegionId, ShardId};
use ihash::{HashMap, HashMapExt};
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

  /// Creates a table directly from an explicit owner slice.
  #[inline]
  pub fn from_owners(owners: Box<[NodeId]>) -> Self {
    Self { owners }
  }

  /// Precomputes an O(1) flat table from an active `NodeRing`.
  pub fn from_ring(ring: &memento_hash::NodeRing, table_len: usize) -> Self {
    let mut owners = Vec::with_capacity(table_len);
    for idx in 0..table_len {
      let Ok(sid) = u64::try_from(idx) else {
        break;
      };
      let owner = ring.route_shard(RingShardId(sid));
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
    let Ok(idx) = usize::try_from(shard.0) else {
      return None;
    };
    self.owners.get(idx).copied()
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
  dc_idx: usize,
  rack_idx: usize,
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

#[inline]
fn neg_ln_q16(h: u64) -> u64 {
  // Deterministic integer-only fixed-point -ln(h / 2^64) * 65536 using Pade [1/1] for ln(1+x).
  let lz = u64::from(h.leading_zeros());
  let shifted = h << lz;
  let frac = (shifted >> 47) & 0xFFFF;
  const LN2_Q16: u64 = 45_426;
  let ln_one_plus = (frac * 131_072) / (131_072 + frac);
  (lz + 1) * LN2_Q16 - ln_one_plus
}

#[inline]
fn weighted_hrw_cost(shard_bytes: &[u8; 8], cand_id: NodeId, weight: u64, hash_seed: u64) -> u128 {
  let h = hash64_seeded(shard_bytes, hash_seed ^ cand_id.0).max(1);
  (u128::from(neg_ln_q16(h).max(1)) << 48) / u128::from(weight)
}

/// Fault-domain and capacity-weight aware deterministic shard placer.
pub struct FaultDomainPlacer;

impl FaultDomainPlacer {
  /// Builds a [`BucketTable`] over `table_len` shards as a pure function of `(topo, table_len, cfg)`.
  pub fn build(topo: &TopoView, table_len: usize, cfg: &WeightedPlacementCfg) -> BucketTable {
    if table_len == 0 {
      return BucketTable::empty();
    }
    let cluster = topo.cluster_topo();
    let mut dc_map: HashMap<(RegionId, DcId), usize> = HashMap::new();
    let mut rack_map: HashMap<(RegionId, DcId, RackId), usize> = HashMap::new();
    let mut cands: Vec<Candidate> = Vec::new();
    for m in cluster.member_li.iter() {
      if !m.is_role_routable(NodeRoleMask::DATA)
        || !cfg
          .required_jurisdiction
          .is_none_or(|req| m.locality.jurisdiction == req)
      {
        continue;
      }
      let dc_key = (m.locality.region, m.locality.dc);
      let next_dc = dc_map.len();
      let dc_idx = *dc_map.entry(dc_key).or_insert(next_dc);
      let rack_key = (m.locality.region, m.locality.dc, m.locality.rack);
      let next_rack = rack_map.len();
      let rack_idx = *rack_map.entry(rack_key).or_insert(next_rack);
      cands.push(Candidate {
        id: m.id,
        dc_idx,
        rack_idx,
        weight: member_weight(m, &cfg.weight_source),
        quota: 0,
        assigned: 0,
      });
    }
    if cands.is_empty() {
      return BucketTable::empty();
    }
    cands.sort_unstable_by_key(|c| c.id);

    // 1. Apportion target bucket quotas strictly proportional to node weights.
    let total_weight: u128 = cands.iter().map(|c| u128::from(c.weight)).sum();
    let Ok(table_len_u128) = u128::try_from(table_len) else {
      return BucketTable::empty();
    };
    let mut remainders: Vec<(u128, usize)> = Vec::with_capacity(cands.len());
    let mut assigned_quota = 0_usize;
    for (idx, c) in cands.iter_mut().enumerate() {
      let scaled = u128::from(c.weight) * table_len_u128;
      let Ok(base) = usize::try_from(scaled / total_weight) else {
        return BucketTable::empty();
      };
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

    let mut dc_quota = vec![0_usize; dc_map.len()];
    let mut rack_quota = vec![0_usize; rack_map.len()];
    for c in &cands {
      dc_quota[c.dc_idx] += c.quota;
      rack_quota[c.rack_idx] += c.quota;
    }
    for q in &mut dc_quota {
      *q = (*q).max(1);
    }
    for q in &mut rack_quota {
      *q = (*q).max(1);
    }

    let mut owners: Vec<NodeId> = vec![cands[0].id; table_len];
    let mut owner_idx: Vec<usize> = vec![0; table_len];
    let mut margins: Vec<u128> = vec![0; table_len];
    let mut dc_assigned = vec![0_usize; dc_map.len()];
    let mut rack_assigned = vec![0_usize; rack_map.len()];

    // 2. Pure-function weighted exponential-race HRW keeps shard movement minimal across edits.
    for shard in 0..table_len {
      let Ok(shard_u64) = u64::try_from(shard) else {
        continue;
      };
      let shard_bytes = shard_u64.to_le_bytes();
      let mut best_idx = 0_usize;
      let mut best_cost = u128::MAX;
      let mut second_cost = u128::MAX;
      for (idx, c) in cands.iter().enumerate() {
        let cost = weighted_hrw_cost(&shard_bytes, c.id, c.weight, cfg.hash_seed);
        if cost < best_cost || (cost == best_cost && c.id < cands[best_idx].id) {
          second_cost = best_cost;
          best_cost = cost;
          best_idx = idx;
        } else if cost < second_cost {
          second_cost = cost;
        }
      }
      owners[shard] = cands[best_idx].id;
      owner_idx[shard] = best_idx;
      margins[shard] = second_cost.saturating_sub(best_cost);
      cands[best_idx].assigned += 1;
      dc_assigned[cands[best_idx].dc_idx] += 1;
      rack_assigned[cands[best_idx].rack_idx] += 1;
    }

    // 3. Rebalance only over-quota excess shards onto under-quota nodes favoring spread and HRW.
    let mut under_cands: Vec<usize> = (0..cands.len())
      .filter(|&idx| cands[idx].assigned < cands[idx].quota)
      .collect();
    if !under_cands.is_empty() {
      let mut per_over: Vec<Vec<(u128, usize)>> = vec![Vec::new(); cands.len()];
      for (shard, &idx) in owner_idx.iter().enumerate() {
        if cands[idx].assigned > cands[idx].quota {
          per_over[idx].push((margins[shard], shard));
        }
      }
      let mut excess_shards = Vec::new();
      for (idx, shard_li) in per_over.iter_mut().enumerate() {
        if cands[idx].assigned <= cands[idx].quota {
          continue;
        }
        let excess = cands[idx].assigned - cands[idx].quota;
        shard_li.sort_unstable();
        for &(_, shard) in shard_li.iter().take(excess) {
          cands[idx].assigned -= 1;
          dc_assigned[cands[idx].dc_idx] -= 1;
          rack_assigned[cands[idx].rack_idx] -= 1;
          excess_shards.push(shard);
        }
      }
      excess_shards.sort_unstable();

      for shard in excess_shards {
        if under_cands.is_empty() {
          break;
        }
        let Ok(shard_u64) = u64::try_from(shard) else {
          continue;
        };
        let shard_bytes = shard_u64.to_le_bytes();
        let mut best_pos = 0_usize;
        let mut best_key = (u128::MAX, u128::MAX, u128::MAX, u64::MAX);
        for (pos, &idx) in under_cands.iter().enumerate() {
          let c = &cands[idx];
          let Ok(dc_q) = u128::try_from(dc_quota[c.dc_idx]) else {
            continue;
          };
          let Ok(dc_a) = u128::try_from(dc_assigned[c.dc_idx]) else {
            continue;
          };
          let Ok(rack_q) = u128::try_from(rack_quota[c.rack_idx]) else {
            continue;
          };
          let Ok(rack_a) = u128::try_from(rack_assigned[c.rack_idx]) else {
            continue;
          };
          let dc_ratio = (dc_a * 1_000_000) / dc_q;
          let rack_ratio = (rack_a * 1_000_000) / rack_q;
          let cost = weighted_hrw_cost(&shard_bytes, c.id, c.weight, cfg.hash_seed);
          let key = (dc_ratio, rack_ratio, cost, c.id.0);
          if key < best_key {
            best_key = key;
            best_pos = pos;
          }
        }
        let best_idx = under_cands[best_pos];
        let chosen = &mut cands[best_idx];
        chosen.assigned += 1;
        owners[shard] = chosen.id;
        dc_assigned[chosen.dc_idx] += 1;
        rack_assigned[chosen.rack_idx] += 1;
        if chosen.assigned >= chosen.quota {
          under_cands.swap_remove(best_pos);
        }
      }
    }

    BucketTable {
      owners: owners.into_boxed_slice(),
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
