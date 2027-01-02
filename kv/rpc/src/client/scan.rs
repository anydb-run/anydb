//! Topology-versioned range scan target cache and ordered prefix-override lookup for [`super::KvRpcClient`].

use core::cmp::Ordering;

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteResult, RouteSource, RouteTarget};
use anydb_cluster_topo::{OwnerOverride, TopoView};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{
  COLOCATION_KEY_TAG, DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

type RouteKeySet = HashSet<(ShardId, NodeId, Option<Epoch>)>;

struct CachedPrefixOverride {
  prefix: Vec<u8>,
  shard: ShardId,
  entry: OwnerOverride,
  /// Index of the nearest strictly shorter proper prefix in `prefixes`.
  parent: Option<usize>,
}

/// Cached sorted prefix-override index and default shard targets for one topology version.
pub(super) struct ScanTargetCache {
  ver: TopoVer,
  hint_gen: u64,
  shard_count: u32,
  self_node: NodeId,
  prefixes: Vec<CachedPrefixOverride>,
  /// Cached `0..shard_count` routes when no shard override or hint carries an expiration.
  base_targets: Option<Vec<RouteTarget>>,
}

impl ScanTargetCache {
  fn matches(&self, router: &ClusterRouter) -> bool {
    let topo = router.topo();
    self.ver == topo.ver()
      && self.hint_gen == topo.hint_gen()
      && self.shard_count == router.shard_count()
      && self.self_node == router.self_node()
  }

  fn rebuild(router: &ClusterRouter, now: DeadlineMs) -> Self {
    let topo = router.topo();
    // `TopoView::prefix_override_iter` iterates a `BTreeMap`, so entries are lexicographically sorted.
    let mut prefixes: Vec<CachedPrefixOverride> = topo
      .prefix_override_iter()
      .map(|(prefix, shard, entry)| CachedPrefixOverride {
        prefix: prefix.to_vec(),
        shard,
        entry,
        parent: None,
      })
      .collect();
    let mut stack: Vec<usize> = Vec::new();
    for idx in 0..prefixes.len() {
      while let Some(&top) = stack.last() {
        if prefixes[idx].prefix.starts_with(&prefixes[top].prefix) {
          break;
        }
        stack.pop();
      }
      prefixes[idx].parent = stack.last().copied();
      stack.push(idx);
    }

    let shard_count = router.shard_count();
    let base_targets = build_static_base_targets(router, shard_count, now);
    Self {
      ver: topo.ver(),
      hint_gen: topo.hint_gen(),
      shard_count,
      self_node: router.self_node(),
      prefixes,
      base_targets,
    }
  }

  fn longest_ancestor(&self, start: &[u8]) -> (usize, Option<usize>) {
    let pos = self
      .prefixes
      .partition_point(|p| p.prefix.as_slice() <= start);
    let mut idx = pos;
    let mut ancestor = None;
    while idx > 0 {
      let cand = &self.prefixes[idx - 1];
      if start.starts_with(&cand.prefix) {
        ancestor = Some(idx - 1);
        break;
      }
      let lcp = common_prefix_len(&cand.prefix, start);
      idx = self.prefixes[..idx - 1].partition_point(|p| p.prefix.as_slice() <= &start[..lcp]);
    }
    (pos, ancestor)
  }

  fn forward_slice(&self, pos: usize, end: &[u8]) -> &[CachedPrefixOverride] {
    let end_pos = if end.is_empty() {
      self.prefixes.len()
    } else {
      self.prefixes.partition_point(|p| p.prefix.as_slice() < end)
    };
    if end_pos > pos {
      &self.prefixes[pos..end_pos]
    } else {
      &[]
    }
  }
}

fn build_static_base_targets(
  router: &ClusterRouter,
  shard_count: u32,
  now: DeadlineMs,
) -> Option<Vec<RouteTarget>> {
  let topo = router.topo();
  let mut targets = Vec::with_capacity(shard_count as usize);
  for sid in 0..shard_count {
    let shard = ShardId(u64::from(sid));
    let has_expiring_override = topo
      .peek_shard_override(shard, now)
      .is_some_and(|ov| ov.expire_ms.is_some());
    let has_expiring_hint = topo
      .peek_shard_hint(shard, now)
      .is_some_and(|hint| hint.expire_ms.is_some());
    if has_expiring_override || has_expiring_hint {
      return None;
    }
    targets.push(router.route_shard(shard, now).ok()?);
  }
  Some(targets)
}

fn is_data_routable(topo: &TopoView, node: NodeId) -> bool {
  topo
    .member(node)
    .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
  a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

pub(super) fn scan_targets_in(
  cache_slot: &mut Option<ScanTargetCache>,
  router: &ClusterRouter,
  start: &[u8],
  end: &[u8],
  now_ms: u64,
) -> RouteResult<Vec<RouteTarget>> {
  let now = DeadlineMs(now_ms);
  let cache = match cache_slot {
    Some(existing) if existing.matches(router) => existing,
    slot => slot.insert(ScanTargetCache::rebuild(router, now)),
  };
  let topo = router.topo();
  let (pos, start_ancestor) = cache.longest_ancestor(start);
  let forward = cache.forward_slice(pos, end);

  // Fast path: `[start, end)` covered by an active prefix override with no differing child prefix inside.
  if !end.is_empty() {
    let mut skipped_live: Vec<usize> = Vec::new();
    let mut cur = start_ancestor;
    let mut covering: Option<usize> = None;
    while let Some(idx) = cur {
      let item = &cache.prefixes[idx];
      if !item.entry.is_expired(now) {
        if prefix_covers_range(&item.prefix, start, end) {
          covering = Some(idx);
          break;
        }
        skipped_live.push(idx);
      }
      cur = item.parent;
    }
    if let Some(cov_idx) = covering {
      let cov = &cache.prefixes[cov_idx];
      let is_split = |sub: &CachedPrefixOverride| {
        !sub.entry.is_expired(now)
          && sub.prefix.len() > cov.prefix.len()
          && (sub.shard != cov.shard
            || sub.entry.owner != cov.entry.owner
            || sub.entry.epoch != cov.entry.epoch
            || !is_data_routable(topo, sub.entry.owner))
      };
      let has_split_child =
        skipped_live.iter().any(|&i| is_split(&cache.prefixes[i])) || forward.iter().any(is_split);
      if !has_split_child {
        let target = router.route(start, now)?;
        if target.shard == cov.shard && target.owner == cov.entry.owner {
          return Ok(vec![target]);
        }
      }
    }
  }

  // Fast path: both bounds share the exact same colocation shard slice and no prefix override splits inside.
  if start.first() == Some(&COLOCATION_KEY_TAG)
    && end.first() == Some(&COLOCATION_KEY_TAG)
    && let Ok(s_slice) = colocation_shard_slice(start)
    && let Ok(e_slice) = colocation_shard_slice(end)
    && s_slice == e_slice
  {
    let mut has_live_ancestor = false;
    let mut cur = start_ancestor;
    while let Some(idx) = cur {
      let item = &cache.prefixes[idx];
      if !item.entry.is_expired(now) {
        has_live_ancestor = true;
        break;
      }
      cur = item.parent;
    }
    let has_split = has_live_ancestor || forward.iter().any(|p| !p.entry.is_expired(now));
    if !has_split {
      return Ok(vec![router.route(start, now)?]);
    }
  }

  let mut targets = match &cache.base_targets {
    Some(cached) => cached.clone(),
    None => {
      let shard_count = router.shard_count();
      let mut resolved = Vec::with_capacity(shard_count as usize);
      for sid in 0..shard_count {
        resolved.push(router.route_shard(ShardId(u64::from(sid)), now)?);
      }
      resolved
    }
  };

  let mut live_overrides: Vec<&CachedPrefixOverride> = Vec::new();
  let mut cur = start_ancestor;
  while let Some(idx) = cur {
    let item = &cache.prefixes[idx];
    if !item.entry.is_expired(now) {
      live_overrides.push(item);
    }
    cur = item.parent;
  }
  for item in forward {
    if !item.entry.is_expired(now) {
      live_overrides.push(item);
    }
  }
  if live_overrides.is_empty() {
    return Ok(targets);
  }

  let mut default_slot: HashMap<ShardId, usize> = HashMap::with_capacity(targets.len());
  let mut seen_targets: RouteKeySet = HashSet::with_capacity(targets.len());
  for (idx, target) in targets.iter().enumerate() {
    if target.shard_epoch.is_none() {
      default_slot.insert(target.shard, idx);
    }
    seen_targets.insert((target.shard, target.owner, target.shard_epoch));
  }
  for item in live_overrides {
    if !is_data_routable(topo, item.entry.owner) {
      return Err(RouteErr::NotRoutable(item.entry.owner));
    }
    let ov_target = RouteTarget {
      shard: item.shard,
      owner: item.entry.owner,
      route_ver: topo.ver(),
      shard_epoch: Some(item.entry.epoch),
      is_local: item.entry.owner == router.self_node(),
      source: RouteSource::PrefixOverride,
    };
    if let Some(slot) = default_slot.remove(&ov_target.shard) {
      let prev = &targets[slot];
      seen_targets.remove(&(prev.shard, prev.owner, prev.shard_epoch));
      seen_targets.insert((ov_target.shard, ov_target.owner, ov_target.shard_epoch));
      targets[slot] = ov_target;
    } else if seen_targets.insert((ov_target.shard, ov_target.owner, ov_target.shard_epoch)) {
      targets.push(ov_target);
    }
  }
  Ok(targets)
}

fn prefix_covers_range(prefix: &[u8], start: &[u8], end: &[u8]) -> bool {
  if prefix.is_empty() || end.is_empty() || !start.starts_with(prefix) {
    return false;
  }
  if end.starts_with(prefix) {
    return true;
  }
  let Some(pos) = prefix.iter().rposition(|&b| b != u8::MAX) else {
    return true;
  };
  match end.get(..pos).map(|head| head.cmp(&prefix[..pos])) {
    Some(Ordering::Less) => true,
    Some(Ordering::Greater) => false,
    Some(Ordering::Equal) => match end.get(pos) {
      None => true,
      Some(&b) => match b.cmp(&(prefix[pos] + 1)) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => end.len() == pos + 1,
      },
    },
    None => end <= &prefix[..pos],
  }
}
