//! Zero-clone shard and nested-prefix range target resolution helpers for [`super::KvRpcClient`].

use core::cmp::Ordering;

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteResult, RouteSource, RouteTarget};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{
  COLOCATION_KEY_TAG, DeadlineMs, Epoch, NodeId, ShardId, colocation_shard_slice,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

type RouteKeySet = HashSet<(ShardId, NodeId, Option<Epoch>)>;

pub(super) fn route_shard_in(
  router: &ClusterRouter,
  shard: ShardId,
  now_ms: DeadlineMs,
) -> RouteResult<RouteTarget> {
  let topo = router.topo();
  let route_ver = topo.ver();
  let is_routable = |node: NodeId| {
    topo
      .member(node)
      .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
  };

  if let Some((hint_owner, hint_epoch)) = topo.match_shard_hint(shard, now_ms)
    && is_routable(hint_owner)
  {
    return Ok(RouteTarget {
      shard,
      owner: hint_owner,
      route_ver,
      shard_epoch: Some(hint_epoch),
      is_local: hint_owner == router.self_node(),
      source: RouteSource::ShardOverride,
    });
  }

  if let Some((owner, epoch)) = topo.match_shard_override(shard, now_ms) {
    if !is_routable(owner) {
      return Err(RouteErr::NotRoutable(owner));
    }
    return Ok(RouteTarget {
      shard,
      owner,
      route_ver,
      shard_epoch: Some(epoch),
      is_local: owner == router.self_node(),
      source: RouteSource::ShardOverride,
    });
  }

  let ring = router.ring().ok_or(RouteErr::NoActiveNode)?;
  let owner = NodeId(ring.route_shard(memento_hash::ShardId(shard.0)).0);
  if !is_routable(owner) {
    return Err(RouteErr::NotRoutable(owner));
  }
  Ok(RouteTarget {
    shard,
    owner,
    route_ver,
    shard_epoch: None,
    is_local: owner == router.self_node(),
    source: RouteSource::DefaultHash,
  })
}

pub(super) fn scan_targets_in(
  router: &ClusterRouter,
  start: &[u8],
  end: &[u8],
  now_ms: u64,
) -> RouteResult<Vec<RouteTarget>> {
  let now = DeadlineMs(now_ms);
  let topo = router.topo();
  let is_routable = |node: NodeId| {
    topo
      .member(node)
      .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
  };

  // Fast path: `[start, end)` covered by an active prefix override with no differing child prefix inside.
  if !end.is_empty()
    && let Some((cov_prefix, cov_shard, cov_entry)) = topo
      .prefix_override_iter()
      .filter(|(prefix, _, entry)| {
        !entry.is_expired(now) && prefix_covers_range(prefix, start, end)
      })
      .max_by_key(|(prefix, ..)| prefix.len())
  {
    let has_split_child = topo
      .prefix_override_iter()
      .any(|(sub_prefix, sub_shard, sub_entry)| {
        !sub_entry.is_expired(now)
          && sub_prefix.len() > cov_prefix.len()
          && range_overlaps_prefix(start, end, sub_prefix)
          && (sub_shard != cov_shard
            || sub_entry.owner != cov_entry.owner
            || sub_entry.epoch != cov_entry.epoch
            || !is_routable(sub_entry.owner))
      });
    if !has_split_child {
      let target = router.route(start, now)?;
      if target.shard == cov_shard && target.owner == cov_entry.owner {
        return Ok(vec![target]);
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
    let has_split = topo.prefix_override_iter().any(|(prefix, _, entry)| {
      !entry.is_expired(now) && range_overlaps_prefix(start, end, prefix)
    });
    if !has_split {
      return Ok(vec![router.route(start, now)?]);
    }
  }

  let shard_count = router.shard_count();
  let mut targets = Vec::with_capacity(shard_count as usize);
  let mut default_slot: HashMap<ShardId, usize> = HashMap::with_capacity(shard_count as usize);
  let mut seen_targets: RouteKeySet = HashSet::with_capacity(shard_count as usize);
  for sid in 0..shard_count {
    let target = route_shard_in(router, ShardId(u64::from(sid)), now)?;
    if target.shard_epoch.is_none() {
      default_slot.insert(target.shard, targets.len());
    }
    seen_targets.insert((target.shard, target.owner, target.shard_epoch));
    targets.push(target);
  }
  for (prefix, target_shard, entry) in topo.prefix_override_iter() {
    if entry.is_expired(now) || !range_overlaps_prefix(start, end, prefix) {
      continue;
    }
    if !is_routable(entry.owner) {
      return Err(RouteErr::NotRoutable(entry.owner));
    }
    let ov_target = RouteTarget {
      shard: target_shard,
      owner: entry.owner,
      route_ver: topo.ver(),
      shard_epoch: Some(entry.epoch),
      is_local: entry.owner == router.self_node(),
      source: RouteSource::PrefixOverride,
    };
    if let Some(pos) = default_slot.remove(&ov_target.shard) {
      let prev = &targets[pos];
      seen_targets.remove(&(prev.shard, prev.owner, prev.shard_epoch));
      seen_targets.insert((ov_target.shard, ov_target.owner, ov_target.shard_epoch));
      targets[pos] = ov_target;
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

fn range_overlaps_prefix(start: &[u8], end: &[u8], prefix: &[u8]) -> bool {
  if prefix.is_empty() {
    return true;
  }
  if !end.is_empty() && prefix >= end {
    return false;
  }
  if start <= prefix {
    return true;
  }
  start.starts_with(prefix)
}
