//! Static forwarding-cycle detection (`EM1_11` Layer 2) for mail route rule writes.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use ihash::{HashSet, HashSetExt};
use smtp_codec::split_mailbox_norm;
pub use smtp_codec::{MAX_ROUTE_CYCLE_DEPTH, route_matches};

use crate::{ACTION_FORWARD, Error, MailPlane, Result, RouteRuleReq};

/// Checks whether adding an `ACTION_FORWARD` rule targeting `target_norm` creates a
/// direct self-loop, a multi-hop cycle across managed domains, or a forwarding chain
/// deeper than [`MAX_ROUTE_CYCLE_DEPTH`].
pub(crate) async fn check_route_cycle_dfs<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &RouteRuleReq<'_>,
  target_norm: &str,
) -> Result<()> {
  let Some(src_dom) = plane.get_domain(req.tenant_id, req.domain_id).await? else {
    return Ok(());
  };
  let Some((target_local, target_domain)) = split_mailbox_norm(target_norm) else {
    return Err(Error::InvalidArgument("invalid forward target address"));
  };
  let src_pattern = req.match_pattern.trim().to_ascii_lowercase();

  // Direct self-loop: `a@dom -> a@dom`, `a@dom -> a+tag@dom`, or `*@dom -> anything@dom`.
  if target_domain == src_dom.domain_norm
    && route_matches(req.match_kind, &src_pattern, &target_local)
  {
    return Err(Error::LoopDepthExceeded);
  }

  // Iterative DFS over managed forwarding rules up to `MAX_ROUTE_CYCLE_DEPTH`.
  let mut stack: Vec<(String, String, usize)> = vec![(target_local, target_domain, 1)];
  let mut visited_nodes: HashSet<(u64, String)> = HashSet::new();

  while let Some((cur_local, cur_domain, depth)) = stack.pop() {
    if depth > MAX_ROUTE_CYCLE_DEPTH {
      return Err(Error::LoopDepthExceeded);
    }
    let resolved = match plane.find_domain_global(&cur_domain).await? {
      Some(hit) => Some(hit),
      None => plane
        .domain_by_name(req.tenant_id, &cur_domain)
        .await?
        .map(|dom| (req.tenant_id, dom.domain_id)),
    };
    let Some((next_tid, next_dom_id)) = resolved else {
      continue;
    };
    if next_dom_id == req.domain_id && route_matches(req.match_kind, &src_pattern, &cur_local) {
      return Err(Error::LoopDepthExceeded);
    }
    if !visited_nodes.insert((next_dom_id, cur_local.clone())) {
      return Err(Error::LoopDepthExceeded);
    }

    let rules = plane.route_rules_of(next_tid, next_dom_id).await?;
    for rule in rules {
      if !rule.enabled || !route_matches(rule.match_kind, &rule.match_pattern, &cur_local) {
        continue;
      }
      if rule.action == ACTION_FORWARD
        && let Some((next_local, next_domain)) = split_mailbox_norm(&rule.action_target)
      {
        let next_depth = depth.saturating_add(1);
        if next_depth > MAX_ROUTE_CYCLE_DEPTH {
          return Err(Error::LoopDepthExceeded);
        }
        if next_domain == src_dom.domain_norm
          && route_matches(req.match_kind, &src_pattern, &next_local)
        {
          return Err(Error::LoopDepthExceeded);
        }
        stack.push((next_local, next_domain, next_depth));
      }
      // Route evaluation stops on the first matching enabled rule.
      break;
    }
  }
  Ok(())
}
