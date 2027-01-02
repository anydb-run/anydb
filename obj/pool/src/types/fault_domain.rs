//! Failure-domain placement planning and durability budget verification for EC pools.

use ec_stripe::EcProfile;
use ihash::{HashMap, HashMapExt};

use super::PoolState;
use crate::{
  catalog::DriveLocator,
  cluster::ClusterState,
  error::{PoolErr, PoolResult},
};

/// Extracts the failure domain from an endpoint of the form `<domain>#<rest>`.
pub(crate) fn drive_fault_domain(endpoint: &str) -> &str {
  match endpoint.split_once('#') {
    Some((domain, _)) if !domain.is_empty() && domain != "vol" => domain,
    _ => endpoint,
  }
}

/// Resolves the failure domain preferring structured [`DriveLocator::node_id`] when non-empty.
pub(crate) fn resolve_drive_fault_domain<'a>(
  endpoint: &'a str,
  locator: Option<&'a DriveLocator>,
) -> &'a str {
  if let Some(loc) = locator
    && !loc.node_id.is_empty()
  {
    return loc.node_id.as_ref();
  }
  drive_fault_domain(endpoint)
}

fn domain_slot_counts<D: AsRef<str>>(domains: &[D], slots: &[usize]) -> Vec<usize> {
  let mut slot_domain: HashMap<usize, &str> = HashMap::with_capacity(slots.len());
  for &slot in slots {
    if let Some(domain) = domains.get(slot) {
      slot_domain.insert(slot, domain.as_ref());
    }
  }
  let mut counts: HashMap<&str, usize> = HashMap::with_capacity(domains.len());
  for domain in slot_domain.values() {
    *counts.entry(*domain).or_default() += 1;
  }
  counts.into_values().collect()
}

/// Returns surviving confirmed shards after losing the `lose_domains` largest domains.
pub(crate) fn worst_case_surviving_shards<D: AsRef<str>>(
  domains: &[D],
  confirmed_slots: &[usize],
  lose_domains: usize,
) -> usize {
  let mut counts = domain_slot_counts(domains, confirmed_slots);
  let total: usize = counts.iter().sum();
  if lose_domains == 0 {
    return total;
  }
  counts.sort_unstable_by(|a, b| b.cmp(a));
  total.saturating_sub(counts.iter().take(lose_domains).sum::<usize>())
}

/// Returns how many largest domains can be lost while keeping `min_readable` shards.
pub(crate) fn max_survivable_domain_losses<D: AsRef<str>>(
  domains: &[D],
  confirmed_slots: &[usize],
  min_readable: usize,
) -> u8 {
  if confirmed_slots.len() < min_readable {
    return 0;
  }
  let mut counts = domain_slot_counts(domains, confirmed_slots);
  counts.sort_unstable_by(|a, b| b.cmp(a));
  let mut remaining: usize = counts.iter().sum();
  let mut dropped = 0_usize;
  for count in counts {
    if remaining.saturating_sub(count) < min_readable {
      break;
    }
    remaining -= count;
    dropped += 1;
  }
  if remaining < min_readable {
    0
  } else {
    u8::try_from(dropped).unwrap_or(u8::MAX)
  }
}

/// Planned synchronous write quorum plus the placement domains used to verify it.
#[derive(Debug, Clone)]
pub(crate) struct WriteDurabilityPlan {
  pub(crate) needed: usize,
  pub(crate) fault_budget: u8,
  pub(crate) meta_fault_tolerance: Option<u8>,
  pub(crate) domain_li: Vec<Box<str>>,
}

fn balanced_subset_survives<D: AsRef<str>>(domains: &[D], n: usize, lose: usize, k: usize) -> bool {
  let all_slots: Vec<usize> = (0..domains.len()).collect();
  let mut cap = domain_slot_counts(domains, &all_slots);
  cap.sort_unstable_by(|a, b| b.cmp(a));
  let mut selected = vec![0_usize; cap.len()];
  let mut remaining = n;
  while remaining > 0 {
    let before = remaining;
    for (sel, &cap_cnt) in selected.iter_mut().zip(&cap) {
      if remaining == 0 {
        break;
      }
      if *sel < cap_cnt {
        *sel += 1;
        remaining -= 1;
      }
    }
    if remaining == before {
      break;
    }
  }
  selected.sort_unstable_by(|a, b| b.cmp(a));
  n.saturating_sub(selected.iter().take(lose).sum::<usize>()) >= k
}

/// Validates static placement and computes the minimum durable shard count for `budget`.
pub(crate) fn plan_fault_domain_write<D: AsRef<str>>(
  profile: EcProfile,
  domains: &[D],
  budget: u8,
  meta_fault_tolerance: Option<u8>,
) -> PoolResult<usize> {
  if meta_fault_tolerance.is_some_and(|mf| mf < budget) {
    return Err(PoolErr::InvalidProfile(
      format!("meta_fault_tolerance below fault_domain_budget {budget}").into(),
    ));
  }
  if profile.parity_cnt == 0 {
    if budget > 0 {
      return Err(PoolErr::InvalidProfile(
        "fault_domain_budget > 0 requires parity_cnt > 0".into(),
      ));
    }
    return Ok(1);
  }
  let k = usize::from(profile.data_cnt);
  let m = usize::from(profile.parity_cnt);
  let total = k + m;
  if domains.len() != total {
    return Err(PoolErr::DriveCountMismatch {
      expected: total,
      actual: domains.len(),
    });
  }
  let budget_usize = usize::from(budget);
  if budget_usize > m {
    return Err(PoolErr::InvalidProfile(
      format!("fault_domain_budget {budget} exceeds parity_cnt {m}").into(),
    ));
  }
  let full_slots: Vec<usize> = (0..total).collect();
  if worst_case_surviving_shards(domains, &full_slots, budget_usize) < k {
    return Err(PoolErr::InvalidProfile(
      format!("placement cannot survive {budget} fault-domain losses").into(),
    ));
  }
  let base_quorum = k + usize::from(k == m);
  if budget == 0 {
    return Ok(base_quorum);
  }
  (base_quorum..=total)
    .find(|&n| balanced_subset_survives(domains, n, budget_usize, k))
    .ok_or_else(|| {
      PoolErr::InvalidProfile(
        format!("no shard count survives {budget} fault-domain losses").into(),
      )
    })
}

/// Verifies that confirmed slots satisfy the configured budget and reports achieved margin.
pub(crate) fn verify_confirmed_fault_domain_budget<D: AsRef<str>>(
  profile: EcProfile,
  domains: &[D],
  confirmed_slots: &[usize],
  budget: u8,
  meta_fault_tolerance: Option<u8>,
) -> PoolResult<u8> {
  if meta_fault_tolerance.is_some_and(|mf| mf < budget) {
    return Err(PoolErr::InvalidProfile(
      format!("meta_fault_tolerance below fault_domain_budget {budget}").into(),
    ));
  }
  let k = usize::from(profile.data_cnt);
  let base_quorum =
    k + usize::from(profile.parity_cnt > 0 && profile.data_cnt == profile.parity_cnt);
  if confirmed_slots.len() < base_quorum {
    return Err(PoolErr::WriteQuorumFailed {
      needed: base_quorum,
      succeeded: confirmed_slots.len(),
    });
  }
  if profile.parity_cnt == 0 {
    if budget > 0 {
      return Err(PoolErr::InvalidProfile(
        "fault_domain_budget > 0 requires parity_cnt > 0".into(),
      ));
    }
    return Ok(0);
  }
  if worst_case_surviving_shards(domains, confirmed_slots, usize::from(budget)) < k {
    return Err(PoolErr::WriteQuorumFailed {
      needed: base_quorum + usize::from(budget),
      succeeded: confirmed_slots.len(),
    });
  }
  let achieved = max_survivable_domain_losses(domains, confirmed_slots, k);
  Ok(meta_fault_tolerance.map_or(achieved, |mf| achieved.min(mf)))
}

/// Validates active pool placement and returns the minimum achievable fault tolerance.
pub(crate) fn validate_cluster_fault_domain<B, M>(st: &ClusterState<B, M>) -> PoolResult<u8> {
  let (budget, meta_ft) = (st.cfg.fault_domain_budget, st.cfg.meta_fault_tolerance);
  let mut min_achieved: Option<u8> = None;
  let mut any_active = false;
  for pool in st
    .pool_li
    .iter()
    .filter(|pool| pool.state == PoolState::Active)
  {
    any_active = true;
    let profile = pool.codec.profile();
    for set in &pool.set_li {
      let domains: Vec<&str> = set
        .drive_li
        .iter()
        .map(|d| {
          resolve_drive_fault_domain(d.endpoint.as_ref(), st.locator_map.get(d.endpoint.as_ref()))
        })
        .collect();
      plan_fault_domain_write(profile, &domains, budget, meta_ft)?;
      let achieved = if profile.parity_cnt == 0 {
        0
      } else {
        let slots: Vec<usize> = (0..domains.len()).collect();
        max_survivable_domain_losses(&domains, &slots, usize::from(profile.data_cnt))
      };
      let capped = meta_ft.map_or(achieved, |mf| achieved.min(mf));
      min_achieved = Some(min_achieved.map_or(capped, |cur| cur.min(capped)));
    }
  }
  if !any_active {
    return Err(PoolErr::NoActivePool);
  }
  Ok(if budget == 0 {
    0
  } else {
    min_achieved.unwrap_or(0)
  })
}
