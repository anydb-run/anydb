//! Per-core cooperative virtual-time scheduling among authenticated organizations.

use core::{cell::Cell, num::NonZeroU32};
use std::cell::RefCell;

use hio::{
  rt::tuning::{SchedGroup, try_set_group_share},
  time::try_cached_now_ns,
};
use ihash::HashMap;

use crate::OrgId;

/// Default relative scheduling weight of one organization on a contended core.
pub const ORG_WEIGHT_DEFAULT: NonZeroU32 = match NonZeroU32::new(1_000) {
  Some(weight) => weight,
  None => NonZeroU32::MIN,
};

/// Window keeping an organization in the contention set after its last poll.
const ORG_ACTIVE_WINDOW_NS: u64 = 20_000_000;
/// Virtual-time slack before an organization yields to a competing organization.
const ORG_QUANTUM_NS: u64 = 250_000;
/// Longest cooperative pause inserted for one over-share organization.
const ORG_MAX_PAUSE_NS: u64 = 2_000_000;
/// Virtual-time threshold triggering a common-offset rebase.
const ORG_REBASE_NS: u64 = 1_u64 << 50;
/// First hio scheduling group reserved for per-organization foreground work.
const ORG_GROUP_BASE: u8 = 3;
/// Number of hio groups available for per-organization foreground work.
const ORG_GROUP_CNT: usize = 5;

#[derive(Debug, Clone, Copy)]
struct OrgEntry {
  weight: u32,
  vruntime: u64,
  last_active_ns: u64,
}

/// Per-core virtual-time scheduler among authenticated organizations.
///
/// CPU time is charged per organization instead of per connection or statement,
/// so adding users, databases or connections inside one organization cannot
/// raise its share against another organization. A lone active organization is
/// never throttled; only competing organizations pay relative weight.
#[derive(Debug, Default)]
pub struct OrgScheduler {
  entry: HashMap<OrgId, OrgEntry>,
}

impl OrgScheduler {
  /// Creates an empty scheduler with default equal weights.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Current relative weight of `org`, defaulting to equal weight.
  #[must_use]
  pub fn weight(&self, org: OrgId) -> NonZeroU32 {
    self
      .entry
      .get(&org)
      .and_then(|entry| NonZeroU32::new(entry.weight))
      .unwrap_or(ORG_WEIGHT_DEFAULT)
  }

  /// Updates the relative weight of `org` without touching accumulated usage.
  pub fn set_weight(&mut self, org: OrgId, weight: NonZeroU32) {
    let entry = self.entry.entry(org).or_insert(OrgEntry {
      weight: weight.get(),
      vruntime: 0,
      last_active_ns: 0,
    });
    entry.weight = weight.get();
  }

  #[inline]
  fn active_at(entry: &OrgEntry, now_ns: u64) -> bool {
    now_ns.saturating_sub(entry.last_active_ns) <= ORG_ACTIVE_WINDOW_NS
  }

  /// Whether `org` consumed CPU within the contention window.
  #[must_use]
  pub fn is_active(&self, org: OrgId, now_ns: u64) -> bool {
    self
      .entry
      .get(&org)
      .is_some_and(|entry| Self::active_at(entry, now_ns))
  }

  fn min_active(&self, now_ns: u64, skip: Option<OrgId>) -> Option<u64> {
    self
      .entry
      .iter()
      .filter(|(org, entry)| Some(**org) != skip && Self::active_at(entry, now_ns))
      .map(|(_, entry)| entry.vruntime)
      .min()
  }

  /// Marks `org` runnable and normalizes a returning organization.
  pub fn begin(&mut self, org: OrgId, now_ns: u64) {
    let was_active = self.is_active(org, now_ns);
    if was_active {
      if let Some(entry) = self.entry.get_mut(&org) {
        entry.last_active_ns = now_ns;
      }
      return;
    }
    let floor = self.min_active(now_ns, Some(org)).unwrap_or(0);
    let entry = self.entry.entry(org).or_insert(OrgEntry {
      weight: ORG_WEIGHT_DEFAULT.get(),
      vruntime: floor,
      last_active_ns: now_ns,
    });
    entry.vruntime = floor;
    entry.last_active_ns = now_ns;
  }

  /// Charges actual CPU nanoseconds consumed by `org`.
  pub fn charge(&mut self, org: OrgId, used_ns: u64, now_ns: u64) {
    self.begin(org, now_ns);
    let contended = self.min_active(now_ns, Some(org)).is_some();
    let Some(entry) = self.entry.get_mut(&org) else {
      return;
    };
    if !contended {
      // Without contention a lone organization may use all idle CPU.
      entry.vruntime = 0;
      return;
    }
    let scaled = u128::from(used_ns).saturating_mul(u128::from(ORG_WEIGHT_DEFAULT.get()))
      / u128::from(entry.weight);
    entry.vruntime = entry
      .vruntime
      .saturating_add(u64::try_from(scaled).unwrap_or(u64::MAX));
    let Some(min) = self.min_active(now_ns, None) else {
      return;
    };
    if min <= ORG_REBASE_NS {
      return;
    }
    for entry in self.entry.values_mut() {
      if Self::active_at(entry, now_ns) {
        entry.vruntime = entry.vruntime.saturating_sub(min);
      }
    }
  }

  /// Returns how long `org` should pause so competing organizations can catch up.
  ///
  /// Zero means the organization may run immediately, including when it is the
  /// only active organization on the core.
  #[must_use]
  pub fn pause_ns(&self, org: OrgId, now_ns: u64) -> u64 {
    let Some(entry) = self
      .entry
      .get(&org)
      .filter(|entry| Self::active_at(entry, now_ns))
    else {
      return 0;
    };
    let Some(min) = self.min_active(now_ns, Some(org)) else {
      return 0;
    };
    if entry.vruntime <= min.saturating_add(ORG_QUANTUM_NS) {
      return 0;
    }
    let excess = entry.vruntime - min;
    let delay = u128::from(excess).saturating_mul(u128::from(entry.weight))
      / u128::from(ORG_WEIGHT_DEFAULT.get());
    let delay = u64::try_from(delay).unwrap_or(u64::MAX);
    delay.clamp(1, ORG_MAX_PAUSE_NS)
  }
}

#[derive(Default)]
struct OrgGroupMap {
  slot_li: [Option<OrgId>; ORG_GROUP_CNT],
}

impl OrgGroupMap {
  fn group_of(&self, org: OrgId) -> Option<SchedGroup> {
    let slot = self.slot_li.iter().position(|owner| *owner == Some(org))?;
    SchedGroup::from_raw(ORG_GROUP_BASE + u8::try_from(slot).ok()?)
  }
}

thread_local! {
  static ORG_SCHED: RefCell<OrgScheduler> = RefCell::new(OrgScheduler::new());
  static ORG_GROUP: RefCell<OrgGroupMap> = RefCell::new(OrgGroupMap::default());
  static RESOLVED_ORG: Cell<Option<OrgId>> = const { Cell::new(None) };
  static CURRENT_ORG: Cell<Option<OrgId>> = const { Cell::new(None) };
}

fn org_now_ns() -> Option<u64> {
  try_cached_now_ns()
}

/// Updates the relative scheduling weight of one authenticated organization.
pub fn org_set_weight(org: OrgId, weight: NonZeroU32) {
  ORG_SCHED.with(|sched| sched.borrow_mut().set_weight(org, weight));
  let group = ORG_GROUP.with(|groups| groups.borrow().group_of(org));
  if let Some(group) = group {
    let _ = try_set_group_share(group, weight);
  }
}

/// Current relative scheduling weight of `org` on this core.
#[must_use]
pub fn org_weight(org: OrgId) -> NonZeroU32 {
  ORG_SCHED.with(|sched| sched.borrow().weight(org))
}

/// Publishes the authenticated organization resolved by [`super::GroupPolicy::resolve`]
/// so the next meter on this task captures it without changing engine call sites.
pub fn register_resolved_org(org: OrgId) {
  RESOLVED_ORG.set(Some(org));
}

pub(super) fn take_resolved_org() -> Option<OrgId> {
  RESOLVED_ORG.take()
}

/// Organization executing the current metered poll, if any.
#[must_use]
pub fn current_org() -> Option<OrgId> {
  CURRENT_ORG.get()
}

/// hio scheduling group assigned to `org` for foreground work.
///
/// Up to [`ORG_GROUP_CNT`] active organizations get distinct WFQ groups so
/// many connections from one organization cannot crowd another's RPC tasks.
/// Excess organizations fall back to the shared foreground group while the
/// cooperative virtual-time scheduler still bounds their overall CPU share.
#[must_use]
pub fn org_sched_group(org: OrgId) -> Option<SchedGroup> {
  if org.get() == 0 {
    return None;
  }
  let now_ns = org_now_ns()?;
  let weight = org_weight(org);
  let (group, assigned) = ORG_GROUP.with(|groups| {
    let mut groups = groups.borrow_mut();
    if let Some(group) = groups.group_of(org) {
      return Some((group, false));
    }
    let slot = groups
      .slot_li
      .iter()
      .position(Option::is_none)
      .or_else(|| {
        groups.slot_li.iter().position(|owner| {
          owner
            .is_some_and(|owner| !ORG_SCHED.with(|sched| sched.borrow().is_active(owner, now_ns)))
        })
      })?;
    groups.slot_li[slot] = Some(org);
    let group = SchedGroup::from_raw(ORG_GROUP_BASE + u8::try_from(slot).ok()?)?;
    Some((group, true))
  })?;
  if assigned {
    let _ = try_set_group_share(group, weight);
  }
  Some(group)
}

/// Marks `org` active and returns the cooperative pause needed before polling.
pub fn org_pause(org: OrgId) -> u64 {
  let Some(now_ns) = org_now_ns() else {
    return 0;
  };
  ORG_SCHED.with(|sched| {
    let mut sched = sched.borrow_mut();
    sched.begin(org, now_ns);
    sched.pause_ns(org, now_ns)
  })
}

/// Charges actual thread CPU nanoseconds consumed by `org`.
pub fn org_charge(org: OrgId, used_ns: u64) {
  if let Some(now_ns) = org_now_ns() {
    ORG_SCHED.with(|sched| sched.borrow_mut().charge(org, used_ns, now_ns));
  }
}

pub(super) struct CurrentOrgScope(Option<OrgId>);

impl CurrentOrgScope {
  #[inline]
  pub(super) fn enter(org: Option<OrgId>) -> Self {
    Self(CURRENT_ORG.replace(org))
  }
}

impl Drop for CurrentOrgScope {
  #[inline]
  fn drop(&mut self) {
    CURRENT_ORG.set(self.0);
  }
}
