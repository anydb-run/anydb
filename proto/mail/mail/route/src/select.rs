//! Source address selection with weights, IPv6 warm-up ramp, PTR fallback,
//! and outcome-driven cooldown/retirement feedback.

use core::{cell::RefCell, cmp::Reverse};

use anydb_mail_core::{
  HEALTH_ONLINE, HostHealthRecord, HostIpRecord, IpPoolMemberRecord, MailDomainRecord, MailPlane,
  V6_ACTIVE, V6_RETIRED, V6LeaseRecord,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use v6pool::Prefix64;

use crate::{
  bounce::{BounceVerdict, should_cooldown_v6, should_retire_v6},
  error::{Error, Result},
  lease::{ensure_v6_lease, lease_retire, lease_soft_fail},
};

type V4Candidate = (u64, [u8; 4], i64);

const MS_PER_DAY: u64 = 86_400_000;
/// Default IPv6 soft-fail / rate-limit cooldown duration (10 minutes).
pub const DEFAULT_V6_COOLDOWN_MS: u64 = 600_000;

/// Source address selected for one outbound delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceChoice {
  /// Local preferred host IPv6 address.
  LocalV6 {
    /// Selected host identifier.
    host_id: u64,
    /// Full IPv6 address.
    ipv6: [u8; 16],
  },
  /// Healthy peer host IPv6 address.
  PeerV6 {
    /// Selected host identifier.
    host_id: u64,
    /// Full IPv6 address.
    ipv6: [u8; 16],
  },
  /// Public IPv4 fallback from the domain pool.
  Ipv4 {
    /// Selected host identifier.
    host_id: u64,
    /// Pool identifier.
    pool_id: u64,
    /// Selected IPv4 address.
    ipv4: [u8; 4],
  },
  /// No healthy source address is currently available.
  Unavailable,
}

/// Source selection request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceReq {
  /// Domain owning tenant shard.
  pub tenant_id: TenantId,
  /// Global root shard for node and pool tables.
  pub root: TenantId,
  /// Mail domain identifier.
  pub domain_id: u64,
  /// Preferred host identifier.
  pub preferred_host_id: Option<u64>,
  /// Whether the target MX only accepts IPv4.
  pub target_only_v4: bool,
  /// Current timestamp.
  pub now_ms: u64,
}

/// Outcome signaled after dialing or delivering via one [`SourceChoice`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceOutcome {
  /// Delivery or handshake succeeded.
  Success,
  /// Transient network or remote soft failure; enters temporary IPv6 cooldown.
  SoftFail {
    /// Cooldown duration in milliseconds (`0` uses [`DEFAULT_V6_COOLDOWN_MS`]).
    cooldown_ms: u64,
  },
  /// Permanent IPv6 / rDNS / reputation block; retires lease and forces failover.
  HardFail,
  /// Structured outcome derived from [`BounceVerdict`].
  FromBounce(BounceVerdict),
}

/// Lease transition action taken by [`report_source_outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceOutcomeAction {
  /// No lease downgrade needed.
  Kept,
  /// IPv6 lease moved to `V6_COOLDOWN`.
  EnteredCooldown,
  /// IPv6 lease moved to `V6_RETIRED`.
  Retired,
}

/// Returns the daily IPv6 warm-up send cap for a host/prefix active for `days_active` full days.
///
/// Follows the gradual ramp schedule:
/// day 0: 100, day 1: 250, day 2: 600, day 3: 1500, day 4: 4000, day 5: 10000, day 6+: unlimited.
#[must_use]
pub const fn warmup_daily_cap(days_active: u64) -> u64 {
  match days_active {
    0 => 100,
    1 => 250,
    2 => 600,
    3 => 1_500,
    4 => 4_000,
    5 => 10_000,
    _ => u64::MAX,
  }
}

#[derive(Debug, Clone, Copy)]
struct HostWarmupState {
  host_id: u64,
  warmup_started_ms: u64,
  day_index: u64,
  sent_today: u64,
}

#[derive(Debug, Clone, Copy)]
struct WeightCursor {
  key_hi: u64,
  key_lo: u64,
  current_weight: i64,
}

struct SourceTopology {
  domain: MailDomainRecord,
  health_li: Vec<HostHealthRecord>,
  host_ip_li: Vec<HostIpRecord>,
  pool_member_li: Vec<IpPoolMemberRecord>,
}

async fn fetch_topology<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &SourceReq,
) -> Result<SourceTopology> {
  let Some(domain) = plane.get_domain(req.tenant_id, req.domain_id).await? else {
    return Err(Error::NotFound);
  };
  let health_li = plane.list_host_health(req.root).await?;
  let host_ip_li = plane.list_host_ips(req.root).await?;
  let pool_member_li = plane.list_pool_members(req.root, None).await?;
  Ok(SourceTopology {
    domain,
    health_li,
    host_ip_li,
    pool_member_li,
  })
}

async fn ensure_v6_leases<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &SourceReq,
  eligible: &[(u64, [u8; 8])],
) -> Result<Vec<(u64, u16, [u8; 16])>> {
  let mut active_leases = Vec::new();
  for &(host_id, prefix) in eligible {
    let lease = ensure_v6_lease(
      plane,
      req.tenant_id,
      req.domain_id,
      host_id,
      Prefix64::from_octets(prefix),
      req.now_ms,
    )
    .await?;
    if lease.state == V6_ACTIVE
      && let Some(ipv6) = lease.ipv6_addr_arr()
    {
      active_leases.push((host_id, lease.state as u16, ipv6));
    }
  }
  Ok(active_leases)
}

/// Per-core source selector tracking smooth weighted round-robin and IPv6 warm-up caps.
#[derive(Debug, Clone, Default)]
pub struct SourceRouter {
  warmup_li: Vec<HostWarmupState>,
  wrr_li: Vec<WeightCursor>,
}

impl SourceRouter {
  /// Creates an empty per-core source router.
  #[must_use]
  pub fn new() -> Self {
    Self {
      warmup_li: Vec::new(),
      wrr_li: Vec::new(),
    }
  }

  /// Enables daily warm-up tracking for `host_id` starting at `started_ms`.
  pub fn register_warmup(&mut self, host_id: u64, started_ms: u64) {
    if let Some(slot) = self.warmup_li.iter_mut().find(|s| s.host_id == host_id) {
      slot.warmup_started_ms = started_ms;
      return;
    }
    self.warmup_li.push(HostWarmupState {
      host_id,
      warmup_started_ms: started_ms,
      day_index: started_ms / MS_PER_DAY,
      sent_today: 0,
    });
  }

  fn seed_persisted_warmup(&mut self, host_id: u64, persisted_started_ms: Option<u64>) {
    let Some(started_ms) = persisted_started_ms else {
      return;
    };
    if self.warmup_li.iter().any(|s| s.host_id == host_id) {
      return;
    }
    self.warmup_li.push(HostWarmupState {
      host_id,
      warmup_started_ms: started_ms,
      day_index: started_ms / MS_PER_DAY,
      sent_today: 0,
    });
  }

  /// Returns `true` when `host_id` has remaining warm-up budget on `now_ms`.
  #[must_use]
  pub fn allows_warmup(&self, host_id: u64, now_ms: u64) -> bool {
    let Some(slot) = self.warmup_li.iter().find(|s| s.host_id == host_id) else {
      return true;
    };
    let days_active = now_ms.saturating_sub(slot.warmup_started_ms) / MS_PER_DAY;
    let cap = warmup_daily_cap(days_active);
    let cur_day = now_ms / MS_PER_DAY;
    if cur_day != slot.day_index {
      return cap > 0;
    }
    slot.sent_today < cap
  }

  /// Increments the daily send count for `host_id` when warm-up tracking is registered.
  pub fn record_warmup_send(&mut self, host_id: u64, now_ms: u64) {
    if let Some(slot) = self.warmup_li.iter_mut().find(|s| s.host_id == host_id) {
      let cur_day = now_ms / MS_PER_DAY;
      if cur_day != slot.day_index {
        slot.day_index = cur_day;
        slot.sent_today = 0;
      }
      slot.sent_today = slot.sent_today.saturating_add(1);
    }
  }

  fn prepare_v6_candidates(
    &mut self,
    req: &SourceReq,
    topo: &SourceTopology,
  ) -> Vec<(u64, [u8; 8])> {
    for host in &topo.host_ip_li {
      self.seed_persisted_warmup(host.host_id, host.warmup_started_ms);
    }
    if req.target_only_v4 {
      return Vec::new();
    }
    topo
      .host_ip_li
      .iter()
      .filter_map(|host| {
        if host.weight == 0 || !self.allows_warmup(host.host_id, req.now_ms) {
          return None;
        }
        let health = topo
          .health_li
          .iter()
          .find(|health| health.host_id == host.host_id)?;
        if health.health_state != HEALTH_ONLINE || !health.v6_egress_ok || !health.v6_ptr_ready {
          return None;
        }
        let prefix = host.v6_prefix_arr()?;
        Some((host.host_id, prefix))
      })
      .collect()
  }

  fn finish_select(
    &mut self,
    req: &SourceReq,
    topo: &SourceTopology,
    active_leases: &[(u64, u16, [u8; 16])],
  ) -> SourceChoice {
    for host in &topo.host_ip_li {
      self.seed_persisted_warmup(host.host_id, host.warmup_started_ms);
    }
    for member in &topo.pool_member_li {
      if member.pool_id == topo.domain.ipv4_pool_id && member.family_u8 == 4 {
        self.seed_persisted_warmup(member.host_id, member.warmup_started_ms);
      }
    }

    if !req.target_only_v4 {
      // Re-check warmup caps synchronously so concurrent futures on this core never overshoot.
      let mut eligible_leases: Vec<(u64, u16, [u8; 16])> = Vec::new();
      for &(host_id, _, ipv6) in active_leases {
        if !self.allows_warmup(host_id, req.now_ms) {
          continue;
        }
        let weight = topo
          .host_ip_li
          .iter()
          .find(|h| h.host_id == host_id)
          .map_or(1, |h| h.weight.max(1));
        eligible_leases.push((host_id, weight, ipv6));
      }
      if !eligible_leases.is_empty() {
        if let Some(preferred) = req.preferred_host_id
          && let Some(&(_, _, ipv6)) = eligible_leases.iter().find(|&&(hid, ..)| hid == preferred)
        {
          self.record_warmup_send(preferred, req.now_ms);
          return SourceChoice::LocalV6 {
            host_id: preferred,
            ipv6,
          };
        }
        let items: Vec<(u64, i64)> = eligible_leases
          .iter()
          .map(|&(hid, w, _)| (hid, i64::from(w)))
          .collect();
        let picked_idx = self.pick_smooth_wrr(1, &items);
        let (host_id, _, ipv6) = eligible_leases[picked_idx];
        self.record_warmup_send(host_id, req.now_ms);
        return if req.preferred_host_id == Some(host_id) {
          SourceChoice::LocalV6 { host_id, ipv6 }
        } else {
          SourceChoice::PeerV6 { host_id, ipv6 }
        };
      }
    }

    let mut v4_candidates: Vec<V4Candidate> = topo
      .pool_member_li
      .iter()
      .filter_map(|member| {
        if member.pool_id != topo.domain.ipv4_pool_id
          || !member.enabled
          || member.family_u8 != 4
          || member.weight == 0
          || !is_online(&topo.health_li, member.host_id)
        {
          return None;
        }
        Some((
          member.host_id,
          member.addr_v4_arr()?,
          i64::from(member.weight.max(1)),
        ))
      })
      .collect();
    let v4_warm: Vec<V4Candidate> = v4_candidates
      .iter()
      .copied()
      .filter(|(host_id, ..)| self.allows_warmup(*host_id, req.now_ms))
      .collect();
    if !v4_warm.is_empty() {
      v4_candidates = v4_warm;
    }
    v4_candidates.sort_by_key(|(host_id, ipv4, _)| (*host_id, *ipv4));
    if !v4_candidates.is_empty() {
      let keys: Vec<(u64, i64)> = v4_candidates
        .iter()
        .map(|(host_id, ipv4, w)| ((*host_id << 32) ^ u64::from(u32::from_be_bytes(*ipv4)), *w))
        .collect();
      let idx = self.pick_smooth_wrr(2, &keys);
      let (host_id, ipv4, _) = v4_candidates[idx];
      self.record_warmup_send(host_id, req.now_ms);
      return SourceChoice::Ipv4 {
        host_id,
        pool_id: topo.domain.ipv4_pool_id,
        ipv4,
      };
    }

    pool_ipv4_fallback(
      topo.domain.ipv4_pool_id,
      &topo.pool_member_li,
      &topo.host_ip_li,
      &topo.health_li,
    )
  }

  /// Selects one weighted source without holding any lock or `RefMut` across `.await`.
  pub async fn select_source_shared<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    router: &RefCell<Self>,
    plane: &MailPlane<S, O>,
    req: &SourceReq,
  ) -> Result<SourceChoice> {
    let topo = fetch_topology(plane, req).await?;
    let candidates = router.borrow_mut().prepare_v6_candidates(req, &topo);
    let active_leases = ensure_v6_leases(plane, req, &candidates).await?;
    Ok(
      router
        .borrow_mut()
        .finish_select(req, &topo, &active_leases),
    )
  }

  /// Selects one weighted source respecting warm-up daily caps and `preferred_host_id`.
  pub async fn select_source<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    req: &SourceReq,
  ) -> Result<SourceChoice> {
    let topo = fetch_topology(plane, req).await?;
    let candidates = self.prepare_v6_candidates(req, &topo);
    let active_leases = ensure_v6_leases(plane, req, &candidates).await?;
    Ok(self.finish_select(req, &topo, &active_leases))
  }

  /// Records delivery outcome for `choice`, driving IPv6 cooldown/retirement and failover state.
  pub async fn report_outcome<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    req: &SourceReq,
    choice: &SourceChoice,
    outcome: SourceOutcome,
  ) -> Result<SourceOutcomeAction> {
    report_source_outcome(
      plane,
      req.tenant_id,
      req.domain_id,
      choice,
      outcome,
      req.now_ms,
    )
    .await
  }

  fn pick_smooth_wrr(&mut self, namespace: u64, items: &[(u64, i64)]) -> usize {
    let total_weight: i64 = items.iter().map(|(_, w)| *w).sum();
    let mut best_idx = 0;
    let mut best_weight = i64::MIN;
    for (idx, &(key_lo, weight)) in items.iter().enumerate() {
      let pos = if let Some(pos) = self
        .wrr_li
        .iter()
        .position(|entry| entry.key_hi == namespace && entry.key_lo == key_lo)
      {
        pos
      } else {
        self.wrr_li.push(WeightCursor {
          key_hi: namespace,
          key_lo,
          current_weight: 0,
        });
        self.wrr_li.len() - 1
      };
      self.wrr_li[pos].current_weight = self.wrr_li[pos].current_weight.saturating_add(weight);
      let cw = self.wrr_li[pos].current_weight;
      if cw > best_weight {
        best_weight = cw;
        best_idx = idx;
      }
    }
    let chosen_key = items[best_idx].0;
    if let Some(entry) = self
      .wrr_li
      .iter_mut()
      .find(|entry| entry.key_hi == namespace && entry.key_lo == chosen_key)
    {
      entry.current_weight = entry.current_weight.saturating_sub(total_weight);
    }
    best_idx
  }
}

fn is_online(health_li: &[HostHealthRecord], host_id: u64) -> bool {
  health_li
    .iter()
    .find(|health| health.host_id == host_id)
    .is_some_and(|health| health.health_state == HEALTH_ONLINE)
}

fn pool_ipv4_fallback(
  domain_pool_id: u64,
  pool_member_li: &[IpPoolMemberRecord],
  host_ip_li: &[HostIpRecord],
  health_li: &[HostHealthRecord],
) -> SourceChoice {
  let mut member_li: Vec<(&IpPoolMemberRecord, [u8; 4])> = pool_member_li
    .iter()
    .filter_map(|member| {
      if member.pool_id == domain_pool_id && member.enabled && member.family_u8 == 4 {
        Some((member, member.addr_v4_arr()?))
      } else {
        None
      }
    })
    .collect();
  member_li.sort_by_key(|(member, ipv4)| (Reverse(member.weight), member.host_id, *ipv4));
  for (member, ipv4) in member_li {
    if member.weight == 0 || !is_online(health_li, member.host_id) {
      continue;
    }
    return SourceChoice::Ipv4 {
      host_id: member.host_id,
      pool_id: domain_pool_id,
      ipv4,
    };
  }
  let mut host_li: Vec<&HostIpRecord> = host_ip_li
    .iter()
    .filter(|host| {
      host.weight > 0 && is_online(health_li, host.host_id) && !host.ipv4_li().is_empty()
    })
    .collect();
  host_li.sort_by_key(|host| (Reverse(host.weight), host.host_id));
  if let Some(host) = host_li.first().copied()
    && let Some(ipv4) = host.ipv4_li().first().copied()
  {
    return SourceChoice::Ipv4 {
      host_id: host.host_id,
      pool_id: domain_pool_id,
      ipv4,
    };
  }
  SourceChoice::Unavailable
}

/// Applies one dial/SMTP delivery outcome to the underlying IPv6 lease (`Active -> Cooldown -> Retired`).
pub async fn report_source_outcome<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  choice: &SourceChoice,
  outcome: SourceOutcome,
  now_ms: u64,
) -> Result<SourceOutcomeAction> {
  let host_id = match choice {
    SourceChoice::LocalV6 { host_id, .. } | SourceChoice::PeerV6 { host_id, .. } => *host_id,
    SourceChoice::Ipv4 { .. } | SourceChoice::Unavailable => {
      return Ok(SourceOutcomeAction::Kept);
    }
  };
  match outcome {
    SourceOutcome::Success => Ok(SourceOutcomeAction::Kept),
    SourceOutcome::SoftFail { cooldown_ms } => {
      let span = if cooldown_ms == 0 {
        DEFAULT_V6_COOLDOWN_MS
      } else {
        cooldown_ms
      };
      lease_soft_fail(plane, tenant_id, domain_id, host_id, span, now_ms).await?;
      Ok(SourceOutcomeAction::EnteredCooldown)
    }
    SourceOutcome::HardFail => {
      lease_retire(plane, tenant_id, domain_id, host_id, now_ms).await?;
      Ok(SourceOutcomeAction::Retired)
    }
    SourceOutcome::FromBounce(verdict) => {
      if should_retire_v6(&verdict) {
        lease_retire(plane, tenant_id, domain_id, host_id, now_ms).await?;
        Ok(SourceOutcomeAction::Retired)
      } else if should_cooldown_v6(&verdict) {
        lease_soft_fail(
          plane,
          tenant_id,
          domain_id,
          host_id,
          DEFAULT_V6_COOLDOWN_MS,
          now_ms,
        )
        .await?;
        Ok(SourceOutcomeAction::EnteredCooldown)
      } else {
        Ok(SourceOutcomeAction::Kept)
      }
    }
  }
}

/// Selects one weighted healthy outbound source address for a domain and target capability.
pub async fn select_source<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &SourceReq,
) -> Result<SourceChoice> {
  let Some(domain) = plane.get_domain(req.tenant_id, req.domain_id).await? else {
    return Err(Error::NotFound);
  };
  let health_li = plane.list_host_health(req.root).await?;
  let host_ip_li = plane.list_host_ips(req.root).await?;
  let pool_member_li = plane.list_pool_members(req.root, None).await?;
  if !req.target_only_v4 {
    let mut candidate_li: Vec<(&HostIpRecord, [u8; 8])> = host_ip_li
      .iter()
      .filter_map(|host| {
        if host.weight == 0 {
          return None;
        }
        let health = health_li
          .iter()
          .find(|health| health.host_id == host.host_id)?;
        if health.health_state != HEALTH_ONLINE || !health.v6_egress_ok || !health.v6_ptr_ready {
          return None;
        }
        let prefix = host.v6_prefix_arr()?;
        Some((host, prefix))
      })
      .collect();
    candidate_li.sort_by_key(|(host, _)| (Reverse(host.weight), host.host_id));
    if let Some(preferred) = req.preferred_host_id
      && let Some(index) = candidate_li
        .iter()
        .position(|(host, _)| host.host_id == preferred)
    {
      let item = candidate_li.remove(index);
      candidate_li.insert(0, item);
    }
    for (host, prefix) in candidate_li {
      let lease = ensure_v6_lease(
        plane,
        req.tenant_id,
        req.domain_id,
        host.host_id,
        Prefix64::from_octets(prefix),
        req.now_ms,
      )
      .await?;
      if lease.state == V6_RETIRED || lease.state != V6_ACTIVE {
        continue;
      }
      let Some(ipv6) = lease.ipv6_addr_arr() else {
        continue;
      };
      if req.preferred_host_id == Some(host.host_id) {
        return Ok(SourceChoice::LocalV6 {
          host_id: host.host_id,
          ipv6,
        });
      }
      return Ok(SourceChoice::PeerV6 {
        host_id: host.host_id,
        ipv6,
      });
    }
  }
  Ok(pool_ipv4_fallback(
    domain.ipv4_pool_id,
    &pool_member_li,
    &host_ip_li,
    &health_li,
  ))
}
