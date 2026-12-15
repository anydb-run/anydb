//! Measure cooperative work with the group selected at request entry.

use anydb_base::{
  Result, RoleId, TenantId,
  cpu::{CpuMeter, GroupPolicy, checkpoint},
};
use hio::MockRuntime;

async fn request(
  policy: &GroupPolicy,
  tenant: TenantId,
  login: RoleId,
  cpu_ns: &mut u64,
) -> Result<()> {
  let mut meter = CpuMeter::new(policy.limit(tenant, login));
  let outcome = meter.track(async { checkpoint() }).await;
  // Record usage before propagating errors, including timeouts.
  *cpu_ns = cpu_ns.saturating_add(meter.used_ns());
  outcome?
}

fn main() -> Result<()> {
  let policy = GroupPolicy::default();
  policy.enable();
  let mut cpu_ns = 0;
  MockRuntime::new()?.block_on(request(
    &policy,
    TenantId::new(7),
    RoleId::new(11),
    &mut cpu_ns,
  ))
}
