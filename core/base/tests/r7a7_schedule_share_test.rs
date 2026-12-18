//! Organization-level scheduling under CPU contention.

use core::{
  cell::Cell,
  future::Future,
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  OrgId,
  cpu::{CpuClock, CpuMeter, ORG_WEIGHT_DEFAULT, OrgScheduler, checkpoint},
};

fn ready<F: Future>(f: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  match pin!(f).as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => unreachable!(),
  }
}

#[test]
fn r7a7_many_connections_do_not_raise_one_org_share() {
  let mut sched = OrgScheduler::new();
  let a = OrgId::new(7_701);
  let b = OrgId::new(7_702);
  let chunk = 100_000_u64;
  let mut now = 1_000_000_000_u64;
  let mut cpu_a = 0_u64;
  let mut cpu_b = 0_u64;

  for _ in 0..1_000 {
    // Organization A keeps eight connections busy.
    for _ in 0..8 {
      if sched.pause_ns(a, now) == 0 {
        sched.charge(a, chunk, now);
        cpu_a += chunk;
      }
      now += 10_000;
    }
    // Organization B has only one connection.
    if sched.pause_ns(b, now) == 0 {
      sched.charge(b, chunk, now);
      cpu_b += chunk;
    }
    now += 10_000;
  }

  assert!(
    cpu_a > 10_000_000 && cpu_b > 10_000_000,
    "{cpu_a} vs {cpu_b}"
  );
  assert!(
    cpu_a.abs_diff(cpu_b) <= 2_000_000,
    "one org opening extra connections must not raise its share: {cpu_a} vs {cpu_b}"
  );
}

#[test]
fn r7a7_lone_org_uses_idle_cpu_without_pausing() {
  let mut sched = OrgScheduler::new();
  let a = OrgId::new(7_711);
  let b = OrgId::new(7_712);
  let mut now = 5_000_000_000_u64;
  for _ in 0..100 {
    assert_eq!(sched.pause_ns(a, now), 0);
    sched.charge(a, 1_000_000, now);
    now += 1_000_000;
  }
  assert_eq!(sched.pause_ns(a, now), 0);
  // When a competitor arrives, both start from the same fair baseline.
  sched.begin(b, now);
  assert_eq!(sched.pause_ns(a, now), 0);
  sched.charge(b, 1_000_000, now);
  assert_eq!(
    sched.pause_ns(a, now + 1_000_000),
    0,
    "solo history must not bank a debt against the arriving org"
  );
  sched.charge(a, 2_000_000, now + 1_000_000);
  assert!(
    sched.pause_ns(a, now + 1_000_000) > 0,
    "competition must pause the org that ran ahead"
  );
}

#[test]
fn r7a7_explicit_weight_scales_competing_cpu_share() {
  let mut sched = OrgScheduler::new();
  let a = OrgId::new(7_721);
  let b = OrgId::new(7_722);
  sched.set_weight(a, NonZeroU32::new(2_000).unwrap());
  let chunk = 100_000_u64;
  let mut now = 9_000_000_000_u64;
  let mut cpu_a = 0_u64;
  let mut cpu_b = 0_u64;
  for _ in 0..2_000 {
    for (org, cpu) in [(a, &mut cpu_a), (b, &mut cpu_b)] {
      if sched.pause_ns(org, now) == 0 {
        sched.charge(org, chunk, now);
        *cpu += chunk;
      }
      now += 20_000;
    }
  }
  let ratio = cpu_a as f64 / cpu_b as f64;
  assert!(
    (1.7..=2.3).contains(&ratio),
    "ratio {ratio} ({cpu_a} vs {cpu_b})"
  );
  assert_eq!(sched.weight(a), NonZeroU32::new(2_000).unwrap());
  assert_eq!(sched.weight(b), ORG_WEIGHT_DEFAULT);
}

thread_local! {
  static NOW: Cell<u64> = const { Cell::new(0) };
}

struct StepClock;

impl CpuClock for StepClock {
  fn thread_ns() -> anydb_base::Result<u64> {
    Ok(NOW.get())
  }
}

#[test]
fn r7a7_weight_change_keeps_billing_and_group_limit() {
  let org = OrgId::new(7_731);
  let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1)).with_org(org);
  let mut child = meter.child();
  NOW.set(0);
  let result = ready(child.run(async {
    NOW.set(400_000);
    checkpoint().unwrap();
    NOW.set(1_200_000);
    checkpoint()
  }));
  assert!(matches!(result, Err(anydb_base::Error::CpuLimit)));
  assert_eq!(child.used_ns(), 1_200_000);
  assert_eq!(meter.used_ns(), 0, "parent owns only its own segment");
  let weight = NonZeroU32::new(5_000).unwrap();
  anydb_base::cpu::org_set_weight(org, weight);
  assert_eq!(anydb_base::cpu::org_weight(org), weight);
  let mut fresh = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1)).with_org(org);
  NOW.set(0);
  let result = ready(fresh.run(async {
    NOW.set(300_000);
    checkpoint()
  }));
  assert!(result.is_ok());
  assert_eq!(fresh.used_ns(), 300_000);
  assert!(fresh.check().is_ok());
}
