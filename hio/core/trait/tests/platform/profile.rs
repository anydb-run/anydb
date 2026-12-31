//! Pure derivation checks for the hardware-adaptive tuning profile.
//!
//! Every case builds a synthetic CPU list and environment, so the rules for
//! page size, P/E cores, SMT, ring depth, blocking bound and polling budgets are
//! pinned without touching the host.

use core::num::{NonZeroU64, NonZeroUsize};

use hio_trait::{
  CoreKind, CpuInfo, DriverCfg, DriverCfgError, HardwareProfile, IoResult, NumaId, PollMode,
  ProfileEnv, ProfilePreset, SetupTier, Topology,
};

/// Topology snapshot used to check the probe entry point.
struct TestTopo {
  /// CPUs the process may run on.
  cpu_li: Vec<CpuInfo>,
}

impl Topology for TestTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self { cpu_li: Vec::new() })
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Ok(())
  }

  fn pin_verify(_cpu: u16) -> bool {
    true
  }
}

/// Builds one logical CPU.
fn cpu(id: u16, kind: CoreKind, numa: u16, smt_group: u16) -> CpuInfo {
  CpuInfo {
    id,
    kind,
    numa: NumaId(numa),
    smt_group,
  }
}

/// Builds `cnt` performance CPUs spread over `numa_cnt` nodes without SMT.
fn perf_li(cnt: usize, numa_cnt: u16) -> Vec<CpuInfo> {
  (0..cnt)
    .map(|idx| {
      let id = idx as u16;
      cpu(
        id,
        CoreKind::Perf,
        if numa_cnt == 0 { 0 } else { id % numa_cnt },
        id,
      )
    })
    .collect()
}

#[test]
fn four_core_x86_profile_is_conservative() {
  let profile = HardwareProfile::derive(&perf_li(4, 1), ProfileEnv::new(4096));
  assert_eq!(profile.page_byte, 4096);
  assert_eq!(profile.io_align, 4096);
  assert_eq!(profile.perf_cpu_cnt, 4);
  assert_eq!(profile.eff_cpu_cnt, 0);
  assert_eq!(profile.numa_cnt, 1);
  assert_eq!(profile.allowed_cpu_cnt, 4);
  // clamp(max(1, 4), 1, min(16, 4)) == 4
  assert_eq!(profile.max_blocking_thread.get(), 4);
  assert_eq!(profile.max_blocking_idle_s, 10);
  // 4 cores keep the measured 5-step yield depth.
  assert_eq!(profile.spin_limit, 6);
  assert_eq!(profile.yield_limit, 5);
  // next_pow2(4 * 32) == 128
  assert_eq!(profile.sq_cap, 128);
  assert_eq!(profile.cq_mult, 2);
  assert_eq!(profile.poll_mode, PollMode::Interrupt);
  assert!(!profile.napi);
  assert_eq!(profile.net_busy_poll_us, 0);
  assert_eq!(profile.mesh_core_cnt, 4);
  assert!(profile.numa_local);
}

#[test]
fn six_core_arm_profile_deepens_ring_and_shortens_yield() {
  let profile = HardwareProfile::derive(&perf_li(6, 1), ProfileEnv::new(4096));
  assert_eq!(profile.perf_cpu_cnt, 6);
  assert_eq!(profile.max_blocking_thread.get(), 6);
  // 192 rounds up to 256.
  assert_eq!(profile.sq_cap, 256);
  // The five-yield depth holds through 16 allowed CPUs.
  assert_eq!(profile.yield_limit, 5);
}

#[test]
fn eight_core_x86_profile_matches_ring_formula() {
  let profile = HardwareProfile::derive(&perf_li(8, 2), ProfileEnv::new(4096));
  assert_eq!(profile.numa_cnt, 2);
  assert_eq!(profile.perf_cpu_cnt, 8);
  assert_eq!(profile.max_blocking_thread.get(), 8);
  assert_eq!(profile.sq_cap, 256);
  assert_eq!(profile.yield_limit, 5);
}

#[test]
fn thirty_two_core_profile_caps_blocking_and_waits_longer() {
  let profile = HardwareProfile::derive(&perf_li(32, 2), ProfileEnv::new(4096));
  assert_eq!(profile.allowed_cpu_cnt, 32);
  assert_eq!(profile.max_blocking_thread.get(), 16);
  assert_eq!(profile.max_blocking_idle_s, 30);
  assert_eq!(profile.sq_cap, 1024);
  // Above 16 cores a backoff parks sooner.
  assert_eq!(profile.yield_limit, 1);
}

#[test]
fn perf_and_eff_cores_are_counted_separately() {
  let mut cpu_li = perf_li(4, 1);
  cpu_li.extend((4..8).map(|id| cpu(id, CoreKind::Eff, 0, id)));
  let profile = HardwareProfile::derive(&cpu_li, ProfileEnv::new(4096));
  assert_eq!(profile.perf_cpu_cnt, 4);
  assert_eq!(profile.eff_cpu_cnt, 4);
  assert_eq!(profile.allowed_cpu_cnt, 8);
  // The blocking bound follows the performance cores, not all CPUs.
  assert_eq!(profile.max_blocking_thread.get(), 4);
  // An efficiency-only machine still gets one blocking worker.
  let eff_li: Vec<CpuInfo> = (0..8).map(|id| cpu(id, CoreKind::Eff, 0, id)).collect();
  let eff = HardwareProfile::derive(&eff_li, ProfileEnv::new(4096));
  assert_eq!(eff.perf_cpu_cnt, 0);
  assert_eq!(eff.max_blocking_thread.get(), 1);
}

#[test]
fn smt_siblings_do_not_change_the_yield_depth() {
  // Four physical cores with two SMT siblings each.
  let cpu_li: Vec<CpuInfo> = (0..8)
    .map(|id| cpu(id, CoreKind::Perf, 0, id / 2))
    .collect();
  let smt = HardwareProfile::derive(&cpu_li, ProfileEnv::new(4096));
  // The measured five-yield depth ignores the sibling shape (issue 098 A/B).
  assert_eq!(smt.yield_limit, 5);
  let plain = HardwareProfile::derive(&perf_li(8, 1), ProfileEnv::new(4096));
  assert_eq!(plain.yield_limit, 5);
  // A large machine parks sooner instead of yielding.
  let large: Vec<CpuInfo> = (0..64)
    .map(|id| cpu(id, CoreKind::Perf, 0, id / 2))
    .collect();
  assert_eq!(
    HardwareProfile::derive(&large, ProfileEnv::new(4096)).yield_limit,
    1
  );
}

#[test]
fn page_size_covers_4k_16k_and_64k() {
  for &page in &[0u32, 4096, 16 * 1024, 64 * 1024] {
    let profile = HardwareProfile::derive(&perf_li(4, 1), ProfileEnv::new(page));
    let expected = page.max(4096);
    assert_eq!(profile.page_byte, expected);
    assert_eq!(profile.io_align, expected);
    // Ring depth never grows with the page size.
    assert_eq!(profile.sq_cap, 128);
  }
}

#[test]
fn latency_preset_never_derives_a_poll_mode() {
  let latency = ProfileEnv::new(4096).with_preset(ProfilePreset::Latency);
  // A loopback request/response round trip measured a user-space busy poll
  // slower than the interrupt wait and a kernel submission poll about four
  // times slower, so the preset keeps the interrupt path on every core count
  // (issue 209).
  assert_eq!(
    HardwareProfile::derive(&perf_li(8, 1), latency).poll_mode,
    PollMode::Interrupt
  );
  assert_eq!(
    HardwareProfile::derive(&perf_li(2, 1), latency).poll_mode,
    PollMode::Interrupt
  );
}

#[test]
fn presets_adjust_ring_share_and_inflight_budget() {
  let cpu_li = perf_li(16, 1);
  let balanced = HardwareProfile::derive(&cpu_li, ProfileEnv::new(4096));
  let latency = HardwareProfile::derive(
    &cpu_li,
    ProfileEnv::new(4096).with_preset(ProfilePreset::Latency),
  );
  let throughput = HardwareProfile::derive(
    &cpu_li,
    ProfileEnv::new(4096).with_preset(ProfilePreset::Throughput),
  );
  let low_memory = HardwareProfile::derive(
    &cpu_li,
    ProfileEnv::new(4096).with_preset(ProfilePreset::LowMemory),
  );

  assert_eq!(balanced.poll_mode, PollMode::Interrupt);
  assert_eq!(throughput.poll_mode, PollMode::Interrupt);
  assert_eq!(low_memory.poll_mode, PollMode::Interrupt);

  assert_eq!(balanced.sq_cap, 512);
  assert_eq!(throughput.sq_cap, 1024);
  assert_eq!(low_memory.sq_cap, 256);

  assert!(throughput.io_share > balanced.io_share);
  assert!(low_memory.io_share < balanced.io_share);
  assert!(throughput.max_inflight_cost > balanced.max_inflight_cost);
  assert!(low_memory.max_inflight_cost < balanced.max_inflight_cost);

  assert_eq!(latency.timer_tick_ns.get(), 500_000);
  assert_eq!(balanced.timer_tick_ns.get(), 1_000_000);

  // A low-memory preset halves the blocking bound but never reaches zero.
  assert!(low_memory.max_blocking_thread < balanced.max_blocking_thread);
}

#[test]
fn auto_from_topo_matches_derive() {
  let cpu_li = perf_li(8, 2);
  let env = ProfileEnv::new(16 * 1024).with_preset(ProfilePreset::Throughput);
  let topo = TestTopo {
    cpu_li: cpu_li.clone(),
  };
  assert_eq!(
    HardwareProfile::auto_from_topo(&topo, env),
    HardwareProfile::derive(&cpu_li, env)
  );
}

#[test]
fn derivation_is_idempotent() {
  let cpu_li = perf_li(12, 2);
  let env = ProfileEnv::new(16 * 1024).with_preset(ProfilePreset::Throughput);
  assert_eq!(
    HardwareProfile::derive(&cpu_li, env),
    HardwareProfile::derive(&cpu_li, env)
  );
}

#[test]
fn with_preset_rewrites_resources_and_keeps_poll_policy() {
  let profile = HardwareProfile::derive(&perf_li(8, 1), ProfileEnv::new(4096))
    .with_poll_mode(PollMode::BusyPoll { us: 25 })
    .with_preset(ProfilePreset::Throughput);
  assert_eq!(profile.sq_cap, 512);
  assert_eq!(profile.io_share, 2_000);
  assert_eq!(profile.poll_mode, PollMode::BusyPoll { us: 25 });
  let latency = profile.with_preset(ProfilePreset::Latency);
  assert_eq!(latency.sq_cap, 256);
  // A preset never derives a poll mode (issue 209) but never overrides an
  // explicit one either.
  assert_eq!(
    latency.with_preset(ProfilePreset::LowMemory).poll_mode,
    PollMode::BusyPoll { us: 25 }
  );
}

#[test]
fn builder_helpers_and_driver_cfg_conversion() {
  let profile = HardwareProfile::derive(&perf_li(8, 1), ProfileEnv::new(4096))
    .with_sq_cap(128)
    .with_cq_mult(4)
    .with_poll_mode(PollMode::BusyPoll { us: 25 })
    .with_napi(true, 25)
    .with_numa_local(false)
    .with_max_blocking_thread(NonZeroUsize::new(3).unwrap())
    .with_max_blocking_idle_s(20)
    .with_backoff(4, 2)
    .with_timer_tick_ns(NonZeroU64::new(250_000).unwrap())
    .with_io_share(1_500)
    .with_max_inflight_cost(1024);
  assert!(!profile.numa_local);
  assert_eq!(profile.max_blocking_thread.get(), 3);
  assert_eq!(profile.max_blocking_idle_s, 20);
  assert_eq!(profile.spin_limit, 4);
  assert_eq!(profile.yield_limit, 2);
  assert_eq!(profile.timer_tick_ns.get(), 250_000);
  assert_eq!(profile.io_share, 1_500);
  assert_eq!(profile.max_inflight_cost, 1024);

  let base = DriverCfg::new().with_fixed_fd_cap(8).with_submit_all(false);
  let cfg = profile.to_driver_cfg(base);
  assert_eq!(cfg.sq_cap, 128);
  assert_eq!(cfg.cq_mult, 4);
  assert_eq!(cfg.poll_mode, PollMode::BusyPoll { us: 25 });
  assert!(cfg.napi);
  assert_eq!(cfg.net_busy_poll_us, 25);
  // Choices outside the profile stay untouched.
  assert_eq!(cfg.fixed_fd_cap, 8);
  assert!(!cfg.submit_all);
}

#[test]
fn setup_tier_fallback_chain_is_ordered_and_unique() {
  let chain = SetupTier::Auto.fallback_li();
  assert_eq!(chain.first(), Some(&SetupTier::SingleIssuer));
  assert_eq!(chain.last(), Some(&SetupTier::Portable));
  for (idx, tier) in chain.iter().enumerate() {
    assert_ne!(*tier, SetupTier::Auto);
    assert!(!chain[..idx].contains(tier), "tier repeated in the chain");
  }
  // Every explicit tier starts at itself and keeps the lower steps.
  for start in [
    SetupTier::SingleIssuer,
    SetupTier::Taskrun,
    SetupTier::TaskrunNoSqarray,
    SetupTier::Portable,
  ] {
    let tail = start.fallback_li();
    assert_eq!(tail.first(), Some(&start));
    assert_eq!(tail.last(), Some(&SetupTier::Portable));
  }
}

#[test]
fn driver_cfg_validate_rejects_impossible_combinations() {
  assert_eq!(DriverCfg::new().validate(), Ok(()));
  assert_eq!(
    DriverCfg::new().with_sq_cap(0).validate(),
    Err(DriverCfgError::ZeroSqCap)
  );
  assert_eq!(
    DriverCfg::new().with_cq_mult(0).validate(),
    Err(DriverCfgError::ZeroCqMult)
  );
  assert_eq!(
    DriverCfg::new()
      .with_poll_mode(PollMode::BusyPoll { us: 0 })
      .validate(),
    Err(DriverCfgError::ZeroBusyPollUs)
  );
  assert_eq!(
    DriverCfg::new()
      .with_poll_mode(PollMode::SqPoll { idle_us: 0 })
      .validate(),
    Err(DriverCfgError::ZeroSqPollIdleUs)
  );
  assert_eq!(
    DriverCfg::new()
      .with_poll_mode(PollMode::IoPoll)
      .with_napi(true)
      .validate(),
    Err(DriverCfgError::IoPollWithNapi)
  );
  assert_eq!(
    DriverCfg::new()
      .with_poll_mode(PollMode::IoPoll)
      .with_napi(false)
      .validate(),
    Ok(())
  );
  assert_eq!(
    DriverCfg::new()
      .with_poll_mode(PollMode::BusyPoll { us: 50 })
      .with_napi(true)
      .with_net_busy_poll_us(50)
      .validate(),
    Ok(())
  );
}

#[test]
fn empty_topology_keeps_the_conservative_defaults() {
  let derived = HardwareProfile::derive(&[], ProfileEnv::default());
  assert_eq!(derived, HardwareProfile::default());
  assert_eq!(derived.allowed_cpu_cnt, 0);
  assert_eq!(derived.max_blocking_thread.get(), 1);
  assert_eq!(derived.sq_cap, 64);
  assert_eq!(derived.poll_mode, PollMode::Interrupt);
}
