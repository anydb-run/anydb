//! Single-core runtime, explicit CPU pinning and symmetric multi-core orchestration.
//!
//! The operating-system backends cannot run under Miri; `mock_runtime.rs` covers
//! the same shape against the deterministic in-memory backend.

#![cfg(not(miri))]

use core::num::NonZeroU64;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use std::io::ErrorKind;

#[cfg(not(target_os = "macos"))]
use hio::buf::page_byte;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use hio::rt::run_each_unpinned_with;
use hio::{
  HardwareProfile, ProfilePreset, Runtime, RuntimeBuilder,
  rt::tuning::CORE_RUNNING,
  time::sleep,
  topo::{self, CpuInfo, Placement},
  r#trait::{PollMode, RemoteWake},
};

#[test]
fn runtime_profile_reports_effective_balanced_values() {
  let rt = Runtime::new().expect("runtime");
  let profile = rt.profile();
  assert_eq!(profile.poll_mode, PollMode::Interrupt);
  assert!(!profile.napi);
  assert_eq!(profile.net_busy_poll_us, 0);
  // Darwin answers the page size from `hw.pagesize`, while every other backend
  // reads the shared `hio_buf` probe.
  #[cfg(target_os = "macos")]
  let expected_page = hio_mac::probe_page_byte();
  #[cfg(not(target_os = "macos"))]
  let expected_page = u32::try_from(page_byte()).expect("page fits u32");
  assert_eq!(profile.page_byte, expected_page);
  assert_eq!(profile.io_align, profile.page_byte.max(4096));
  assert_eq!(profile.cq_mult, 2);
  assert!(profile.sq_cap >= 64);
  assert!(profile.sq_cap <= 4096);
  assert!(profile.max_blocking_idle_s >= 10);
  // The executor budget mirrors the effective interrupt mode.
  assert_eq!(rt.profile().poll_mode, PollMode::Interrupt);
}

#[test]
fn preset_throughput_deepens_ring_and_budget() {
  let balanced = Runtime::new().expect("runtime").profile();
  let rt = RuntimeBuilder::new()
    .preset(ProfilePreset::Throughput)
    .build()
    .expect("throughput runtime");
  let profile = rt.profile();
  assert!(profile.sq_cap >= balanced.sq_cap);
  assert_eq!(profile.io_share, 2_000);
  assert_eq!(profile.max_inflight_cost, 64 * 1024 * 1024);
  assert_eq!(profile.cq_mult, 2);
}

#[test]
fn preset_low_memory_shrinks_ring_and_blocking_pool() {
  let balanced = Runtime::new().expect("runtime").profile();
  let rt = RuntimeBuilder::new()
    .preset(ProfilePreset::LowMemory)
    .build()
    .expect("low-memory runtime");
  let profile = rt.profile();
  assert!(profile.sq_cap <= balanced.sq_cap);
  assert!(profile.max_blocking_thread <= balanced.max_blocking_thread);
  assert_eq!(profile.max_inflight_cost, 4 * 1024 * 1024);
}

#[test]
fn preset_latency_stays_interrupt() {
  let rt = RuntimeBuilder::new()
    .preset(ProfilePreset::Latency)
    .build()
    .expect("latency runtime");
  // A kernel submission-polling thread adds a cross-thread completion wake to
  // every request/response round trip, and a user-space busy poll costs more
  // than the interrupt wait, so only an explicit profile may ask for one (issue
  // 209).
  assert_eq!(rt.profile().poll_mode, PollMode::Interrupt);
}

#[test]
fn preset_and_profile_are_order_independent() {
  let profile = Runtime::new().expect("runtime").profile();
  let preset_first = RuntimeBuilder::new()
    .preset(ProfilePreset::Throughput)
    .profile(profile)
    .build()
    .expect("runtime")
    .profile();
  let profile_first = RuntimeBuilder::new()
    .profile(profile)
    .preset(ProfilePreset::Throughput)
    .build()
    .expect("runtime")
    .profile();
  assert_eq!(preset_first, profile_first);
  assert_eq!(preset_first.io_share, 2_000);
  assert_eq!(preset_first.max_inflight_cost, 64 * 1024 * 1024);
}

#[test]
fn explicit_sq_poll_falls_back_when_the_backend_lacks_it() {
  let requested = HardwareProfile::default().with_poll_mode(PollMode::SqPoll { idle_us: 1_000 });
  let rt = RuntimeBuilder::new()
    .profile(requested)
    .build()
    .expect("runtime");
  let cap = rt.cap();
  let profile = rt.profile();
  if cap.sqpoll {
    // A backend that promises the feature may still reject it at setup.
    assert!(matches!(
      profile.poll_mode,
      PollMode::SqPoll { idle_us: 1_000 } | PollMode::Interrupt
    ));
  } else {
    assert_eq!(profile.poll_mode, PollMode::Interrupt);
  }
}

#[test]
fn runtime_new_drives_task_blocking_work_and_wake() {
  let rt = Runtime::new().expect("runtime");

  let spawned = rt.block_on(async {
    let jh = rt.spawn(async { 21u32 * 2 });
    jh.await.expect("spawn join")
  });
  assert_eq!(spawned, 42);

  let blocking = rt.spawn_blocking(|| 6u64 * 7);
  assert_eq!(rt.block_on(blocking).expect("blocking join"), 42);

  // The cross-thread wake handle must interrupt the loop without a pending task.
  rt.local_wake().wake().expect("wake");
}

#[test]
fn runtime_builder_pins_explicit_cpu_and_list() {
  let cpu_li = topo::allowed_cpu_li().expect("topology");
  let Some(cpu) = cpu_li.first().copied() else {
    return;
  };

  let unpinned = Runtime::new().expect("unpinned runtime succeeds without pin request");
  assert_eq!(unpinned.pinned_cpu(), None);

  let built_cpu = RuntimeBuilder::new()
    .pin_cpu(cpu.id)
    .pin_li(vec![cpu.id])
    .numa_local(true)
    .sq_cap(64)
    .build();
  let built_li = RuntimeBuilder::new().pin_li(vec![cpu.id]).build();

  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  {
    let Err(err_cpu) = built_cpu else {
      panic!("Apple Silicon lacks hard CPU pinning");
    };
    assert_eq!(err_cpu.kind(), ErrorKind::Unsupported);
    let Err(err_li) = built_li else {
      panic!("Apple Silicon lacks hard CPU pinning");
    };
    assert_eq!(err_li.kind(), ErrorKind::Unsupported);
  }
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  {
    let rt = built_cpu.expect("build pinned runtime");
    assert_eq!(rt.pinned_cpu(), Some(cpu.id));
    assert!(topo::pin_verify(cpu.id));
    assert_eq!(rt.block_on(async { 7u8 }), 7);

    let rt = built_li.expect("build list-pinned runtime");
    assert_eq!(rt.pinned_cpu(), Some(cpu.id));
    assert!(topo::pin_verify(cpu.id));
  }
}

#[test]
fn run_each_runs_the_same_closure_on_every_selected_core() {
  let allowed_cnt = topo::allowed_cpu_li().expect("topology").len();
  let want_cnt = allowed_cnt.min(2);
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  let out = {
    let err = hio::run_each(2, Placement::PerfCoreFirst, |_ctx| async move {})
      .expect_err("pinned run_each must fail cleanly on Apple Silicon");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    run_each_unpinned_with(
      want_cnt,
      |_idx, _cpu, builder| builder,
      |ctx| async move {
        let _driver = ctx.driver();
        ctx.core_idx
      },
    )
    .expect("run_each_unpinned_with")
  };
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let out = hio::run_each(2, Placement::PerfCoreFirst, |ctx| async move {
    let _driver = ctx.driver();
    ctx.core_idx
  })
  .expect("run_each");

  assert_eq!(out.len(), want_cnt);
  assert_eq!(out, (0..out.len()).collect::<Vec<_>>());
}

#[test]
fn run_each_core_ctx_exposes_executor_gate_and_wake() {
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  let out = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    |ctx| async move {
      assert!(
        ctx.core_state().is_shared(),
        "the worker context must share its executor's gate"
      );
      ctx.local_wake().wake().expect("wake the core loop");
      (ctx.core_idx, ctx.core_state().load())
    },
  )
  .expect("run_each_unpinned_with");
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let out = hio::run_each(2, Placement::Auto, |ctx| async move {
    assert!(
      ctx.core_state().is_shared(),
      "the worker context must share its executor's gate"
    );
    ctx.local_wake().wake().expect("wake the core loop");
    (ctx.core_idx, ctx.core_state().load())
  })
  .expect("run_each");

  assert!(out.len() <= 2, "the host may expose fewer eligible CPUs");
  assert!(
    out
      .iter()
      .enumerate()
      .all(|(idx, &(core_idx, state))| core_idx == idx && state == CORE_RUNNING),
    "every core reports its own running gate"
  );
}

#[test]
fn runtime_builder_subms_tick_ns_drives_short_sleep() {
  use std::time::{Duration, Instant};

  let rt = RuntimeBuilder::new()
    .tick_ns(NonZeroU64::new(125_000).unwrap())
    .build()
    .expect("build sub-ms runtime");
  rt.block_on(async {
    let start = Instant::now();
    for _ in 0..4 {
      sleep(Duration::from_micros(250)).await;
    }
    let elapsed = start.elapsed();
    assert!(
      elapsed >= Duration::from_micros(750),
      "sub-ms sleeps fired too early: {elapsed:?}"
    );
  });
}

#[test]
fn spawn_blocking_runs_under_the_platform_worker_init() {
  let rt = Runtime::new().expect("runtime");
  let handle_li: Vec<_> = (0..4u32)
    .map(|i| rt.spawn_blocking(move || i * 2))
    .collect();
  let out = rt.block_on(async {
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      out.push(handle.await.expect("blocking join"));
    }
    out
  });
  assert_eq!(out, vec![0, 2, 4, 6]);
}

#[cfg(target_os = "linux")]
#[test]
fn runtime_profile_follows_linux_power_and_cgroup_probe() {
  use hio_linux::tune;

  // A kernel poll thread is the first casualty of a low-power or throttled
  // host, so a profile that asked for one must report the interrupt fallback.
  let requested = HardwareProfile::default().with_poll_mode(PollMode::SqPoll { idle_us: 1_000 });
  let profile = RuntimeBuilder::new()
    .profile(requested)
    .build()
    .expect("runtime")
    .profile();
  assert_eq!(
    profile.page_byte,
    u32::try_from(page_byte()).unwrap_or(u32::MAX),
    "the profile reports the probed base page"
  );
  if tune::low_power() {
    assert_eq!(profile.poll_mode, PollMode::Interrupt);
    assert!(!profile.napi);
    assert_eq!(profile.net_busy_poll_us, 0);
  }
  if tune::low_power() || tune::cgroup_cpu_quota() {
    assert_eq!(
      profile.poll_mode,
      PollMode::Interrupt,
      "a throttled host never keeps a kernel polling thread"
    );
  }
}

#[cfg(target_os = "linux")]
#[test]
fn a_readiness_backend_keeps_the_socket_poll_budget_without_napi() {
  use hio::Backend;
  use hio_linux::tune::low_power;

  // The readiness loop has no NAPI capability, but it still applies the budget
  // to its sockets as `SO_BUSY_POLL`, so clearing the flag must not clear it.
  let requested = HardwareProfile::default().with_napi(true, 20);
  let rt = RuntimeBuilder::new()
    .backend(Backend::Epoll)
    .profile(requested)
    .build()
    .expect("epoll runtime");
  let profile = rt.profile();
  assert!(!profile.napi, "the readiness loop advertises no NAPI");
  if !low_power() {
    assert_eq!(
      profile.net_busy_poll_us, 20,
      "the socket poll budget stays in force without NAPI"
    );
  }
}

#[cfg(target_os = "macos")]
#[test]
fn runtime_profile_follows_mac_probe() {
  use hio_mac::{probe_low_power, probe_page_byte};

  let profile = Runtime::new().expect("runtime").profile();
  assert_eq!(profile.page_byte, probe_page_byte());
  if probe_low_power() {
    assert_eq!(profile.poll_mode, PollMode::Interrupt);
    assert!(!profile.napi);
  }
  // An explicit socket poll budget is never in force, because kqueue does not
  // set `SO_BUSY_POLL`.
  let requested = HardwareProfile::default().with_napi(true, 20);
  let polled = RuntimeBuilder::new()
    .profile(requested)
    .build()
    .expect("mac runtime")
    .profile();
  assert!(!polled.napi);
  assert_eq!(polled.net_busy_poll_us, 0, "kqueue never polls its sockets");
}

#[cfg(target_os = "windows")]
#[test]
fn runtime_profile_follows_win_power_probe() {
  use hio_win::low_power;

  let requested = HardwareProfile::default()
    .with_poll_mode(PollMode::SqPoll { idle_us: 1_000 })
    .with_napi(true, 20);
  let profile = RuntimeBuilder::new()
    .profile(requested)
    .build()
    .expect("runtime")
    .profile();
  assert_eq!(
    profile.page_byte,
    u32::try_from(page_byte()).unwrap_or(u32::MAX)
  );
  assert_eq!(
    profile.net_busy_poll_us, 0,
    "a completion port never polls sockets"
  );
  if low_power() {
    assert_eq!(profile.poll_mode, PollMode::Interrupt);
    assert!(!profile.napi);
  }
}

#[cfg(feature = "mesh")]
#[test]
fn mesh_sharded_dispatches_cross_core() {
  use std::io;

  use hio::mesh::Sharded;

  let rt = Runtime::new().expect("runtime");
  let mesh = Sharded::start(2, Placement::Auto, |core_idx| {
    Ok::<_, io::Error>(core_idx + 10)
  })
  .expect("sharded start");

  let total = rt.block_on(async {
    let total = mesh
      .map_reduce(async |val| *val, 0usize, |acc, val| acc + val)
      .await
      .expect("map_reduce");
    mesh.stop().await.expect("sharded stop");
    total
  });
  assert_eq!(total, 10 + 11);
}

#[cfg(feature = "mesh")]
#[test]
fn mesh_sharded_invoke_on_enters_driver_context() {
  use std::io;

  use hio::mesh::Sharded;

  let rt = Runtime::new().expect("runtime");
  let mesh = Sharded::start(2, Placement::Auto, Ok::<_, io::Error>).expect("sharded start");

  let seen_li = rt.block_on(async {
    let mut seen_li = Vec::with_capacity(mesh.core_cnt());
    for core in 0..mesh.core_cnt() {
      let seen = mesh
        .invoke_on(core, async |_svc| hio::try_current_driver().is_some())
        .await
        .expect("invoke_on");
      seen_li.push(seen);
    }
    mesh.stop().await.expect("sharded stop");
    seen_li
  });

  assert!(
    seen_li.iter().all(|&seen| seen),
    "every shard worker must install its driver context"
  );
}

#[cfg(all(feature = "mesh", feature = "net"))]
#[test]
fn mesh_sharded_releases_driver_cache_with_shards() {
  use std::{io, rc::Rc};

  use hio::mesh::Sharded;

  let rt = Runtime::new().expect("runtime");
  let mesh = Sharded::start(2, Placement::Auto, Ok::<_, io::Error>).expect("sharded start");

  rt.block_on(async {
    for core in 0..mesh.core_cnt() {
      let owned = mesh
        .invoke_on(core, async |_svc| {
          let net = hio::current_net_core();
          Rc::ptr_eq(net.driver_rc(), &hio::current_driver())
        })
        .await
        .expect("invoke_on");
      assert!(owned, "the shard cache must belong to the shard driver");
    }
    // The scoped guard released each shard's cache before the stop completed.
    mesh.stop().await.expect("sharded stop");
  });
}

/// The DNS resolver cache belongs to its runtime driver, like the network
/// context it wraps.
#[cfg(feature = "dns")]
#[test]
fn resolver_follows_its_driver() {
  use std::rc::Rc;

  let rt = Runtime::new().expect("runtime");
  let first = rt.block_on(async { hio::current_resolver() });
  let second = rt.block_on(async { hio::current_resolver() });
  assert!(
    Rc::ptr_eq(first.core().pool_rc(), second.core().pool_rc()),
    "a sequential run reuses the resolver of its driver"
  );

  let other = Runtime::new().expect("runtime");
  let third = other.block_on(async { hio::current_resolver() });
  assert!(
    !Rc::ptr_eq(second.core().pool_rc(), third.core().pool_rc()),
    "each runtime keeps its own resolver"
  );
}

#[test]
fn runtime_builder_numa_local_false_and_poll_mode_override_profile() {
  let profile = HardwareProfile::default()
    .with_numa_local(true)
    .with_poll_mode(PollMode::BusyPoll { us: 30 });
  let rt = RuntimeBuilder::new()
    .profile(profile)
    .numa_local(false)
    .poll_mode(PollMode::Interrupt)
    .build()
    .expect("runtime");
  assert!(!rt.profile().numa_local);
  assert_eq!(rt.profile().poll_mode, PollMode::Interrupt);
}

#[test]
fn run_each_with_applies_per_core_builder_cfg() {
  #[cfg(feature = "net")]
  use core::num::{NonZeroU16, NonZeroU32};

  #[cfg(feature = "net")]
  use hio::net::NetBufPoolCfg;
  #[cfg(target_os = "linux")]
  use libc::{SYS_get_mempolicy, c_int, c_ulong, syscall};

  #[cfg(target_os = "linux")]
  fn thread_mem_policy_mode() -> Option<c_int> {
    use core::ptr::null_mut;
    use std::ffi::c_void;

    const NODE_MASK_WORD_CNT: usize = 16;
    const NODE_MASK_BIT_CNT: c_ulong = (NODE_MASK_WORD_CNT * c_ulong::BITS as usize + 1) as c_ulong;
    let mut mode: c_int = -1;
    let mut nodemask = [0 as c_ulong; NODE_MASK_WORD_CNT];
    // SAFETY: `mode` and `nodemask` are writable buffers matching `NODE_MASK_BIT_CNT`.
    let res = unsafe {
      syscall(
        SYS_get_mempolicy,
        &raw mut mode,
        nodemask.as_mut_ptr(),
        NODE_MASK_BIT_CNT,
        null_mut::<c_void>(),
        0 as c_ulong,
      )
    };
    (res == 0).then_some(mode)
  }

  struct CoreCheck {
    core_idx: usize,
    sq_cap: u32,
    poll_mode: PollMode,
    #[cfg(feature = "net")]
    pool_geom: (u16, u32),
    #[cfg(target_os = "linux")]
    mem_mode: Option<c_int>,
  }

  let allowed_cnt = topo::allowed_cpu_li().expect("topology").len();
  let want_cnt = allowed_cnt.min(2);
  let configure = |core_idx: usize, _cpu: &CpuInfo, builder: RuntimeBuilder| {
    let builder = if core_idx == 0 {
      builder
        .sq_cap(64)
        .poll_mode(PollMode::Interrupt)
        .numa_local(false)
    } else {
      builder
        .sq_cap(128)
        .poll_mode(PollMode::BusyPoll { us: 20 })
        .numa_local(true)
    };
    #[cfg(feature = "net")]
    let builder = {
      let cfg = if core_idx == 0 {
        NetBufPoolCfg::new()
          .with_driver_buf_cap(NonZeroU16::new(16).unwrap())
          .with_driver_buf_len(NonZeroU32::new(2048).unwrap())
      } else {
        NetBufPoolCfg::new()
          .with_driver_buf_cap(NonZeroU16::new(32).unwrap())
          .with_driver_buf_len(NonZeroU32::new(8192).unwrap())
      };
      builder.net_buf_pool_cfg(cfg)
    };
    builder
  };
  let body = |ctx: hio::CoreCtx| async move {
    let cfg = ctx.driver().cfg();
    #[cfg(feature = "net")]
    let pool_cfg = hio::current_net_core().pool().cfg();
    CoreCheck {
      core_idx: ctx.core_idx,
      sq_cap: cfg.sq_cap,
      poll_mode: cfg.poll_mode,
      #[cfg(feature = "net")]
      pool_geom: (
        pool_cfg.driver_buf_cap().get(),
        pool_cfg.driver_buf_len().get(),
      ),
      #[cfg(target_os = "linux")]
      mem_mode: thread_mem_policy_mode(),
    }
  };
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  let out = run_each_unpinned_with(want_cnt, configure, body).expect("run_each_unpinned_with");
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let out = hio::run_each_with(want_cnt, Placement::Auto, configure, body).expect("run_each_with");

  assert_eq!(out.len(), want_cnt);
  for row in out {
    if row.core_idx == 0 {
      assert_eq!(row.sq_cap, 64);
      assert_eq!(row.poll_mode, PollMode::Interrupt);
      #[cfg(feature = "net")]
      assert_eq!(row.pool_geom, (16, 2048));
      #[cfg(target_os = "linux")]
      if let Some(mode) = row.mem_mode {
        // `MPOL_DEFAULT` is 0; `numa_local(false)` must not install `MPOL_PREFERRED`.
        assert_eq!(mode, 0);
      }
    } else {
      assert_eq!(row.sq_cap, 128);
      #[cfg(target_os = "linux")]
      {
        use hio_linux::tune::low_power;

        if low_power() {
          assert_eq!(row.poll_mode, PollMode::Interrupt);
        } else {
          assert_eq!(row.poll_mode, PollMode::BusyPoll { us: 20 });
        }
      }
      #[cfg(not(target_os = "linux"))]
      {
        assert!(matches!(
          row.poll_mode,
          PollMode::BusyPoll { us: 20 } | PollMode::Interrupt
        ));
      }
      #[cfg(feature = "net")]
      assert_eq!(row.pool_geom, (32, 8192));
    }
  }
}

#[test]
fn time_exports_cached_now_ns_inside_runtime() {
  use std::time::Duration;

  use hio::time::{cached_now_ns, sleep, try_cached_now_ns};

  let rt = Runtime::new().expect("runtime");
  assert!(try_cached_now_ns().is_none());
  rt.block_on(async {
    let first = cached_now_ns();
    sleep(Duration::from_millis(2)).await;
    let second = cached_now_ns();
    assert!(second >= first);
    assert_eq!(try_cached_now_ns(), Some(second));
  });
}

#[cfg(target_os = "linux")]
#[test]
fn run_each_with_sets_core_id_and_routes_cross_core_wake() {
  use std::time::Duration;

  use hio::{
    chan::{mpmc::bounded_async, oneshot::channel},
    run_each_with,
    time::sleep,
  };

  let (wake_tx, wake_rx) = bounded_async(1);
  let (ack_tx, ack_rx) = bounded_async(1);
  let out = run_each_with(
    2,
    Placement::Auto,
    |_idx, _cpu, builder| builder,
    |ctx| {
      let wake_tx = wake_tx.clone();
      let wake_rx = wake_rx.clone();
      let ack_tx = ack_tx.clone();
      let ack_rx = ack_rx.clone();
      async move {
        let core_id = ctx.core_idx;
        if core_id == 0 {
          let (done_tx, done_rx) = channel();
          wake_tx.send(done_tx).await.expect("send oneshot tx");
          done_rx.await.expect("receive cross-core ping");
          let _ = ack_rx.recv().await;
        } else {
          let done_tx = wake_rx.recv().await.expect("recv oneshot tx");
          sleep(Duration::from_millis(10)).await;
          done_tx.send(1u8).expect("send cross-core ping");
          ack_tx.send(1u8).await.expect("ack");
        }
        core_id
      }
    },
  )
  .expect("run_each_with");
  assert_eq!(out, vec![0, 1]);
}
