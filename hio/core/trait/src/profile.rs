//! Hardware-adaptive tuning profile derived from a topology snapshot.
//!
//! A [`HardwareProfile`] is the strategy half of the runtime: [`crate::Cap`]
//! says what a backend *can* do, while the profile says how this run *intends*
//! to use it. The value is plain `Copy` data with no allocation and no platform
//! gate, so [`HardwareProfile::derive`] is a pure function that a unit test can
//! pin against any synthetic topology.
//!
//! Every probe failure and every unsupported combination falls back to the
//! conservative defaults here: 4 KiB pages, interrupt-driven waits, no NAPI and
//! a small blocking pool. The runtime reads the effective values back from the
//! driver after construction, so [`crate::HardwareProfile`] never reports a
//! request the kernel rejected.

use core::num::{NonZeroU64, NonZeroUsize};

use crate::{CoreKind, CpuInfo, DriverCfg, NumaId, PollMode, Topology};

/// Smallest base page any supported target reports.
const MIN_PAGE_BYTE: u32 = 4096;

/// Default timer-wheel tick: one millisecond.
const DEFAULT_TIMER_TICK_NS: NonZeroU64 = NonZeroU64::MIN.saturating_add(999_999);

/// Latency-oriented timer-wheel tick: half a millisecond.
const LATENCY_TIMER_TICK_NS: NonZeroU64 = NonZeroU64::MIN.saturating_add(499_999);

const _: () = assert!(DEFAULT_TIMER_TICK_NS.get() == 1_000_000);
const _: () = assert!(LATENCY_TIMER_TICK_NS.get() == 500_000);

/// Default fair share of one user-space I/O class.
pub const DEFAULT_IO_SHARE: u32 = 1000;

/// Throughput-oriented fair share of one user-space I/O class.
const THROUGHPUT_IO_SHARE: u32 = 2_000;

/// Low-memory fair share of one user-space I/O class.
const LOW_MEMORY_IO_SHARE: u32 = 500;

/// Default per-class in-flight cost budget in bytes.
const DEFAULT_MAX_INFLIGHT_COST: u64 = 16 * 1024 * 1024;

/// Latency-oriented per-class in-flight cost budget in bytes.
const LATENCY_MAX_INFLIGHT_COST: u64 = 8 * 1024 * 1024;

/// Throughput-oriented per-class in-flight cost budget in bytes.
const THROUGHPUT_MAX_INFLIGHT_COST: u64 = 64 * 1024 * 1024;

/// Low-memory per-class in-flight cost budget in bytes.
const LOW_MEMORY_MAX_INFLIGHT_COST: u64 = 4 * 1024 * 1024;

/// Smallest submission queue a profile derives.
const MIN_SQ_CAP: u32 = 64;

/// Largest submission queue a profile derives.
const MAX_SQ_CAP: u32 = 4096;

/// Submission-queue slots reserved per allowed CPU before rounding.
const SQ_SLOT_PER_CPU: usize = 32;

/// Completion queue depth multiplier a profile derives.
const PROFILE_CQ_MULT: u32 = 2;

/// Idle timeout of the blocking pool on a small machine, in seconds.
const DEFAULT_BLOCKING_IDLE_S: u32 = 10;

/// Idle timeout of the blocking pool on a large machine, in seconds.
const LARGE_BLOCKING_IDLE_S: u32 = 30;

/// Allowed CPU count from which the blocking pool keeps a longer idle timeout.
const LARGE_CPU_CNT: usize = 32;

/// Largest blocking worker bound a profile derives.
const MAX_BLOCKING_THREAD: usize = 16;

/// Default spin steps of a derived backoff.
const DEFAULT_SPIN_LIMIT: u32 = 6;

/// Allowed CPU count up to which the measured five-yield backoff depth applies.
///
/// The multi-host A/B rounds recorded in `issue/done/098` measured five yields
/// after the spin phase fastest on every 4-16 core host of the bench matrix
/// (4/6/8/12 cores, with and without SMT siblings); above it a contended
/// machine parks sooner instead of burning a whole core on yields.
const YIELD_DEEP_MAX_CPU_CNT: usize = 16;

/// Coarse tuning intent a caller can select without naming individual fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProfilePreset {
  /// Reproduce the conservative defaults on the detected topology.
  #[default]
  Balanced,
  /// Favour tail latency: sub-millisecond tick and a smaller in-flight budget.
  Latency,
  /// Favour bulk throughput: deeper rings and a larger in-flight budget.
  Throughput,
  /// Favour resident memory: shallower rings and a smaller blocking pool.
  LowMemory,
}

/// Pure inputs of [`HardwareProfile::derive`].
///
/// The fields are plain values so a test can drive every branch without
/// touching the host: the caller reads the base page from `hio_buf::page_byte`
/// and the preset from a builder. Power and cgroup gates belong to the builder,
/// which applies them after the derivation to an explicit wait policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileEnv {
  /// Base page size reported by the operating system.
  pub page_byte: u32,
  /// Coarse tuning intent.
  pub preset: ProfilePreset,
}

impl ProfileEnv {
  /// Builds a balanced environment for a base page of `page_byte`.
  #[inline]
  pub const fn new(page_byte: u32) -> Self {
    Self {
      page_byte,
      preset: ProfilePreset::Balanced,
    }
  }

  /// Selects the coarse tuning intent.
  #[inline]
  pub const fn with_preset(mut self, preset: ProfilePreset) -> Self {
    self.preset = preset;
    self
  }
}

impl Default for ProfileEnv {
  #[inline]
  fn default() -> Self {
    Self::new(MIN_PAGE_BYTE)
  }
}

/// Allocation-free tuning strategy for one runtime.
///
/// The field values are derived once from a topology snapshot and then used to
/// build the driver, the event-loop tick and the blocking pool. They are
/// readable facts rather than a request log: [`crate::Topology`] drives the
/// derivation, and the runtime rewrites the fields the kernel or backend
/// rejected before reporting them through its own profile accessor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HardwareProfile {
  /// Base page the kernel maps and reclaims whole spans with.
  pub page_byte: u32,
  /// Alignment a direct or unbuffered transfer needs.
  pub io_align: u32,
  /// Logical CPUs whose physical core is a performance core.
  pub perf_cpu_cnt: usize,
  /// Logical CPUs whose physical core is an efficiency core.
  pub eff_cpu_cnt: usize,
  /// Distinct NUMA nodes the allowed CPUs span.
  pub numa_cnt: usize,
  /// Logical CPUs this process may run on.
  pub allowed_cpu_cnt: usize,
  /// Whether allocation should prefer the node of the first allowed CPU.
  pub numa_local: bool,
  /// Upper bound of blocking worker threads.
  pub max_blocking_thread: NonZeroUsize,
  /// Idle seconds after which a blocking worker exits.
  pub max_blocking_idle_s: u32,
  /// Spin steps before a backoff sequence yields.
  pub spin_limit: u32,
  /// Number of yield steps that follow the spin phase.
  ///
  /// This is a count rather than a last step index; the backoff constructor
  /// converts it so a four-core profile `(6, 5)` matches the measured default
  /// of six spins followed by five yields.
  pub yield_limit: u32,
  /// Submission queue depth.
  pub sq_cap: u32,
  /// Completion queue depth as a multiple of `sq_cap`.
  pub cq_mult: u32,
  /// How the event loop waits for completions.
  pub poll_mode: PollMode,
  /// Whether the network completion path uses NAPI polling.
  pub napi: bool,
  /// Socket busy-poll budget in microseconds.
  pub net_busy_poll_us: u32,
  /// Timer-wheel tick in nanoseconds.
  pub timer_tick_ns: NonZeroU64,
  /// Fair share of one user-space I/O class.
  pub io_share: u32,
  /// Per-class in-flight cost budget in bytes.
  pub max_inflight_cost: u64,
  /// Core count `hio_mesh` may preallocate for.
  pub mesh_core_cnt: usize,
}

impl HardwareProfile {
  /// Derives a profile from an allowed CPU snapshot and pure environment inputs.
  ///
  /// Every count is a function of `cpu_li` alone, so two calls with the same
  /// inputs are equal. An empty snapshot yields the conservative defaults: one
  /// blocking thread, a 64-entry ring and interrupt-driven waits.
  pub fn derive(cpu_li: &[CpuInfo], env: ProfileEnv) -> Self {
    let page_byte = env.page_byte.max(MIN_PAGE_BYTE);
    let allowed_cpu_cnt = cpu_li.len();
    let (perf_cpu_cnt, numa_cnt) = scan_cpu_li(cpu_li);
    let eff_cpu_cnt = allowed_cpu_cnt - perf_cpu_cnt;
    let yield_limit = yield_limit_for(allowed_cpu_cnt);
    let profile = Self {
      page_byte,
      io_align: page_byte,
      perf_cpu_cnt,
      eff_cpu_cnt,
      numa_cnt,
      allowed_cpu_cnt,
      numa_local: true,
      max_blocking_thread: max_blocking_thread_for(perf_cpu_cnt, allowed_cpu_cnt),
      max_blocking_idle_s: if allowed_cpu_cnt >= LARGE_CPU_CNT {
        LARGE_BLOCKING_IDLE_S
      } else {
        DEFAULT_BLOCKING_IDLE_S
      },
      spin_limit: DEFAULT_SPIN_LIMIT,
      yield_limit,
      sq_cap: base_sq_cap(allowed_cpu_cnt),
      cq_mult: PROFILE_CQ_MULT,
      poll_mode: PollMode::Interrupt,
      napi: false,
      net_busy_poll_us: 0,
      timer_tick_ns: DEFAULT_TIMER_TICK_NS,
      io_share: DEFAULT_IO_SHARE,
      max_inflight_cost: DEFAULT_MAX_INFLIGHT_COST,
      mesh_core_cnt: allowed_cpu_cnt,
    };
    profile.tuned(env.preset)
  }

  /// Derives a profile from a topology probe.
  #[inline]
  pub fn auto_from_topo<T: Topology>(topo: &T, env: ProfileEnv) -> Self {
    Self::derive(topo.allowed_cpu_li(), env)
  }

  /// Applies the resource side of `preset` to this profile.
  ///
  /// A preset only rewrites the resource fields, so a wait policy chosen
  /// explicitly through [`Self::with_poll_mode`] survives the call.
  pub fn with_preset(self, preset: ProfilePreset) -> Self {
    self.tuned(preset)
  }

  /// Selects whether allocation prefers the first allowed NUMA node.
  #[inline]
  pub const fn with_numa_local(mut self, numa_local: bool) -> Self {
    self.numa_local = numa_local;
    self
  }

  /// Sets the blocking worker bound.
  #[inline]
  pub const fn with_max_blocking_thread(mut self, max_thread: NonZeroUsize) -> Self {
    self.max_blocking_thread = max_thread;
    self
  }

  /// Sets the blocking worker idle timeout in seconds.
  #[inline]
  pub const fn with_max_blocking_idle_s(mut self, idle_s: u32) -> Self {
    self.max_blocking_idle_s = idle_s;
    self
  }

  /// Sets the backoff spin and yield depths.
  #[inline]
  pub const fn with_backoff(mut self, spin_limit: u32, yield_limit: u32) -> Self {
    self.spin_limit = spin_limit;
    self.yield_limit = yield_limit;
    self
  }

  /// Sets the submission queue depth.
  #[inline]
  pub const fn with_sq_cap(mut self, sq_cap: u32) -> Self {
    self.sq_cap = sq_cap;
    self
  }

  /// Sets the completion queue depth multiplier.
  #[inline]
  pub const fn with_cq_mult(mut self, cq_mult: u32) -> Self {
    self.cq_mult = cq_mult;
    self
  }

  /// Sets the completion wait mode.
  #[inline]
  pub const fn with_poll_mode(mut self, poll_mode: PollMode) -> Self {
    self.poll_mode = poll_mode;
    self
  }

  /// Selects kernel NAPI polling and its socket busy-poll budget.
  #[inline]
  pub const fn with_napi(mut self, napi: bool, net_busy_poll_us: u32) -> Self {
    self.napi = napi;
    self.net_busy_poll_us = net_busy_poll_us;
    self
  }

  /// Sets the timer-wheel tick in nanoseconds.
  #[inline]
  pub const fn with_timer_tick_ns(mut self, timer_tick_ns: NonZeroU64) -> Self {
    self.timer_tick_ns = timer_tick_ns;
    self
  }

  /// Sets the fair share of one user-space I/O class.
  #[inline]
  pub const fn with_io_share(mut self, io_share: u32) -> Self {
    self.io_share = io_share;
    self
  }

  /// Sets the per-class in-flight cost budget.
  #[inline]
  pub const fn with_max_inflight_cost(mut self, max_inflight_cost: u64) -> Self {
    self.max_inflight_cost = max_inflight_cost;
    self
  }

  /// Converts this profile into a driver configuration.
  ///
  /// Ring geometry and the wait policy come from the profile; the descriptor
  /// and batching choices of `base` are preserved so a caller that never set
  /// them keeps the backend defaults. An unset fixed-descriptor table
  /// (`fixed_fd_cap == 0`) derives a non-zero default from the topology,
  /// because a zero table would leave the whole fixed-descriptor fast path
  /// dead while the backend still promises the capability; an explicit
  /// environment or builder choice always wins.
  #[inline]
  pub const fn to_driver_cfg(&self, base: DriverCfg) -> DriverCfg {
    let fixed_fd_cap = if base.fixed_fd_cap == 0 {
      base_fixed_fd_cap(self.allowed_cpu_cnt)
    } else {
      base.fixed_fd_cap
    };
    base
      .with_sq_cap(self.sq_cap)
      .with_cq_mult(self.cq_mult)
      .with_fixed_fd_cap(fixed_fd_cap)
      .with_poll_mode(self.poll_mode)
      .with_napi(self.napi)
      .with_net_busy_poll_us(self.net_busy_poll_us)
  }

  /// Applies the resource fields of one preset.
  fn tuned(mut self, preset: ProfilePreset) -> Self {
    let base_sq_cap = base_sq_cap(self.allowed_cpu_cnt);
    self.sq_cap = match preset {
      ProfilePreset::Balanced | ProfilePreset::Latency => base_sq_cap,
      ProfilePreset::Throughput => base_sq_cap.saturating_mul(2).min(MAX_SQ_CAP),
      ProfilePreset::LowMemory => (base_sq_cap / 2).max(MIN_SQ_CAP),
    };
    let base_thread = max_blocking_thread_for(self.perf_cpu_cnt, self.allowed_cpu_cnt);
    self.max_blocking_thread = match preset {
      ProfilePreset::LowMemory => nonzero_usize(base_thread.get() / 2),
      _ => base_thread,
    };
    self.io_share = match preset {
      ProfilePreset::Throughput => THROUGHPUT_IO_SHARE,
      ProfilePreset::LowMemory => LOW_MEMORY_IO_SHARE,
      ProfilePreset::Balanced | ProfilePreset::Latency => DEFAULT_IO_SHARE,
    };
    self.max_inflight_cost = match preset {
      ProfilePreset::Balanced => DEFAULT_MAX_INFLIGHT_COST,
      ProfilePreset::Latency => LATENCY_MAX_INFLIGHT_COST,
      ProfilePreset::Throughput => THROUGHPUT_MAX_INFLIGHT_COST,
      ProfilePreset::LowMemory => LOW_MEMORY_MAX_INFLIGHT_COST,
    };
    self.timer_tick_ns = match preset {
      ProfilePreset::Latency => LATENCY_TIMER_TICK_NS,
      ProfilePreset::Balanced | ProfilePreset::Throughput | ProfilePreset::LowMemory => {
        DEFAULT_TIMER_TICK_NS
      }
    };
    self
  }
}

impl Default for HardwareProfile {
  #[inline]
  fn default() -> Self {
    Self::derive(&[], ProfileEnv::default())
  }
}

/// Ring depth derived from the allowed CPU count.
fn base_sq_cap(allowed_cpu_cnt: usize) -> u32 {
  let slot_cnt = allowed_cpu_cnt
    .max(1)
    .saturating_mul(SQ_SLOT_PER_CPU)
    .next_power_of_two();
  slot_cnt.clamp(MIN_SQ_CAP as usize, MAX_SQ_CAP as usize) as u32
}

/// Fixed-descriptor slots reserved per allowed CPU in the derived default.
const FIXED_FD_SLOT_PER_CPU: usize = 64;

/// Smallest fixed-descriptor table a profile derives.
const MIN_FIXED_FD_CAP: usize = 1024;

/// Largest fixed-descriptor table a profile derives.
const MAX_FIXED_FD_CAP: usize = 4096;

/// Fixed-descriptor table size derived from the allowed CPU count.
///
/// Every adopted descriptor holds one slot for its whole life, so the table
/// must cover a busy loop without growing with every churn cycle; the bound
/// stays well below the kernel's `IORING_MAX_FIXEDBUFS` (32 Ki) limit. The
/// body avoids `Ord::min`/`max` so the caller can stay a `const fn`.
const fn base_fixed_fd_cap(allowed_cpu_cnt: usize) -> u32 {
  let slot_cnt = allowed_cpu_cnt.saturating_mul(FIXED_FD_SLOT_PER_CPU);
  if slot_cnt < MIN_FIXED_FD_CAP {
    MIN_FIXED_FD_CAP as u32
  } else if slot_cnt > MAX_FIXED_FD_CAP {
    MAX_FIXED_FD_CAP as u32
  } else {
    slot_cnt as u32
  }
}

/// Blocking worker bound derived from the performance core and allowed CPU count.
fn max_blocking_thread_for(perf_cpu_cnt: usize, allowed_cpu_cnt: usize) -> NonZeroUsize {
  if allowed_cpu_cnt <= 2 {
    return NonZeroUsize::MIN;
  }
  let upper = MAX_BLOCKING_THREAD.min(allowed_cpu_cnt).max(1);
  nonzero_usize(perf_cpu_cnt.max(1).clamp(1, upper))
}

/// Clamps a derived count to at least one.
const fn nonzero_usize(value: usize) -> NonZeroUsize {
  match NonZeroUsize::new(value) {
    Some(nonzero) => nonzero,
    None => NonZeroUsize::MIN,
  }
}

/// Yield depth derived from the allowed CPU count.
///
/// Five yields after the spin phase is the measured optimum on every host of
/// the four-host bench matrix (`issue/done/098`, second and third A/B rounds);
/// SMT siblings never shortened it there, so the sibling shape does not tune
/// this depth. Above [`YIELD_DEEP_MAX_CPU_CNT`] a contended worker parks
/// instead of spending a whole core on yields.
fn yield_limit_for(allowed_cpu_cnt: usize) -> u32 {
  if allowed_cpu_cnt <= YIELD_DEEP_MAX_CPU_CNT {
    5
  } else {
    1
  }
}

/// 64-bit words of the stack bitmap used to count distinct topology keys.
const DISTINCT_SLOT_WORD_CNT: usize = 8;

/// Counts perf CPUs and distinct NUMA nodes in one pass over `cpu_li`
/// without touching the heap.
///
/// Each distinct set keeps the exact confirmation-scan scheme of the former
/// `distinct_cnt` helper: a set bit only means "possibly seen", so a repeated
/// or colliding key is confirmed by a linear scan of the earlier entries. The
/// count stays exact even when two different keys collide in the bitmap, and a
/// synthetic topology derives the same profile a heap table would. The scan
/// only runs for a repeated or colliding key and the topology array is small,
/// so the allocation-free form costs no measurable startup time.
fn scan_cpu_li(cpu_li: &[CpuInfo]) -> (usize, usize) {
  let mask = DISTINCT_SLOT_WORD_CNT * u64::BITS as usize - 1;
  let mut numa_slot_li = [0u64; DISTINCT_SLOT_WORD_CNT];
  let mut perf_cnt = 0;
  let mut numa_cnt = 0;
  for (idx, cpu) in cpu_li.iter().enumerate() {
    perf_cnt += usize::from(cpu.kind == CoreKind::Perf);
    let numa = cpu.numa;
    let pos = NumaId::index(numa) & mask;
    let word = &mut numa_slot_li[pos / u64::BITS as usize];
    let bit = 1u64 << (pos % u64::BITS as usize);
    let maybe_seen = *word & bit != 0;
    *word |= bit;
    if !maybe_seen || !cpu_li[..idx].iter().any(|prev| prev.numa == numa) {
      numa_cnt += 1;
    }
  }
  (perf_cnt, numa_cnt)
}
