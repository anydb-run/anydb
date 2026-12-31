//! Topology-aware exponential spin/yield backoff for lock-free contention.

use core::{
  hint::spin_loop,
  sync::atomic::{AtomicU64, Ordering},
};
#[cfg(feature = "std")]
use std::thread;

#[cfg(feature = "spin-stats")]
use crate::spin_stat::{record_snooze, record_spin, record_yield};

/// Sentinel bit marking an initialized packed configuration word.
const INIT_BIT: u64 = 1u64 << 63;

/// Highest spin limit that still fits beside [`INIT_BIT`] in a packed word.
///
/// A larger spin limit would set bit 63 and collide with the initialization
/// sentinel, so [`unpack_cfg`] would silently truncate it.
const SPIN_LIMIT_MAX: u32 = u32::MAX >> 1;

/// Caps a spin limit at [`SPIN_LIMIT_MAX`] so a packed word can never truncate
/// it silently.
#[inline]
const fn clamp_spin(spin_limit: u32) -> u32 {
  if spin_limit > SPIN_LIMIT_MAX {
    SPIN_LIMIT_MAX
  } else {
    spin_limit
  }
}

/// Spin and yield thresholds governing [`Backoff`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffCfg {
  /// Spin steps (`2^step` pauses) before the sequence starts yielding.
  spin_limit: u32,
  /// Last step index of the sequence: [`Backoff::is_done`] turns true once the
  /// step passes it, so the sequence runs `yield_limit + 1` steps in total.
  yield_limit: u32,
}

impl BackoffCfg {
  /// Builds an explicit backoff configuration, clamping `spin_limit` to the
  /// packed-word limit.
  #[inline]
  pub const fn new(spin_limit: u32, yield_limit: u32) -> Self {
    Self {
      spin_limit: clamp_spin(spin_limit),
      yield_limit,
    }
  }

  /// Builds a configuration from a hardware profile's spin and yield counts.
  ///
  /// A profile reports the *count* of yield steps after the spin phase, whereas
  /// [`Self::yield_limit`] is the last step index of the whole sequence. The
  /// conversion lives here so [`Backoff::with_profile`] and a caller that
  /// installs the process-wide configuration share one rule: a four-core
  /// profile `(6, 5)` becomes five yields after six spins, and a `(6, 1)`
  /// profile still yields once. With no profile yield step the sequence ends on
  /// its final spin step, and a `(0, 0)` profile degenerates to one yielding
  /// step.
  #[inline]
  pub const fn with_profile(spin_limit: u32, yield_limit: u32) -> Self {
    let spin_limit = clamp_spin(spin_limit);
    let last = if yield_limit == 0 {
      spin_limit.saturating_sub(1)
    } else {
      spin_limit.saturating_add(yield_limit).saturating_sub(1)
    };
    Self {
      spin_limit,
      yield_limit: last,
    }
  }

  /// Spin steps before the sequence starts yielding.
  #[inline]
  pub const fn spin_limit(&self) -> u32 {
    self.spin_limit
  }

  /// Last step index of the sequence.
  #[inline]
  pub const fn yield_limit(&self) -> u32 {
    self.yield_limit
  }
}

/// Cached packed `(INIT_BIT | spin_limit << 32 | yield_limit)` configuration.
static GLOBAL_CFG: AtomicU64 = AtomicU64::new(0);

#[inline]
const fn pack_cfg(cfg: BackoffCfg) -> u64 {
  INIT_BIT | ((cfg.spin_limit as u64) << 32) | (cfg.yield_limit as u64)
}

#[inline]
const fn unpack_cfg(raw: u64) -> BackoffCfg {
  let spin_limit = ((raw & !INIT_BIT) >> 32) as u32;
  let yield_limit = raw as u32;
  BackoffCfg {
    spin_limit,
    yield_limit,
  }
}

/// Spin steps before the default backoff starts yielding, shared by the arch configs.
#[cfg(not(miri))]
const SPIN_LIMIT: u32 = 6;
/// Yield steps after the spin phase, shared by the arch configs.
#[cfg(not(miri))]
const YIELD_STEP_CNT: u32 = 5;
/// Last step index of the default budget: [`SPIN_LIMIT`] spins, then
/// [`YIELD_STEP_CNT`] yields.
#[cfg(not(miri))]
const YIELD_LIMIT: u32 = SPIN_LIMIT + YIELD_STEP_CNT - 1;

#[inline]
fn arch_default_cfg() -> BackoffCfg {
  #[cfg(miri)]
  {
    BackoffCfg::new(1, 2)
  }
  #[cfg(all(
    not(miri),
    any(
      target_arch = "x86_64",
      target_arch = "x86",
      target_arch = "aarch64",
      target_arch = "arm64ec",
    )
  ))]
  {
    // Five yield steps: a busy hand-off beats a park/wake pair, and a `yield`
    // is cheap on both architectures. A full bounded queue's producers gain
    // more from yielding to each other than from parking, which costs the
    // consumer a wake syscall per message (x86, 4-core host: `mpsc8_b100`
    // 440 -> 325ns, `mpsc16_b100` 1183 -> 864ns, at the cost of up to about 14%
    // on the MPMC fan-out scenes; ARM64, 6-core host: geomean -6.5% / -10%,
    // `multiplex4` -21% / -27%, `spsc_one` -12% / -42%).
    BackoffCfg::new(SPIN_LIMIT, YIELD_LIMIT)
  }
  #[cfg(all(
    not(miri),
    not(any(
      target_arch = "x86_64",
      target_arch = "x86",
      target_arch = "aarch64",
      target_arch = "arm64ec",
    ))
  ))]
  {
    BackoffCfg::new(4, 8)
  }
}

#[cfg(feature = "std")]
#[inline]
fn probe_default_cfg() -> BackoffCfg {
  let cpu_cnt = thread::available_parallelism()
    .map(usize::from)
    .unwrap_or(1);
  if cpu_cnt <= 1 {
    BackoffCfg::new(0, 1)
  } else {
    arch_default_cfg()
  }
}

/// Without an OS there is no parallelism probe: take the architecture default,
/// and let a single-core caller override it through [`set_cfg`].
#[cfg(not(feature = "std"))]
#[inline]
fn probe_default_cfg() -> BackoffCfg {
  arch_default_cfg()
}

/// Hands the CPU to another thread under `std`, or spins under `no_std`.
#[cfg(feature = "std")]
#[inline]
fn yield_thread() {
  thread::yield_now();
}

/// Hands the CPU to another thread under `std`, or spins under `no_std`.
#[cfg(not(feature = "std"))]
#[inline]
fn yield_thread() {
  spin_loop();
}

/// Overrides the lazily detected process-wide [`BackoffCfg`].
pub fn set_cfg(cfg: BackoffCfg) {
  GLOBAL_CFG.store(pack_cfg(cfg), Ordering::Release);
}

/// Returns the active [`BackoffCfg`], detecting hardware parallelism lazily on first call.
#[inline]
pub fn active_cfg() -> BackoffCfg {
  let raw = GLOBAL_CFG.load(Ordering::Acquire);
  if raw != 0 {
    return unpack_cfg(raw);
  }
  let probed = probe_default_cfg();
  let packed = pack_cfg(probed);
  match GLOBAL_CFG.compare_exchange(0, packed, Ordering::AcqRel, Ordering::Acquire) {
    Ok(_) => probed,
    Err(existing) => unpack_cfg(existing),
  }
}

/// Lower bound on the yield budget of a selector wait: one sweep over several
/// streams costs more than one queue probe, so a selector keeps four yield
/// steps even when a custom config lowers the global budget below that.
const SELECTOR_YIELD_FLOOR: u32 = 9;

/// Adaptive exponential backoff state machine.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
  step: u32,
  cfg: BackoffCfg,
}

impl Backoff {
  /// Starts a fresh backoff sequence using the lazily detected topology config.
  #[inline]
  pub fn new() -> Self {
    Self {
      step: 0,
      cfg: active_cfg(),
    }
  }

  /// Starts a fresh backoff sequence with an explicit [`BackoffCfg`].
  #[inline]
  pub const fn with_cfg(cfg: BackoffCfg) -> Self {
    Self { step: 0, cfg }
  }

  /// Starts a fresh backoff sequence with the depths of a hardware profile.
  ///
  /// [`Backoff::new`] keeps its lazily detected defaults; this constructor is
  /// the bridge from [`hio_trait::HardwareProfile::spin_limit`] and
  /// [`hio_trait::HardwareProfile::yield_limit`] and never changes the global
  /// configuration. [`BackoffCfg::with_profile`] converts the profile's yield
  /// count into the sequence's last step index, so a four-core profile
  /// `(6, 5)` yields five times, matching [`Backoff::new`]'s measured default.
  #[inline]
  pub const fn with_profile(spin_limit: u32, yield_limit: u32) -> Self {
    Self {
      step: 0,
      cfg: BackoffCfg::with_profile(spin_limit, yield_limit),
    }
  }

  /// Starts the backoff of a selector's blocking wait, which keeps a yield
  /// floor even when a custom config lowers the global budget.
  #[inline]
  pub fn for_selector_wait() -> Self {
    let mut cfg = active_cfg();
    // A single-core config spins not at all and is already at its shortest
    // budget: extending it would only delay the deadline check.
    if cfg.spin_limit > 0 {
      cfg.yield_limit = cfg.yield_limit.max(SELECTOR_YIELD_FLOOR);
    }
    Self { step: 0, cfg }
  }

  /// Builds a pure-spin backoff for lock-free ring contention without loading `GLOBAL_CFG`.
  #[inline]
  pub(crate) const fn ring_spin(same_core: bool) -> Self {
    Self::with_cfg(if same_core {
      BackoffCfg::new(1, 1)
    } else {
      BackoffCfg::new(6, 6)
    })
  }

  /// Spins locally with exponential CPU pause hints without yielding the OS thread.
  #[inline]
  pub fn spin(&mut self) {
    let shift = self.step.min(self.cfg.spin_limit).min(10);
    let pause_cnt = 1u32 << shift;
    #[cfg(feature = "spin-stats")]
    record_spin(pause_cnt);
    for _ in 0..pause_cnt {
      spin_loop();
    }
    if self.step < self.cfg.spin_limit {
      self.step += 1;
    }
  }

  /// Spins up to `spin_limit`, then yields the OS thread up to `yield_limit`.
  ///
  /// Past the budget it keeps yielding without advancing the step, so a caller
  /// loop that does not test [`Self::is_done`] still makes progress.
  #[inline]
  pub fn snooze(&mut self) {
    #[cfg(feature = "spin-stats")]
    record_snooze();
    if self.step < self.cfg.spin_limit {
      let shift = self.step.min(10);
      let pause_cnt = 1u32 << shift;
      #[cfg(feature = "spin-stats")]
      record_spin(pause_cnt);
      for _ in 0..pause_cnt {
        spin_loop();
      }
    } else {
      #[cfg(feature = "spin-stats")]
      record_yield();
      yield_thread();
    }
    if self.step <= self.cfg.yield_limit {
      self.step += 1;
    }
  }

  /// Explicitly yields the current thread timeslice and advances one step.
  #[inline]
  pub fn yield_now(&mut self) {
    yield_thread();
    if self.step <= self.cfg.yield_limit {
      self.step += 1;
    }
  }

  /// True once `snooze`/`yield_now` has reached the configured contention budget.
  #[inline]
  pub const fn is_done(&self) -> bool {
    self.step > self.cfg.yield_limit
  }

  /// Resets contention step counter back to zero.
  #[inline]
  pub const fn reset(&mut self) {
    self.step = 0;
  }

  /// Sets the contention step directly (e.g. for SPSC boundary batching).
  #[inline]
  pub const fn set_step(&mut self, step: u32) {
    self.step = step;
  }
}

impl Default for Backoff {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Advances a lazily created backoff by one spin step; kept off the inlined path.
#[cold]
#[inline(never)]
pub(crate) fn spin_lazy(backoff: &mut Option<Backoff>) {
  backoff.get_or_insert_with(Backoff::new).spin();
}

/// Advances a lazily created backoff by one yield step; kept off the inlined path.
#[cold]
#[inline(never)]
pub(crate) fn snooze_lazy(backoff: &mut Option<Backoff>) {
  backoff.get_or_insert_with(Backoff::new).snooze();
}
