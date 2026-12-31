//! Minimal event-loop and platform contract.
//!
//! A backend plugs into the rest of hio by naming three associated types on
//! [`Platform`]: the topology probe, the remote wake handle and the event loop
//! driver. Everything above this layer, from file I/O to the whole protocol
//! stack, is written against [`IoDriver`] alone, so a program that only reads
//! files never pulls a socket layer or a helper pool into its driver.
//!
//! The driver is reference counted on purpose: it belongs to exactly one core
//! thread and is never shared. Only clones of [`RemoteWake`] cross a thread
//! boundary, which is why [`Platform::new_driver`] hands the wake handle out
//! beside the `Rc`-owned driver instead of hiding it inside.

use alloc::rc::Rc;
use core::{error::Error, fmt, time::Duration};

use crate::{Cap, IoResult, ReactorKind, RemoteWake, Topology};

/// Default entries in the submission queue.
const SQ_CAP: u32 = 256;
/// Default completion queue depth, as a multiple of the submission queue.
const CQ_MULT: u32 = 2;

/// Ordered setup capability tiers of a completion loop.
///
/// [`SetupTier::Auto`] asks the backend to start at the highest tier it can
/// build and degrade one step at a time; an explicit variant starts the same
/// fallback chain at that tier. [`SetupTier::fallback_li`] is the pure,
/// allocation-free chain the backends use, highest capability first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SetupTier {
  /// Probe from the highest available tier and fall back downwards.
  #[default]
  Auto,
  /// Deferred taskrun with a caller-provided submission array and caller-provided
  /// ring memory.
  SingleIssuer,
  /// Deferred taskrun with caller-provided ring memory; the kernel still
  /// allocates the submission array.
  Taskrun,
  /// Deferred taskrun over the kernel-mapped ring and submission array.
  TaskrunNoSqarray,
  /// Cooperative taskrun, for kernels without deferred taskrun.
  Portable,
}

/// Fallback chain of each starting tier, in highest-capability-first order.
///
/// Every chain is materialized as a whole so [`SetupTier::fallback_li`] stays a
/// `const fn`; slicing a table is not const-stable yet.
const FALLBACK_LI: [&[SetupTier]; 4] = [
  &[
    SetupTier::SingleIssuer,
    SetupTier::Taskrun,
    SetupTier::TaskrunNoSqarray,
    SetupTier::Portable,
  ],
  &[
    SetupTier::Taskrun,
    SetupTier::TaskrunNoSqarray,
    SetupTier::Portable,
  ],
  &[SetupTier::TaskrunNoSqarray, SetupTier::Portable],
  &[SetupTier::Portable],
];

impl SetupTier {
  /// Fallback chain starting at this tier, highest capability first.
  ///
  /// [`SetupTier::Auto`] returns the whole chain, while an explicit tier drops
  /// every higher step so a caller can pin a ceiling. The chain never contains
  /// [`SetupTier::Auto`] and never repeats a tier.
  pub const fn fallback_li(self) -> &'static [SetupTier] {
    let start = match self {
      Self::Auto | Self::SingleIssuer => 0,
      Self::Taskrun => 1,
      Self::TaskrunNoSqarray => 2,
      Self::Portable => 3,
    };
    FALLBACK_LI[start]
  }
}

/// How a completion loop spends CPU while it waits for work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PollMode {
  /// Park in the kernel until a completion, a wake-up or a signal arrives.
  #[default]
  Interrupt,
  /// Reap completions from user space for `us` microseconds before parking.
  BusyPoll {
    /// User-space busy-poll budget in microseconds; must be non-zero.
    us: u32,
  },
  /// Let a kernel submission-polling thread reap completions.
  SqPoll {
    /// Idle microseconds before the kernel polling thread sleeps; non-zero.
    idle_us: u32,
  },
  /// Poll the completion queue from the submission path (`O_DIRECT` files).
  IoPoll,
}

impl PollMode {
  /// Whether this mode keeps the calling thread polling user space.
  #[inline]
  pub const fn is_busy_poll(self) -> bool {
    matches!(self, Self::BusyPoll { .. })
  }

  /// Whether this mode needs an in-kernel polling thread.
  #[inline]
  pub const fn is_sq_poll(self) -> bool {
    matches!(self, Self::SqPoll { .. })
  }
}

/// Reason a [`DriverCfg`] cannot be handed to a backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverCfgError {
  /// A submission queue needs at least one slot.
  ZeroSqCap,
  /// A completion queue needs at least one slot.
  ZeroCqMult,
  /// `BusyPoll` needs a non-zero microsecond budget.
  ZeroBusyPollUs,
  /// `SqPoll` needs a non-zero idle budget.
  ZeroSqPollIdleUs,
  /// `IoPoll` polls file completions and cannot combine with NAPI.
  IoPollWithNapi,
}

impl fmt::Display for DriverCfgError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::ZeroSqCap => "submission queue capacity must be non-zero",
      Self::ZeroCqMult => "completion queue multiplier must be non-zero",
      Self::ZeroBusyPollUs => "busy-poll budget must be non-zero",
      Self::ZeroSqPollIdleUs => "submission-poll idle budget must be non-zero",
      Self::IoPollWithNapi => "I/O polling cannot combine with NAPI",
    };
    f.write_str(msg)
  }
}

impl Error for DriverCfgError {}

/// Capacities and polling policy of one completion-based event loop.
///
/// The fields describe ring geometry and wait policy rather than platform
/// behaviour, so one value configures every backend and this crate needs no
/// platform gate. [`DriverCfg::validate`] rejects combinations a backend cannot
/// honour before it allocates a single ring page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriverCfg {
  /// Entries in the submission queue.
  pub sq_cap: u32,
  /// Depth of the completion queue as a multiple of `sq_cap`.
  ///
  /// Above one, the extra room absorbs completions that arrive while the loop
  /// is busy, so a full submission queue cannot stall reaping.
  pub cq_mult: u32,
  /// Slots reserved for directly registered file descriptors.
  ///
  /// Zero disables fixed descriptor registration, and a backend then falls
  /// back to submitting descriptors with every operation.
  pub fixed_fd_cap: u32,
  /// Submit every queued operation on a loop turn instead of batching.
  ///
  /// Batching lowers the syscall count under load; submitting all lowers
  /// latency and keeps the completion order closer to the submission order.
  pub submit_all: bool,
  /// Open a file path in the submitting thread instead of submitting a ring
  /// entry.
  ///
  /// A local lookup answers in a few microseconds, so the inline call saves the
  /// submit/park round trip of the ring. A backend retires the inline path on
  /// the loop once a lookup took long enough to suggest a network file system,
  /// and a caller that must keep every open asynchronous can disable it here.
  /// Backends without a native asynchronous open ignore the flag.
  pub inline_open: bool,
  /// Complete a small buffered transfer in the submitting thread when the file
  /// system proves it cannot sleep.
  ///
  /// The probe costs one extra system call when it misses, so a backend retires
  /// it per handle once transfers keep missing. A caller that must keep every
  /// transfer asynchronous, or that exercises cancellation of in-flight entries,
  /// disables it here.
  pub inline_probe: bool,
  /// Setup capability tier the backend should build.
  pub setup_tier: SetupTier,
  /// How the loop waits for completions.
  pub poll_mode: PollMode,
  /// Whether the network completion path uses kernel NAPI polling.
  ///
  /// Off by default; a backend may clear it when the kernel rejects the
  /// registration, and the effective value is read back through
  /// [`crate::IoDriver::cap`].
  pub napi: bool,
  /// Network busy-poll budget in microseconds.
  ///
  /// A readiness backend applies it to its sockets as `SO_BUSY_POLL`, while a
  /// completion backend passes it to its NAPI registration. The driver reports
  /// zero when no such poll is in force.
  pub net_busy_poll_us: u32,
}

impl DriverCfg {
  /// Default ring: 256 submission slots, a completion queue twice as deep, no
  /// fixed descriptor slots, submit-all enabled, automatic setup tier and
  /// interrupt-driven waits.
  #[inline]
  pub const fn new() -> Self {
    Self {
      sq_cap: SQ_CAP,
      cq_mult: CQ_MULT,
      fixed_fd_cap: 0,
      submit_all: true,
      inline_open: true,
      inline_probe: true,
      setup_tier: SetupTier::Auto,
      poll_mode: PollMode::Interrupt,
      napi: false,
      net_busy_poll_us: 0,
    }
  }

  /// Sets the submission queue depth.
  #[inline]
  pub const fn with_sq_cap(mut self, sq_cap: u32) -> Self {
    self.sq_cap = sq_cap;
    self
  }

  /// Sets the completion queue depth as a multiple of the submission queue.
  #[inline]
  pub const fn with_cq_mult(mut self, cq_mult: u32) -> Self {
    self.cq_mult = cq_mult;
    self
  }

  /// Sets the number of directly registered descriptor slots.
  #[inline]
  pub const fn with_fixed_fd_cap(mut self, fixed_fd_cap: u32) -> Self {
    self.fixed_fd_cap = fixed_fd_cap;
    self
  }

  /// Selects whether every queued operation is submitted on a loop turn.
  #[inline]
  pub const fn with_submit_all(mut self, submit_all: bool) -> Self {
    self.submit_all = submit_all;
    self
  }

  /// Selects whether a file open may run in the submitting thread.
  #[inline]
  pub const fn with_inline_open(mut self, inline_open: bool) -> Self {
    self.inline_open = inline_open;
    self
  }

  /// Selects whether a buffered transfer may complete in the submitting thread.
  #[inline]
  pub const fn with_inline_probe(mut self, inline_probe: bool) -> Self {
    self.inline_probe = inline_probe;
    self
  }

  /// Selects the setup capability tier the backend should build.
  #[inline]
  pub const fn with_setup_tier(mut self, setup_tier: SetupTier) -> Self {
    self.setup_tier = setup_tier;
    self
  }

  /// Selects how the loop waits for completions.
  #[inline]
  pub const fn with_poll_mode(mut self, poll_mode: PollMode) -> Self {
    self.poll_mode = poll_mode;
    self
  }

  /// Selects whether the network completion path uses kernel NAPI polling.
  #[inline]
  pub const fn with_napi(mut self, napi: bool) -> Self {
    self.napi = napi;
    self
  }

  /// Sets the socket busy-poll budget in microseconds.
  #[inline]
  pub const fn with_net_busy_poll_us(mut self, us: u32) -> Self {
    self.net_busy_poll_us = us;
    self
  }

  /// Rejects a geometry or polling combination no backend can honour.
  ///
  /// The check is pure and allocation-free, so a builder can reject a bad
  /// configuration before it probes a kernel or pins a thread.
  pub const fn validate(&self) -> Result<(), DriverCfgError> {
    if self.sq_cap == 0 {
      return Err(DriverCfgError::ZeroSqCap);
    }
    if self.cq_mult == 0 {
      return Err(DriverCfgError::ZeroCqMult);
    }
    match self.poll_mode {
      PollMode::BusyPoll { us: 0 } => return Err(DriverCfgError::ZeroBusyPollUs),
      PollMode::SqPoll { idle_us: 0 } => {
        return Err(DriverCfgError::ZeroSqPollIdleUs);
      }
      PollMode::IoPoll if self.napi => return Err(DriverCfgError::IoPollWithNapi),
      _ => {}
    }
    Ok(())
  }
}

impl Default for DriverCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Driver handle and its matching wake handle.
///
/// Returned by [`Platform::new_driver`], which keeps the pair in one type so
/// every backend reports the same construction contract.
pub type DriverPair<D> = (Rc<D>, <D as IoDriver>::Wake);

/// One operating-system backend, chosen once when the runtime starts.
///
/// Apart from the two entry points below, every capability a backend offers is
/// reached through [`Topology`], [`RemoteWake`] and [`IoDriver`]; this trait
/// itself only creates them and names their relationship.
pub trait Platform: Sized + 'static {
  /// Topology probe of this backend.
  type Topo: Topology;

  /// Handle that interrupts this backend's loop from another thread.
  type Wake: RemoteWake;

  /// Event loop driver, owned by one core thread.
  type Driver: IoDriver<Wake = Self::Wake>;

  /// Discovers the hardware topology of the machine as this process sees it.
  fn probe_topo() -> IoResult<Self::Topo>;

  /// Creates the loop driver together with a wake handle for the same loop.
  ///
  /// The driver comes back in an `Rc` because it must stay on the thread that
  /// created it; the wake handle is the only part meant to be cloned onto other
  /// threads.
  fn new_driver(cfg: &DriverCfg) -> IoResult<DriverPair<Self::Driver>>;
}

/// Event loop operations driven by a single core thread.
pub trait IoDriver: 'static {
  /// Handle that interrupts this loop from another thread.
  type Wake: RemoteWake;

  /// Capabilities this backend promises at compile time.
  ///
  /// The default claims only the mock reactor with no optional capability, so a
  /// backend that has not been wired yet keeps compiling and no caller reads a
  /// feature the backend cannot deliver.
  const CAP: Cap = Cap::new(ReactorKind::Mock);

  /// Effective capabilities of this driver after runtime probing.
  ///
  /// A backend overrides [`Self::cap`] when its promise differs from the
  /// detected value, for example after an opcode probe degrades the reactor.
  #[inline]
  fn cap(&self) -> Cap {
    Self::CAP
  }

  /// Submits queued operations without blocking.
  ///
  /// How much of the queue goes out per call follows the driver's
  /// [`DriverCfg::submit_all`] choice: all of it, or one batch. Returns how many
  /// operations were handed to the kernel.
  fn flush_submit(&self) -> IoResult<usize>;

  /// Submits what is queued, then waits for completions.
  ///
  /// `None` waits until a completion, a wake-up or a signal arrives; `Some`
  /// bounds the wait. Returns how many completions were harvested.
  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize>;

  /// Runs the idle reclamation hook, expected about once per second.
  ///
  /// The default is a no-op: a backend without idle caches has nothing to give
  /// back, and a loop that never idles must not pay for the call.
  #[inline]
  fn reclaim_idle(&self) {}

  /// Reports whether this driver currently holds dirty caches or pooled buffers
  /// that require periodic reclamation.
  ///
  /// This is dynamic runtime state, not a static [`Cap`]: a backend that
  /// supports reclamation still answers `false` while every cache is clean.
  /// Backends that return `false` allow non-blocking UI step loops to suppress
  /// idle 1 Hz wakeup timers.
  #[inline]
  fn has_dirty_reclaim(&self) -> bool {
    false
  }

  /// Returns the platform-neutral kernel loop handle for external multiplexing, if any.
  #[inline]
  fn raw_poll_handle(&self) -> Option<usize> {
    None
  }

  /// Handle that interrupts this loop from any thread.
  fn local_wake(&self) -> Self::Wake;
}
