//! Single-core `!Send` asynchronous control primitives for `hio`.
//!
//! Covers jittered exponential backoff, keyed sliding-window rate limiting,
//! monotonic deadline checks, single-flight request coalescing, and futures
//! raced against an abort signal and a deadline, without atomic
//! synchronization or cross-thread overhead.

mod backoff;
mod clock;
mod cooldown;
mod deadline;
#[cfg(feature = "rt")]
mod deadline_instant;
#[cfg(feature = "rt")]
mod flight;
#[cfg(feature = "rt")]
mod guard;
mod lru_slot;
#[cfg(feature = "rt")]
mod race;
mod rate;
mod throttle;

#[cfg(feature = "rt")]
pub use backoff::{AbortableBackoff, cas_backoff_wait, cas_backoff_wait_ns, retry_cas_with};
pub use backoff::{
  BackoffErr, BackoffPlan, BackoffResult, BackoffState, CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US,
  ExpBackoff, bps_jitter_us, cas_backoff_dur, clamp_backoff_wait, equal_jitter_us,
  plan_backoff_wait,
};
pub use clock::{Clock, MockClock};
#[cfg(feature = "rt")]
pub use clock::{ExecClock, now_instant};
pub use cooldown::{CooldownEntry, DEFAULT_COOLDOWN_MAX_KEYS, KeyedCooldown};
pub use crypto_base::{SPLITMIX_GAMMA, splitmix64};
pub use deadline::{DeadlineElapsed, DeadlineNs, min_nonzero_3, min_nonzero_4, smaller_nonzero};
#[cfg(feature = "rt")]
pub use deadline_instant::DeadlineCheck;
#[cfg(feature = "rt")]
pub use flight::{DEFAULT_FLIGHT_MAX_KEYS, FlightLead, SingleFlight};
#[cfg(feature = "rt")]
pub use guard::{Guarded, GuardedOut};
#[cfg(feature = "rt")]
pub use race::{INLINE_RACE_SLOTS, RaceBudgetOutcome, race_slice, race_slice_budget};
pub use rate::{DEFAULT_MAX_KEYS, WindowRateLimiter};
pub use throttle::ByteThrottle;
