[![crates.io](https://img.shields.io/crates/v/hio_ctrl.svg)](https://crates.io/crates/hio_ctrl) [![docs.rs](https://img.shields.io/docsrs/hio_ctrl)](https://docs.rs/crate/hio_ctrl) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# hio_ctrl

Single-core asynchronous control primitives: exponential backoff, sliding-window rate limiting, single-flight merging, deadline checks, and racing a future against both an abort signal and a deadline.

Designed entirely for thread-isolated, `!Send` core runtimes: no atomic operations, no cross-core synchronization overhead.

- [Racing](#racing)
- [Exponential backoff](#exponential-backoff)
- [Sliding-window rate limiting](#sliding-window-rate-limiting)
- [Single-flight merging](#single-flight-merging)
- [Deadline checks](#deadline-checks)

## Racing

`Guarded` places a future, an optional `AbortToken`, and an optional deadline into the same state machine. Each wake-up polls the internal future only once; only while it remains pending does it check the abort signal and timer in turn, so no cloning or boxing of the internal future is needed.

- `Guarded::new`: Returns `GuardedOut::Expired(())` when the deadline expires.
- `Guarded::tagged`: The deadline carries a tag that is returned unchanged on expiry, letting callers distinguish deadline kinds such as statements and transactions.
- If the internal future completes first, `GuardedOut::Done` is returned; if the abort signal fires first, `GuardedOut::Aborted` is returned.
- An already-aborted token or an already-passed deadline is reported on the first poll, after the internal future has been polled once.
- When neither signal is provided, the race is equivalent to the inner future itself.

```rust
use core::future::pending;
use std::time::{Duration, Instant};

use hio_ctrl::{Guarded, GuardedOut};
use hio_sync::AbortSource;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
  Statement,
  Transaction,
}

let src = AbortSource::new();
let token = src.token();

// A ready future beats both signals.
let deadline = Instant::now() + Duration::from_secs(10);
let out = Guarded::tagged(async { 7 }, Some(&token), Some((deadline, Kind::Statement))).await;
assert_eq!(out, GuardedOut::Done(7));

// A passed deadline reports the tag it carries.
let elapsed = Instant::now() - Duration::from_millis(1);
let out = Guarded::tagged(pending(), Some(&token), Some((elapsed, Kind::Transaction))).await;
assert_eq!(out, GuardedOut::Expired(Kind::Transaction));
```

## Exponential backoff

`ExpBackoff` defines the backoff policy: the delay ceiling doubles on each attempt starting from `base_us`, capped at `cap_us`; the actual delay is drawn uniformly at random within the cap.

- `ExpBackoff::new`: Specifies the base, cap, and maximum shift bits; `ExpBackoff::cas` is the default strategy for compare-and-swap retries.
- `BackoffState`: A backoff sequence with an attempt counter; `next_delay` retrieves the current delay and advances the counter, while `reset` returns to attempt zero.
- `AbortableBackoff`: Binds each wait to an optional deadline and an `AbortToken`; aborting during the wait returns `BackoffErr::Aborted`, and a timeout returns `BackoffErr::TimedOut`.
- `cas_backoff_dur` and `cas_backoff_wait`: Retrieve a bounded jittered delay for a given attempt count and wait within an optional deadline.

## Sliding-window rate limiting

`WindowRateLimiter` records event timestamps per key; timestamps are supplied by the caller, making it suitable for rate limiting per tenant or per connection.

- `new`: Maximum number of events admitted per window and the window width.
- `allow` and `allow_ref`: Record an event and report whether it is admitted; the latter clones only when the key is encountered for the first time.
- `count`: Number of events for a key within the current window.
- `prune`, `remove`, `clear`: Prune expired timestamps or entire records.

## Single-flight merging

`SingleFlight` ensures that only one caller performs a load for a given key; all other callers wait for the result.

- `enter`: Registers the caller as the leader; returns `None` if a leader already exists.
- `is_leader`: Whether a leader currently exists for a given key.
- `FlightLead`: A leader credential that releases the key on drop.

## Deadline checks

`DeadlineCheck` stores an optional monotonic deadline, shared between retry loops and timers.

- `is_expired` and `check`: Whether the deadline has been reached; `check` returns `DeadlineElapsed` when it is.
- `remaining` and `remaining_ms`: Remaining time, floored at zero.
- `clamp_delay`: Truncates a delay to the deadline and reports whether truncation occurred.
- `min`, `min_deadline`, `earliest_of`: Return the earliest of multiple deadlines.

