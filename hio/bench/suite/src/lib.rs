//! Measurement framework of the hio cross-runtime benchmark suite.
//!
//! The crate turns every registered [`SyncCase`] into one result row: the
//! harness calibrates the iteration count until one batch fills the sample
//! window, then times a fixed number of samples and reports the median, the
//! median absolute deviation and the throughput figures as machine readable
//! JSON, ready for the multi-host `rs.bench` collection flow.

#![deny(clippy::disallowed_types)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]
#![expect(
  clippy::disallowed_methods,
  reason = "the benchmark harness spawns real producer/consumer threads and keeps std channels as comparison baselines"
)]
#![expect(
  clippy::disallowed_macros,
  reason = "the benchmark CLI reports progress and skipped cases on stderr"
)]

use std::{
  any::Any,
  borrow::Cow,
  cell::RefCell,
  env::consts::{ARCH, OS},
  fs::write,
  hint::black_box,
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
  thread::available_parallelism,
  time::{Duration, Instant},
};
#[cfg(feature = "spin-stats")]
use std::{
  env,
  sync::atomic::{AtomicU64, Ordering as AtomicOrdering},
};

use base::{Drive, SyncCase, Work};
use hio::{Cap, HardwareProfile, ProfilePreset, r#trait::PollMode};
use hio_queue::barrier;
#[cfg(feature = "spin-stats")]
use hio_queue::spin_stat;

/// Units every measured batch of this process reported, so a counter dump can
/// be normalised per unit instead of per batch.
#[cfg(feature = "spin-stats")]
static RUN_WORK: AtomicU64 = AtomicU64::new(0);
use serde::{Deserialize, Serialize};

pub mod base;
pub(crate) mod case;
pub(crate) mod lib_meta;
pub(crate) mod rt;

mod meta;
mod opt;
mod registry;
mod report;

pub use meta::{PollTag, PresetTag, ProfileMeta, RowMeta};
pub use opt::{Opt, opt_parse, run};
pub use registry::{CaseEntry, CaseSpec, Registry, registry, std_net_registry};
pub use report::{Meta, Report, Row, measure};

/// Number of timed samples taken per case.
const SAMPLE_CNT: usize = 15;
/// Iterations of the very first calibration batch.
const CAL_FIRST: u64 = 1;
/// Upper bound of the calibration loop.
pub(crate) const CAL_MAX: u64 = 1 << 26;
/// Default seconds one timed sample aims for.
pub const SAMPLE_SEC: f64 = 0.05;
/// Shortest sample window `--sec` accepts.
const SEC_MIN: f64 = 0.001;
/// Longest sample window `--sec` accepts.
const SEC_MAX: f64 = 1.0;
/// Nanoseconds of one second as a float, the base of `ns_med` and `ops_s`.
const NS_PER_SEC_F64: f64 = 1e9;
/// Prefix marking a row that stopped because the case itself failed.
const PANIC_PREFIX: &str = "panicked: ";
/// Longest panic message kept in `meta.skip_reason`, in bytes.
const PANIC_REASON_LEN: usize = 160;
/// Extra sample sets a noisy row may spend before its result is accepted.
const NOISE_RETRY_CNT: u32 = 2;
/// MAD above this fraction of the median marks a sample set as noisy.
const NOISE_RATIO: f64 = 0.1;
/// `p95 / median` above which a set counts as noisy. The MAD of a bimodal set
/// can be zero when one value fills half the samples, so this ratio catches the
/// sparse stalls that the deviation misses.
const NOISE_SPREAD: f64 = 1.5;
/// Single-operation probes of the tail latency pass.
const LAT_SAMPLE_CNT: usize = 128;
/// Wall time one tail probe should span so a coarse platform clock can resolve
/// it. macOS advances `mach_absolute_time` every ~41.7 ns, so a 2 ns operation
/// would otherwise quantise to zero.
const LAT_PROBE_MIN_NS: f64 = 1_000.0;
/// Upper bound of operations one tail probe may batch.
const LAT_PROBE_MAX_ITER: u64 = 1 << 10;
/// Nearest-rank index of the 50th percentile among [`LAT_SAMPLE_CNT`] probes.
const LAT_P50_IDX: usize = 63;
/// Nearest-rank index of the 99th percentile among [`LAT_SAMPLE_CNT`] probes.
const LAT_P99_IDX: usize = 126;
/// Highest probe index, which is the 99.9th percentile of the pass.
const LAT_P999_IDX: usize = 127;

// The median and MAD indexes assume an odd sample count.
const _: () = assert!(SAMPLE_CNT % 2 == 1);
