//! Sampling, measurement and the serialized report.

#[cfg(all(feature = "spin-stats", feature = "bench-hiochan"))]
use hio_chan::spin_stat as chan_spin_stat;

use super::*;

/// One measured result row.
#[derive(Serialize)]
pub struct Row {
  /// Full row identity, `scene/imp`.
  pub id: String,
  /// Scenario identity shared by every implementation.
  pub scene: &'static str,
  /// Implementation name.
  pub imp: &'static str,
  /// Work unit tag of the secondary amount.
  pub work: &'static str,
  /// Machine readable parameter stamps.
  pub unit_li: Vec<(&'static str, u64)>,
  /// Conditions this row was measured under, including the skip reason.
  pub meta: RowMeta,
  /// Iterations of one timed sample.
  pub iter: u64,
  /// Iterations across all calibration batches, including the final batch.
  pub cal_iter: u64,
  /// Median nanoseconds per iteration.
  pub ns_med: f64,
  /// Median absolute deviation of the retained samples.
  pub ns_mad: f64,
  /// Fifth percentile of the retained samples.
  pub ns_p05: f64,
  /// Ninety-fifth percentile of the retained samples.
  pub ns_p95: f64,
  /// Median single-operation tail probe.
  pub ns_p50: f64,
  /// Ninety-ninth percentile single-operation tail probe.
  pub ns_p99: f64,
  /// Ninety-nine point ninth percentile single-operation tail probe.
  pub ns_p999: f64,
  /// Operations one tail probe batched; zero when the row is a fixed-work
  /// batch and its tail comes from the retained batch samples.
  pub lat_iter: u64,
  /// Sample sets spent before the retained one; above zero marks a row that
  /// was noisy and measured again.
  pub retry_cnt: u32,
  /// Operations per second derived from the median.
  pub ops_s: f64,
  /// Secondary throughput per second, zero when not applicable.
  pub thr_s: f64,
}

/// Host description recorded beside every report.
#[derive(Serialize)]
pub struct Meta {
  /// Operating system tag of `std::env::consts`.
  pub os: &'static str,
  /// Architecture tag of `std::env::consts`.
  pub arch: &'static str,
  /// Available parallelism reported by the runtime.
  pub cpu: usize,
  /// Whether the asymmetric wake protocol's hot half costs no hardware fence.
  ///
  /// `hio_chan` bounded endpoints above `ASYNC_SC_MAX_BOUND` pick the
  /// asymmetric pair only when this holds; otherwise the whole process stays on
  /// the symmetric SC protocol, so the `_sc` control rows stop pricing anything.
  pub light_barrier_free: bool,
}

/// Whole report written by one benchmark binary run.
#[derive(Serialize)]
pub struct Report {
  /// Registry fingerprint every merged host must agree on.
  pub parity: String,
  /// Host description.
  pub meta: Meta,
  /// Measured rows.
  pub row_li: Vec<Row>,
}

/// Borrowed view of [`Report`] written as a checkpoint during a run.
#[derive(Serialize)]
pub(super) struct PartialReport<'a> {
  /// Registry fingerprinted before the first case ran.
  pub(super) parity: &'a str,
  /// Host description.
  pub(super) meta: &'a Meta,
  /// Rows finished so far.
  pub(super) row_li: &'a [Row],
}

/// One sorted sample set with the statistics derived from it.
struct Sample {
  /// Sorted per-iteration nanoseconds.
  sorted: [f64; SAMPLE_CNT],
  /// Median.
  med: f64,
  /// Median absolute deviation.
  mad: f64,
  /// `p95 / median`, the scale-free spread used to compare sample sets.
  spread: f64,
}

/// Nearest-rank index of the fifth percentile among [`SAMPLE_CNT`] samples:
/// `ceil(0.05 * SAMPLE_CNT) - 1`.
const P05_IDX: usize = 0;
/// Nearest-rank index of the ninety-fifth percentile among [`SAMPLE_CNT`]
/// samples: `ceil(0.95 * SAMPLE_CNT) - 1`.
const P95_IDX: usize = SAMPLE_CNT - 1;

impl Sample {
  /// Derives the statistics of an ascending sample array.
  fn from_sorted(sorted: [f64; SAMPLE_CNT]) -> Self {
    let mid = SAMPLE_CNT / 2;
    let med = sorted[mid];
    let p95 = sorted[P95_IDX];
    let mut dev_li = sorted.map(|x| (x - med).abs());
    dev_li.sort_unstable_by(|a, b| a.total_cmp(b));
    Self {
      sorted,
      med,
      mad: dev_li[mid],
      spread: if med > 0.0 { p95 / med } else { 1.0 },
    }
  }
}

/// Collects one sample set, sorts it and derives its statistics.
fn sample(entry: &mut CaseEntry, iter: u64) -> Sample {
  let mut sorted = [0.0_f64; SAMPLE_CNT];
  for slot in &mut sorted {
    (entry.prep)();
    let t0 = Instant::now();
    (entry.run)(iter);
    *slot = t0.elapsed().as_secs_f64() * NS_PER_SEC_F64 / iter as f64;
  }
  sorted.sort_unstable_by(|a, b| a.total_cmp(b));
  Sample::from_sorted(sorted)
}

/// Single-operation tail percentiles of one entry.
///
/// A scalable scene is probed with as many iterations as one measurement needs
/// to outlast the platform clock tick, then normalised back to one request,
/// spawn or message. A fixed-work scene cannot be split, so its tail comes from
/// the retained batch samples and describes one whole batch.
fn lat_probe(entry: &mut CaseEntry, set: &Sample) -> (f64, f64, f64, u64) {
  if entry.iter_max <= 1 {
    // A fixed-work batch cannot be split, so its two tail columns both name
    // the slowest retained batch instead of pretending to resolve finer ranks.
    let worst = set.sorted[SAMPLE_CNT - 1];
    return (set.med, worst, worst, 0);
  }
  // A probe shorter than the clock tick would quantise to zero on macOS and
  // produce a meaningless P50. Batch enough iterations to span a microsecond,
  // cap the batch so a slow scene does not spend the whole budget on probes,
  // and divide the result back to one operation.
  let probe_iter = if set.med > 0.0 {
    (LAT_PROBE_MIN_NS / set.med).ceil() as u64
  } else {
    1
  }
  .clamp(1, LAT_PROBE_MAX_ITER);
  let mut lat = [0.0_f64; LAT_SAMPLE_CNT];
  for slot in &mut lat {
    (entry.prep)();
    let t0 = Instant::now();
    let work = (entry.run)(probe_iter);
    let spent = t0.elapsed().as_secs_f64() * NS_PER_SEC_F64;
    // Op and Msg scenes report how many operations one probe executed, so a
    // minimum batch of 4 or 64 is normalised back to one operation. Byte rows
    // report bytes instead, so their probe divides by the iteration count.
    *slot = match entry.work {
      Work::Byte => spent / probe_iter as f64,
      _ if work > 1 => spent / work as f64,
      _ => spent / probe_iter as f64,
    };
  }
  lat.sort_unstable_by(|a, b| a.total_cmp(b));
  (
    lat[LAT_P50_IDX],
    lat[LAT_P99_IDX],
    lat[LAT_P999_IDX],
    probe_iter,
  )
}

/// Whether one set carries too much interference to accept as measured.
#[inline]
fn noisy(sample: &Sample) -> bool {
  sample.med > 0.0 && (sample.mad > sample.med * NOISE_RATIO || sample.spread > NOISE_SPREAD)
}

/// Reports one entry this host cannot run, with every measurement at zero.
pub(super) fn skip_row(entry: CaseEntry) -> Row {
  let reason = entry.meta.skip_reason.clone();
  zero_row(
    entry.scene,
    entry.imp,
    entry.work,
    entry.unit_li,
    entry.meta,
    reason,
  )
}

/// Reports one entry as a zero row tagged with `reason`.
fn zero_row(
  scene: &'static str,
  imp: &'static str,
  work: Work,
  unit_li: Vec<(&'static str, u64)>,
  meta: RowMeta,
  reason: Cow<'static, str>,
) -> Row {
  Row {
    id: format!("{scene}/{imp}"),
    scene,
    imp,
    work: work.tag(),
    unit_li,
    meta: RowMeta {
      skip_reason: reason,
      ..meta
    },
    iter: 0,
    cal_iter: 0,
    ns_med: 0.0,
    ns_mad: 0.0,
    ns_p05: 0.0,
    ns_p95: 0.0,
    ns_p50: 0.0,
    ns_p99: 0.0,
    ns_p999: 0.0,
    lat_iter: 0,
    retry_cnt: 0,
    ops_s: 0.0,
    thr_s: 0.0,
  }
}

/// Single-line, length-capped form of a panic payload for the report.
///
/// The reason lands in a Markdown table cell, so line breaks collapse to one
/// space and an over-long message is cut with an ellipsis.
fn panic_reason(payload: &(dyn Any + Send)) -> Cow<'static, str> {
  let text = payload
    .downcast_ref::<String>()
    .map(String::as_str)
    .or_else(|| payload.downcast_ref::<&str>().copied())
    .unwrap_or_default();
  let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
  if flat.is_empty() {
    return Cow::Borrowed(PANIC_PREFIX);
  }
  if flat.len() <= PANIC_REASON_LEN {
    return Cow::Owned(format!("{PANIC_PREFIX}{flat}"));
  }
  let mut cut = PANIC_REASON_LEN;
  while !flat.is_char_boundary(cut) {
    cut -= 1;
  }
  Cow::Owned(format!("{PANIC_PREFIX}{}…", &flat[..cut]))
}

/// Measures one entry and returns its row.
///
/// A case can fail on the host itself: a socket the kernel refuses, a device
/// that is absent. That must cost one row, not the whole matrix, so the panic
/// is caught here and the row is reported as skipped together with the reason.
pub fn measure(entry: CaseEntry, sec: f64) -> Row {
  let scene = entry.scene;
  let imp = entry.imp;
  // Kept outside the guarded region: a row that panicked still reports the
  // implementation it would have measured.
  let work = entry.work;
  let unit_li = entry.unit_li.clone();
  let meta = entry.meta.clone();
  match catch_unwind(AssertUnwindSafe(move || measure_inner(entry, sec))) {
    Ok(row) => row,
    Err(payload) => {
      let reason = panic_reason(&*payload);
      eprintln!("skip {scene}/{imp} ({reason})");
      zero_row(scene, imp, work, unit_li, meta, reason)
    }
  }
}

/// Runs the warm-up, the calibration and the samples of one entry.
fn measure_inner(mut entry: CaseEntry, sec: f64) -> Row {
  // Warm-up and lazy runtime initialisation outside the timed region.
  (entry.prep)();
  (entry.run)(1);

  // Calibrate the iteration count until one batch fills the sample window.
  let target = Duration::from_secs_f64(sec.max(SEC_MIN));
  let mut iter = CAL_FIRST;
  let mut cal_iter = 0;
  let mut work_per_op;
  loop {
    (entry.prep)();
    let t0 = Instant::now();
    let work = (entry.run)(iter);
    let spent = t0.elapsed();
    cal_iter += iter;
    work_per_op = work as f64 / iter as f64;
    if spent >= target || iter >= entry.iter_max {
      break;
    }
    let scaled = u128::from(iter) * target.as_nanos() / spent.as_nanos().max(1);
    // The cap wins even when the doubling floor would pass it, so a fast
    // first batch can never push the next one past iter_max.
    iter = (scaled as u64).max(iter * 2).min(entry.iter_max);
  }

  // Timed samples: every batch starts from the prep hook.
  let mut set = sample(&mut entry, iter);
  let mut retry_cnt = 0;
  // A shared machine can perturb one sample set. A noisy set is measured again
  // and the one with the smaller spread wins. The retry count is recorded, so a
  // row that needed several attempts stays visible instead of looking clean.
  while retry_cnt < NOISE_RETRY_CNT && noisy(&set) {
    let retry = sample(&mut entry, iter);
    if retry.spread < set.spread {
      set = retry;
    }
    retry_cnt += 1;
  }

  let ops_s = if set.med > 0.0 {
    NS_PER_SEC_F64 / set.med
  } else {
    0.0
  };
  let thr_s = match entry.work {
    Work::Op => 0.0,
    _ => ops_s * work_per_op,
  };
  #[cfg(feature = "spin-stats")]
  if env::var_os("HIO_SPIN_STATS").is_some() {
    let work = RUN_WORK.swap(0, AtomicOrdering::Relaxed);
    // Opt-in per-row counter dump: the counters are thread local, and a `rt`
    // row drives every task on the calling thread, so one read covers the
    // whole round. Printed to stderr so `--json` stays parseable.
    let queue = spin_stat::take();
    #[cfg(feature = "bench-hiochan")]
    eprintln!(
      "spin-stats {}/{} iter={} units={} queue={queue:?} chan={:?}",
      entry.scene,
      entry.imp,
      iter,
      work,
      chan_spin_stat::take()
    );
    #[cfg(not(feature = "bench-hiochan"))]
    eprintln!(
      "spin-stats {}/{} iter={} units={} queue={queue:?}",
      entry.scene, entry.imp, iter, work,
    );
  }
  let (ns_p50, ns_p99, ns_p999, lat_iter) = lat_probe(&mut entry, &set);
  Row {
    id: format!("{}/{}", entry.scene, entry.imp),
    scene: entry.scene,
    imp: entry.imp,
    work: entry.work.tag(),
    unit_li: entry.unit_li,
    meta: entry.meta,
    iter,
    cal_iter,
    ns_med: set.med,
    ns_mad: set.mad,
    ns_p05: set.sorted[P05_IDX],
    ns_p95: set.sorted[P95_IDX],
    ns_p50,
    ns_p99,
    ns_p999,
    lat_iter,
    retry_cnt,
    ops_s,
    thr_s,
  }
}
