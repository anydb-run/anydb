//! Idle runtime, burst allocation reclaim, and lazy mesh matrix probes.

use std::hint::black_box;
#[cfg(any(target_os = "linux", target_os = "macos", feature = "mesh"))]
use std::thread;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Duration;

use hio_buf::{BufPool, SizeClass, page_byte};
use hio_exec::CoreContext;
#[cfg(feature = "mesh")]
use hio_mesh::MeshSpscMatrix;
use hio_trait::IoBufMut;

use super::{
  KB,
  report::{CliCfg, Metric},
  rss_byte,
};

/// Idle runtime budget.
const IDLE_LIMIT: u64 = 64 * KB;
/// Core contexts the idle scene creates to amortize page granularity.
const IDLE_CTX_CNT: usize = 8;
/// Logical one-second idle ticks the burst scene applies after the peak.
const TRIM_TICK_CNT: u64 = 64;
/// Reclaimed resident share the burst scene must reach.
const RECLAIM_LIMIT: u64 = 80;
/// Lazy mesh matrix header budget.
#[cfg(feature = "mesh")]
const MESH_LIMIT: u64 = 64 * KB;
/// Largest mesh matrix probed by the lazy-init scene.
#[cfg(feature = "mesh")]
const MESH_CORE_MAX: usize = 16;
/// Logical capacity of every directed mesh ring.
#[cfg(feature = "mesh")]
const MESH_RING_CAP: usize = 64;

/// Idle single-core runtime baseline.
pub(super) fn idle_metric() -> Metric {
  // Warm the allocator with one identical context first: the second allocation
  // reuses the same size class, so the reading is the steady-state cost of one
  // more core instead of a fresh malloc arena.
  {
    let warm = CoreContext::new();
    let _guard = warm.enter();
    black_box(&warm);
  }
  let before = rss_byte();
  let mut ctx_li = Vec::with_capacity(IDLE_CTX_CNT);
  for _ in 0..IDLE_CTX_CNT {
    let ctx = CoreContext::new();
    {
      let _guard = ctx.enter();
      let stat = ctx.drive_budget(1);
      black_box(stat.polled);
    }
    ctx_li.push(ctx);
  }
  let after = rss_byte();
  black_box(&ctx_li);
  match (before, after) {
    (Some(before), Some(after)) => {
      let per_core = after.saturating_sub(before) / IDLE_CTX_CNT as u64;
      Metric {
        id: "idle_runtime",
        measured: per_core,
        limit: IDLE_LIMIT,
        unit: "byte",
        skipped: false,
        failed: false,
        higher_better: false,
        note: format!("per core over {IDLE_CTX_CNT} contexts, wheel and L1 ring"),
      }
    }
    _ => Metric::fail(
      "idle_runtime",
      IDLE_LIMIT,
      "byte",
      false,
      String::from("resident set unavailable"),
    ),
  }
}

/// Burst allocation peak and the resident share reclaimed after it passed.
pub(super) fn burst_metric(cfg: &CliCfg) -> Metric {
  let cnt = cfg.burst;
  let before = rss_byte();
  let pool = BufPool::new();
  let mut held = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let mut buf = pool.alloc(SizeClass::K1);
    // Fault one byte per page so the peak reflects resident memory, not just
    // the mapped address space.
    // SAFETY: the block starts with an empty visible prefix, so writing every
    // page never uninitializes a visible byte.
    let uninit = unsafe { buf.as_uninit() };
    let page = uninit.len().max(1);
    for slot in (0..page).step_by(page_byte()) {
      uninit[slot].write(1);
    }
    held.push(buf);
  }
  let peak = rss_byte();
  drop(held);
  // The budget allows the resident pages three seconds to settle before the
  // idle pool trims its arenas.
  #[cfg(any(target_os = "linux", target_os = "macos"))]
  thread::sleep(Duration::from_secs(3));
  // Each tick models one idle second: the EWMA decays and every fully idle
  // arena is unmapped once the keep target fell below the live count.
  for tick in 0..TRIM_TICK_CNT {
    let _ = pool.trim_idle_rss(tick.saturating_mul(1_000_000_000));
  }
  let after = rss_byte();
  let arena = pool.total_arena_cnt();
  match (before, peak, after) {
    (Some(before), Some(peak), Some(after)) => {
      let span = peak.saturating_sub(before);
      // A zero span means the allocation never raised RSS, so this run has no
      // reclaim ratio to report; claiming one hundred percent would fake a pass.
      let Some(reclaimed) = peak
        .saturating_sub(after)
        .saturating_mul(100)
        .checked_div(span)
      else {
        return Metric::fail(
          "burst_reclaim",
          RECLAIM_LIMIT,
          "percent",
          true,
          format!(
            "{cnt} blocks did not grow RSS: before {before} B, peak {peak} B, arenas {arena}"
          ),
        );
      };
      Metric {
        id: "burst_reclaim",
        // A surviving arena means the pool still holds resident pages, which
        // fails the reclaim budget regardless of the RSS reading.
        measured: if arena == 0 { reclaimed } else { 0 },
        limit: RECLAIM_LIMIT,
        unit: "percent",
        skipped: false,
        failed: false,
        higher_better: true,
        note: format!(
          "{cnt} blocks, before {before} B, peak {peak} B, after {after} B, arenas {arena}"
        ),
      }
    }
    _ => Metric::fail(
      "burst_reclaim",
      RECLAIM_LIMIT,
      "percent",
      true,
      String::from("resident set unavailable"),
    ),
  }
}

/// Lazily initialized mesh matrix footprint before the first communication.
#[cfg(feature = "mesh")]
pub(super) fn mesh_metric() -> Metric {
  let available = thread::available_parallelism()
    .map(|cnt| cnt.get())
    .unwrap_or(1);
  let core_cnt = available.min(MESH_CORE_MAX);
  let before = rss_byte();
  // `core_cnt` stays within `1..=MESH_CORE_MAX` and `ring_cap` is non-zero, so the
  // constructor's documented rejections cannot fire.
  let matrix = MeshSpscMatrix::<u64>::new(core_cnt, MESH_RING_CAP).expect("mesh matrix header");
  let after = rss_byte();
  match (before, after) {
    (Some(before), Some(after)) => {
      let allocated = matrix.allocated_cnt();
      black_box(&matrix);
      Metric {
        id: "mesh_lazy_init",
        measured: after.saturating_sub(before),
        limit: MESH_LIMIT,
        unit: "byte",
        skipped: false,
        failed: false,
        higher_better: false,
        note: format!("{core_cnt} of {available} cores, allocated rings {allocated}"),
      }
    }
    _ => Metric::fail(
      "mesh_lazy_init",
      MESH_LIMIT,
      "byte",
      false,
      String::from("resident set unavailable"),
    ),
  }
}

#[cfg(not(feature = "mesh"))]
pub(super) fn mesh_metric() -> Metric {
  Metric::skip("mesh_lazy_init", "mesh feature not compiled")
}
