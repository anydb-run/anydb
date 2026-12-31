//! Regression tests for `GV4_09`: the per-core compute budget of `pgcrypto`
//! slow hashes and OpenPGP key derivation, plus off-core scalar execution.

#![cfg(feature = "builtin_all")]

use core::{cell::Cell, error};
use std::{
  env,
  fs::{OpenOptions, remove_file},
  io::ErrorKind,
  path::PathBuf,
  process,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, QueryOutcome, SessionHandle, SharedEngineCfg};
use anydb_pg_proto::PgResult;
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginVolatility,
};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio::{Runtime, spawn_local, yield_now};

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|cells| cells.get(col))
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Probe sample of one same-core observer run.
#[derive(Debug)]
struct Observed {
  /// Completed `SELECT 1` iterations.
  tick_cnt: usize,
  /// Longest gap between two consecutive probes.
  max_gap: Duration,
  /// 99th percentile of the probe gaps.
  p99_gap: Duration,
}

/// 99th percentile of an unsorted gap sample.
fn p99_gap_of(mut gap_li: Vec<Duration>) -> Duration {
  let Some(last) = gap_li.len().checked_sub(1) else {
    return Duration::ZERO;
  };
  gap_li.sort_unstable();
  gap_li[(gap_li.len() * 99 / 100).min(last)]
}

/// Repeats `SELECT 1` on `sess` until `stop` flips and reports the tick gaps.
async fn run_observer<B, P>(
  mut sess: SessionHandle<B, P>,
  stop: Rc<Cell<bool>>,
) -> Result<Observed, Box<dyn error::Error>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  let mut tick_cnt = 0_usize;
  let mut max_gap = Duration::ZERO;
  let mut gap_li = Vec::new();
  let mut last: Option<Instant> = None;
  while !stop.get() {
    ok(sess.execute("SELECT 1").await)?;
    let now = Instant::now();
    if let Some(prev) = last {
      let gap = now.saturating_duration_since(prev);
      max_gap = max_gap.max(gap);
      gap_li.push(gap);
    }
    last = Some(now);
    tick_cnt = tick_cnt.saturating_add(1);
    yield_now().await;
  }
  Ok(Observed {
    tick_cnt,
    max_gap,
    p99_gap: p99_gap_of(gap_li),
  })
}

/// `$2a$12$...` salt of the default bcrypt ceiling.
const BCRYPT12_SALT: &str = "$2a$12$abcdefghijklmnopqrstuu";
/// Malicious V4 session key packet with coded S2K count 255 (65011712 bytes)
/// followed by an integrity-protected data packet, hex encoded for SQL.
const MALICIOUS_PGP_HEX: &str = "c30d040703020101010101010101ffd20401020304";

thread_local! {
  /// Invocations of the volatile probe scalar on this test thread.
  static VOLATILE_PROBE_CALLS: Cell<usize> = const { Cell::new(0) };
  /// Invocations of the staged volatile probe scalar on this test thread.
  static STAGED_PROBE_CALLS: Cell<usize> = const { Cell::new(0) };
}

/// Serializes tests that invoke `pgcrypto` slow hashes so process-global
/// derivation and reject counters stay deterministic under parallel test threads.
/// Uses an atomic lockfile so cross-thread serialization avoids disallowed
/// atomics and mutexes under workspace lints.
struct CryptoCounterGuard {
  lock_path: PathBuf,
}

impl Drop for CryptoCounterGuard {
  fn drop(&mut self) {
    let _ = remove_file(&self.lock_path);
  }
}

fn lock_crypto_counters() -> CryptoCounterGuard {
  let lock_path = env::temp_dir().join(format!("anydb-gv4-09-crypto-{}.lock", process::id()));
  loop {
    match OpenOptions::new()
      .write(true)
      .create_new(true)
      .open(&lock_path)
    {
      Ok(_) => return CryptoCounterGuard { lock_path },
      Err(err) if err.kind() == ErrorKind::AlreadyExists => thread::yield_now(),
      Err(err) => panic!("failed to create crypto counter lockfile: {err}"),
    }
  }
}

/// Volatile host-aware scalar whose call count proves single evaluation per row.
fn volatile_probe(_arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let calls = VOLATILE_PROBE_CALLS.with(|counter| {
    let next = counter.get().saturating_add(1);
    counter.set(next);
    next
  });
  Ok(OwnedDatum::Int8(i64::try_from(calls).unwrap_or(i64::MAX)))
}

/// Volatile host-aware scalar that reports a cooperative retry signal on its
/// first invocation and only then produces its value.
fn staged_probe(_arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let calls = STAGED_PROBE_CALLS.with(|counter| {
    let next = counter.get().saturating_add(1);
    counter.set(next);
    next
  });
  if calls == 1 {
    return Err(PluginErr::diag(
      "XXS01",
      "staged volatile value still pending",
    ));
  }
  Ok(OwnedDatum::Int8(i64::try_from(calls).unwrap_or(i64::MAX)))
}

/// Test-only plugin exposing one volatile scalar that stages its first value.
#[derive(Clone, Copy, Default)]
struct Gv4StagedPlugin;

impl PgPlugin for Gv4StagedPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("gv4_staged", "1.0", "GV4_09 staged volatile probe");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] =
      &[
        SpiPluginFuncDef::static_scalar("gv4_staged_probe", &[], SqlType::Int8)
          .with_volatility(PluginVolatility::Volatile),
      ];
    FUNCS
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    (func_idx == 0).then_some(PluginScalarDispatch::Host(staged_probe))
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::diag(
      "XX000",
      "staged probe requires its static dispatch target",
    ))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut anydb_spi_plugin::PluginSetBuf,
  ) -> PluginResult<()> {
    Ok(())
  }
}

/// Test-only plugin exposing one volatile scalar for replay counting.
#[derive(Clone, Copy, Default)]
struct Gv4ProbePlugin;

impl PgPlugin for Gv4ProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("gv4_probe", "1.0", "GV4_09 volatile replay probe");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] =
      &[
        SpiPluginFuncDef::static_scalar("gv4_volatile_probe", &[], SqlType::Int8)
          .with_volatility(PluginVolatility::Volatile),
      ];
    FUNCS
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    (func_idx == 0).then_some(PluginScalarDispatch::Host(volatile_probe))
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::diag(
      "XX000",
      "volatile probe requires its static dispatch target",
    ))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut anydb_spi_plugin::PluginSetBuf,
  ) -> PluginResult<()> {
    Ok(())
  }
}

#[test]
fn crypt_and_pgp_reject_cost_above_budget() -> TestResult {
  let _guard = lock_crypto_counters();
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;
    let warm = ok(
      sess
        .execute("SELECT crypt('warm', gen_salt('bf', 4))")
        .await,
    )?;
    assert!(cell_text(&warm, 0, 0).starts_with("$2a$04$"));

    let (crypt_before, s2k_before) = anydb_plugin::pgcrypto_derivation_counts();
    let (crypt_rej_before, s2k_rej_before) = anydb_plugin::pgcrypto_budget_reject_counts();
    for salt in [
      "$2a$31$abcdefghijklmnopqrstuu",
      "$6$rounds=999999999$abcdefghijklmnop$",
    ] {
      let err = sess
        .execute(&format!("SELECT crypt('x', '{salt}')"))
        .await
        .expect_err("cost above the budget must be rejected");
      assert_eq!(err.sqlstate, "22023", "{salt}: {}", err.message);
      assert!(
        err.message.contains("exceeds the per-core compute budget"),
        "{salt}: {}",
        err.message
      );
    }
    let (crypt_after_crypt_reject, s2k_after_crypt_reject) =
      anydb_plugin::pgcrypto_derivation_counts();
    let (crypt_rej_after, s2k_rej_after_crypt) = anydb_plugin::pgcrypto_budget_reject_counts();
    assert_eq!(
      crypt_after_crypt_reject, crypt_before,
      "over-budget crypt calls must not enter derivation"
    );
    assert_eq!(
      s2k_after_crypt_reject, s2k_before,
      "over-budget crypt calls must not enter S2K derivation"
    );
    assert_eq!(
      crypt_rej_after,
      crypt_rej_before + 2,
      "both over-budget crypt calls must be rejected before derivation"
    );
    assert_eq!(s2k_rej_after_crypt, s2k_rej_before);

    let err = sess
      .execute(&format!(
        "SELECT pgp_sym_decrypt_bytea('\\x{MALICIOUS_PGP_HEX}'::bytea, 'pass')"
      ))
      .await
      .expect_err("S2K iteration above the budget must be rejected");
    assert_eq!(err.sqlstate, "22023", "{}", err.message);
    assert!(
      err.message.contains("exceeds the per-core compute budget"),
      "{}",
      err.message
    );
    let (crypt_after_pgp_reject, s2k_after_pgp_reject) = anydb_plugin::pgcrypto_derivation_counts();
    let (_, s2k_rej_after_pgp) = anydb_plugin::pgcrypto_budget_reject_counts();
    assert_eq!(
      crypt_after_pgp_reject, crypt_before,
      "PGP S2K budget rejection must not enter crypt derivation"
    );
    assert_eq!(
      s2k_after_pgp_reject, s2k_before,
      "PGP S2K budget rejection must not enter derivation"
    );
    assert_eq!(s2k_rej_after_pgp, s2k_rej_before + 1);

    let out = ok(
      sess
        .execute("SELECT crypt('secret', gen_salt('bf', 6))")
        .await,
    )?;
    assert!(cell_text(&out, 0, 0).starts_with("$2a$06$"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn random_case_branch_replays_the_same_compute_outcome() -> TestResult {
  let _guard = lock_crypto_counters();
  let rt = Runtime::new()?;
  let core_ctx = rt.ctx();
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;
    let salt_a = "$2a$04$abcdefghijklmnopqrstuu";
    let salt_b = "$2a$04$0123456789abcdefghijkl";
    let expected_a = cell_text(
      &ok(
        sess
          .execute(&format!("SELECT crypt('a', '{salt_a}')"))
          .await,
      )?,
      0,
      0,
    );
    let expected_b = cell_text(
      &ok(
        sess
          .execute(&format!("SELECT crypt('b', '{salt_b}')"))
          .await,
      )?,
      0,
      0,
    );
    assert_ne!(expected_a, expected_b);

    let before = core_ctx.blocking_submit_cnt();
    let out = ok(
      sess
        .execute(&format!(
          "SELECT CASE WHEN random() < 0.5 THEN 'A' || crypt('a', '{salt_a}') \
           ELSE 'B' || crypt('b', '{salt_b}') END FROM generate_series(1, 32)"
        ))
        .await,
    )?;
    let after = core_ctx.blocking_submit_cnt();
    assert!(
      after.saturating_sub(before) >= 32,
      "every selected crypt branch must be offloaded: delta={}",
      after.saturating_sub(before)
    );
    assert_eq!(out.row_li.len(), 32);
    let expected_a = format!("A{expected_a}");
    let expected_b = format!("B{expected_b}");
    for row in 0..out.row_li.len() {
      let value = cell_text(&out, row, 0);
      assert!(
        value == expected_a || value == expected_b,
        "row {row} paired a replay-changed branch with a stale hash: {value}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn update_crypt_with_gen_salt_offloads_once_per_row() -> TestResult {
  let _guard = lock_crypto_counters();
  let rt = Runtime::new()?;
  let core_ctx = rt.ctx();
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;
    ok(
      sess
        .execute("CREATE TABLE gv4_users (id int4, pw text)")
        .await,
    )?;
    let mut insert = String::from("INSERT INTO gv4_users VALUES");
    for idx in 1..=100 {
      if idx > 1 {
        insert.push(',');
      }
      insert.push_str(&format!("({idx}, 'pw{idx}')"));
    }
    ok(sess.execute(&insert).await)?;

    let before = core_ctx.blocking_submit_cnt();
    let start = Instant::now();
    ok(
      sess
        .execute("UPDATE gv4_users SET pw = crypt(pw, gen_salt('bf', 6))")
        .await,
    )?;
    let elapsed = start.elapsed();
    let submitted = core_ctx.blocking_submit_cnt().saturating_sub(before);
    assert_eq!(
      submitted, 100,
      "each row must submit crypt once, got {submitted} offloads"
    );
    assert!(
      elapsed < Duration::from_secs(5),
      "update must finish inside the acceptance bound: {elapsed:?}"
    );

    let out = ok(sess.execute("SELECT pw FROM gv4_users").await)?;
    assert_eq!(out.row_li.len(), 100);
    let mut hash_li = Vec::with_capacity(100);
    for row in 0..100 {
      let hash = cell_text(&out, row, 0);
      assert!(hash.starts_with("$2a$06$"), "row {row}: {hash}");
      hash_li.push(hash);
    }
    hash_li.sort_unstable();
    hash_li.dedup();
    assert_eq!(hash_li.len(), 100, "every row must use a fresh salt");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn volatile_probe_runs_once_per_row_during_replay() -> TestResult {
  let _guard = lock_crypto_counters();
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::boot(
      AnyDbBuilder::new(AnyDbConfig::default()).with_plugin_factory(|| Gv4ProbePlugin),
    )
    .await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;
    ok(sess.execute("CREATE EXTENSION gv4_probe").await)?;
    VOLATILE_PROBE_CALLS.with(|counter| counter.set(0));

    let out = ok(
      sess
        .execute(
          "SELECT random(), gv4_volatile_probe(), crypt('x', gen_salt('bf', 4)) \
           FROM generate_series(1, 10)",
        )
        .await,
    )?;
    assert_eq!(out.row_li.len(), 10);
    assert_eq!(
      VOLATILE_PROBE_CALLS.with(Cell::get),
      10,
      "volatile scalars must be replayed instead of re-evaluated"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn volatile_retry_signal_is_not_recorded_for_replay() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::boot(
      AnyDbBuilder::new(AnyDbConfig::default()).with_plugin_factory(|| Gv4StagedPlugin),
    )
    .await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION gv4_staged").await)?;
    STAGED_PROBE_CALLS.with(|counter| counter.set(0));

    let out = ok(
      sess
        .execute("SELECT gv4_staged_probe() FROM generate_series(1, 3)")
        .await,
    )?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(
      STAGED_PROBE_CALLS.with(Cell::get),
      4,
      "the retry signal must be re-evaluated once instead of replayed forever"
    );
    for row in 0..3 {
      assert_eq!(
        cell_text(&out, row, 0),
        (row + 2).to_string(),
        "row {row} must observe the settled invocation"
      );
    }
    TestResult::Ok(())
  }))?;
  Ok(())
}

#[test]
fn default_budget_crypt_does_not_block_same_core_session() -> TestResult {
  let _guard = lock_crypto_counters();
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let instance = support::new_instance(cfg).await?;
    let mut setup = instance.session()?;
    ok(setup.execute("CREATE EXTENSION pgcrypto").await)?;

    let baseline = {
      let mut probe = instance.session()?;
      let start = Instant::now();
      ok(
        probe
          .execute(&format!("SELECT crypt('baseline', '{BCRYPT12_SALT}')"))
          .await,
      )?;
      start.elapsed()
    };

    // Ambient probe delay of the idle core. Subtracting it turns the acceptance
    // bound into a delta that only the concurrent `crypt` work can raise.
    let idle_stop = Rc::new(Cell::new(false));
    let idle_task = spawn_local(run_observer(instance.session()?, Rc::clone(&idle_stop)));
    hio_exec::sleep(Duration::from_millis(200)).await;
    idle_stop.set(true);
    let idle = idle_task
      .await
      .map_err(|err| format!("idle observer join failed: {err:?}"))??;

    let mut worker = instance.session()?;
    let stop = Rc::new(Cell::new(false));
    let busy_task = spawn_local(run_observer(instance.session()?, Rc::clone(&stop)));
    for idx in 0..3 {
      let out = ok(
        worker
          .execute(&format!("SELECT crypt('pw{idx}', '{BCRYPT12_SALT}')"))
          .await,
      )?;
      assert!(cell_text(&out, 0, 0).starts_with("$2a$12$"));
      yield_now().await;
    }
    stop.set(true);
    let busy = busy_task
      .await
      .map_err(|err| format!("observer join failed: {err:?}"))??;

    assert!(
      busy.tick_cnt >= 100,
      "same-core observer must progress during crypt: tick_cnt={}",
      busy.tick_cnt
    );
    let p99_delta = busy.p99_gap.saturating_sub(idle.p99_gap);
    assert!(
      p99_delta < Duration::from_millis(5),
      "same-core P99 probe delay grew by {p99_delta:?}: idle {idle:?}, busy {busy:?}"
    );
    assert!(
      busy.max_gap.saturating_mul(2) < baseline,
      "observer gap {:?} shows a synchronous crypt blocking the shared core (baseline {baseline:?})",
      busy.max_gap
    );
    TestResult::Ok(())
  }))?;
  Ok(())
}
