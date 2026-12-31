//! Regression tests for `GV4_22`: the `pgcrypto` compute budget is a node-level
//! configuration that tenant sessions cannot raise, and compute offload jobs
//! cannot starve file offload on the shared blocking pool.

#![cfg(feature = "builtin_all")]

use core::{cell::Cell, error};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_pg_engine::{AnyDbConfig, QueryOutcome, SharedEngineCfg};
use anydb_pg_proto::PgResult;
use anydb_spi_type::{NodePluginCfg, PgCryptoCfg};
use hio::{Runtime, spawn_local, yield_now};

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Salt with a cost above the default bcrypt ceiling.
const BCRYPT31_SALT: &str = "$2a$31$abcdefghijklmnopqrstuu";
/// Salt inside the default bcrypt ceiling used by the concurrent workload.
const BCRYPT08_SALT: &str = "$2a$08$abcdefghijklmnopqrstuu";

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

/// 99th percentile of an unsorted sample.
fn p99_of(mut sample_li: Vec<Duration>) -> Duration {
  let Some(last) = sample_li.len().checked_sub(1) else {
    return Duration::ZERO;
  };
  sample_li.sort_unstable();
  sample_li[(sample_li.len() * 99 / 100).min(last)]
}

/// Measures one file-style blocking-pool round trip repeatedly.
async fn file_offload_latency_li(cnt: usize) -> Result<Vec<Duration>, Box<dyn error::Error>> {
  let mut latency_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let start = Instant::now();
    hio_exec::spawn_blocking(|| 1_u8).await?;
    latency_li.push(start.elapsed());
    yield_now().await;
  }
  Ok(latency_li)
}

#[test]
fn tenant_cannot_raise_pgcrypto_budget_through_set() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;

    let set_err = sess
      .execute("SET pgcrypto.max_bf_round = 31")
      .await
      .expect_err("a tenant session must not set the node compute budget");
    assert_eq!(set_err.sqlstate, "42704", "{}", set_err.message);
    assert!(
      set_err
        .message
        .contains("unrecognized configuration parameter"),
      "{}",
      set_err.message
    );

    let err = sess
      .execute(&format!("SELECT crypt('x', '{BCRYPT31_SALT}')"))
      .await
      .expect_err("cost above the node budget must stay rejected");
    assert_eq!(err.sqlstate, "22023", "{}", err.message);
    assert!(
      err.message.contains("exceeds the per-core compute budget"),
      "{}",
      err.message
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn node_plugin_cfg_sets_pgcrypto_budget_for_every_session() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        plugin: NodePluginCfg {
          pgcrypto: PgCryptoCfg::new(4, 500_000, 4 * 1024 * 1024),
        },
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let instance = support::new_instance(cfg).await?;
    let mut sess = instance.session()?;
    ok(sess.execute("CREATE EXTENSION pgcrypto").await)?;

    let err = sess
      .execute("SELECT crypt('x', '$2a$05$abcdefghijklmnopqrstuu')")
      .await
      .expect_err("configured node ceiling must apply");
    assert_eq!(err.sqlstate, "22023", "{}", err.message);
    assert!(
      err.message.contains("exceeds the per-core compute budget"),
      "{}",
      err.message
    );

    let out = ok(sess.execute("SELECT crypt('x', gen_salt('bf', 4))").await)?;
    assert!(cell_text(&out, 0, 0).starts_with("$2a$04$"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn concurrent_crypt_keeps_file_offload_tail_latency_low() -> TestResult {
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

    let idle_li = file_offload_latency_li(20).await?;
    let done_cnt = Rc::new(Cell::new(0_usize));
    let mut task_li = Vec::with_capacity(64);
    for idx in 0..64 {
      let mut sess = instance.session()?;
      let done = Rc::clone(&done_cnt);
      task_li.push(spawn_local(async move {
        let sql = format!("SELECT crypt('pw{idx}', '{BCRYPT08_SALT}')");
        let out = sess
          .execute(&sql)
          .await
          .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
        let hash = cell_text(&out, 0, 0);
        if !hash.starts_with("$2a$08$") {
          return Err(format!("row {idx} returned an unexpected hash"));
        }
        done.set(done.get().saturating_add(1));
        Ok::<(), String>(())
      }));
    }
    yield_now().await;

    let mut busy_li = Vec::new();
    while done_cnt.get() < 64 {
      let start = Instant::now();
      hio_exec::spawn_blocking(|| 1_u8)
        .await
        .map_err(|err| format!("file offload failed: {err}"))?;
      busy_li.push(start.elapsed());
      yield_now().await;
    }
    for task in task_li {
      task
        .await
        .map_err(|err| format!("crypt task join failed: {err:?}"))??;
    }
    assert!(!busy_li.is_empty(), "file offload probes must run");
    let delta = p99_of(busy_li).saturating_sub(p99_of(idle_li));
    assert!(
      delta < Duration::from_millis(10),
      "file offload P99 grew by {delta:?} during concurrent crypt"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
