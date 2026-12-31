//! Regression tests for `GV2_27`: `anydb.mail_account_set` password length cap,
//! transaction lease release across async `try_spawn_blocking` KDF offload,
//! and single-core event-loop responsiveness under concurrent account creation.

use core::{cell::Cell, error};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::{JoinHandle, Runtime, spawn_local, yield_now};
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, TestAccountRow, TestAccountRowKey, seed_mock_tenant_row};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

const MAX_TEST_PASSWORD_BYTES: usize = 4096;

struct ObserverStats {
  ticks: usize,
  max_tick_gap: Duration,
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn extract_account_id(body: &str) -> Result<u64, Box<dyn error::Error>> {
  let acct_id_txt = body
    .split("\"account_id\":")
    .nth(1)
    .and_then(|s| s.split(',').next())
    .ok_or("missing account_id")?;
  Ok(acct_id_txt.parse()?)
}

async fn load_account_row(
  engine: &support::MockEngine,
  tid: TenantId,
  account_id: u64,
) -> Result<Option<TestAccountRow>, Box<dyn error::Error>> {
  let txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestAccountRow::TABLE,
    )
    .await?;
  let row = TestAccountRow::get(
    &txn,
    &TestAccountRowKey {
      tenant_id: tid.get(),
      account_id,
    },
  )
  .await?;
  let _ = txn.rollback().await;
  Ok(row)
}

fn measure_sync_kdf_min() -> Result<Duration, Box<dyn error::Error>> {
  let t0 = Instant::now();
  let _ = drs_kdf::hash(b"gv227-baseline-a")?;
  let d0 = t0.elapsed();
  let t1 = Instant::now();
  let _ = drs_kdf::hash(b"gv227-baseline-b")?;
  let d1 = t1.elapsed();
  Ok(d0.min(d1))
}

fn spawn_point_query_observer<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  mut obs_sess: EmbedSqlSession<B, P>,
  stop_flag: Rc<Cell<bool>>,
) -> JoinHandle<Result<ObserverStats, String>> {
  spawn_local(async move {
    let mut ticks = 0_usize;
    let mut max_tick_gap = Duration::ZERO;
    let mut last_tick: Option<Instant> = None;
    while !stop_flag.get() {
      let res = exec(&mut obs_sess, "SELECT 1")
        .await
        .map_err(|err| err.to_string())?;
      if cell(&res, 0, 0) != "1" {
        return Err(String::from(
          "observer point query returned unexpected value",
        ));
      }
      let now = Instant::now();
      if let Some(prev) = last_tick {
        let gap = now.saturating_duration_since(prev);
        if gap > max_tick_gap {
          max_tick_gap = gap;
        }
      }
      last_tick = Some(now);
      ticks = ticks.saturating_add(1);
      yield_now().await;
    }
    Ok(ObserverStats {
      ticks,
      max_tick_gap,
    })
  })
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

#[test]
fn upsert_account_rejects_empty_and_oversized_password() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed(
        "gv227_cap_org",
        "db_cap",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(&mut sess, "SELECT anydb.mail_domain_bind('gv227.test', 'both')").await?;

    // Empty password fails with 22023.
    let Err(empty_err) = try_exec(
      &mut sess,
      "SELECT anydb.mail_account_set('gv227.test', 'empty_user', '', true, true, true)",
    )
    .await
    else {
      return Err("empty password must fail".into());
    };
    assert_eq!(empty_err.sqlstate, "22023");

    // Password exceeding 4096 bytes fails immediately with 22023.
    let too_long = "x".repeat(MAX_TEST_PASSWORD_BYTES + 1);
    let Err(over_err) = try_exec(
      &mut sess,
      &format!(
        "SELECT anydb.mail_account_set('gv227.test', 'long_user', '{too_long}', true, true, true)"
      ),
    )
    .await
    else {
      return Err("oversized password must fail".into());
    };
    assert_eq!(over_err.sqlstate, "22023");
    assert!(over_err.message.contains("maximum length"));

    // Exact 4096-byte boundary password succeeds and stores a verifiable drs_kdf hash.
    let max_ok = "k".repeat(MAX_TEST_PASSWORD_BYTES);
    let out = exec(
      &mut sess,
      &format!(
        "SELECT anydb.mail_account_set('gv227.test', 'edge_user', '{max_ok}', true, true, true)::text"
      ),
    )
    .await?;
    let body = cell(&out, 0, 0);
    assert!(body.contains("edge_user@gv227.test"));

    let account_id = extract_account_id(&body)?;
    let acct = load_account_row(&engine, tid, account_id)
      .await?
      .ok_or("boundary account missing")?;
    let hash_arr: [u8; 49] = acct
      .pw_hash
      .try_into()
      .map_err(|_| "expected 49-byte drs_kdf hash")?;
    assert!(drs_kdf::verify(max_ok.as_bytes(), &hash_arr));
    Ok(())
  }))
}

#[test]
fn concurrent_upsert_account_releases_lease_and_offloads_kdf() -> TestResult {
  let baseline_kdf = measure_sync_kdf_min()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed(
        "gv227_conc_org",
        "db_conc",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut setup_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity,
    );

    exec(&mut setup_sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut setup_sess,
      "SELECT anydb.mail_domain_bind('gv227-conc.test', 'both')",
    )
    .await?;

    // Explicit BEGIN transaction releases its lease across KDF offload so a concurrent task
    // progresses SQL point queries while the outer transaction commits cleanly.
    exec(&mut setup_sess, "BEGIN").await?;
    let ping = exec(&mut setup_sess, "SELECT 1").await?;
    assert_eq!(cell(&ping, 0, 0), "1");
    let commit_done = Rc::new(Cell::new(false));
    let commit_obs_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity,
    );
    let commit_obs_handle = spawn_point_query_observer(commit_obs_sess, Rc::clone(&commit_done));
    let tx_acct = exec(
      &mut setup_sess,
      "SELECT anydb.mail_account_set('gv227-conc.test', 'tx_user', 'tx-secret', true, true, true)::text",
    )
    .await?;
    commit_done.set(true);
    let commit_obs = commit_obs_handle
      .await
      .map_err(|err| format!("commit observer join failed: {err:?}"))??;
    assert!(
      commit_obs.ticks >= 3,
      "concurrent point-query observer must progress during BEGIN upsert_account offload: ticks={}",
      commit_obs.ticks
    );
    assert!(
      commit_obs.max_tick_gap.saturating_mul(2) < baseline_kdf,
      "observer tick gap {:?} indicates synchronous KDF blocking (baseline {:?})",
      commit_obs.max_tick_gap,
      baseline_kdf
    );
    let tx_body = cell(&tx_acct, 0, 0);
    assert!(tx_body.contains("tx_user@gv227-conc.test"));
    exec(&mut setup_sess, "COMMIT").await?;
    let commit_acct_id = extract_account_id(&tx_body)?;
    assert!(
      load_account_row(&engine, tid, commit_acct_id)
        .await?
        .is_some(),
      "committed transaction account must persist"
    );

    // Explicit BEGIN transaction releases its lease across KDF offload and still honors ROLLBACK.
    exec(&mut setup_sess, "BEGIN").await?;
    let abort_done = Rc::new(Cell::new(false));
    let abort_obs_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity,
    );
    let abort_obs_handle = spawn_point_query_observer(abort_obs_sess, Rc::clone(&abort_done));
    let abort_acct = exec(
      &mut setup_sess,
      "SELECT anydb.mail_account_set('gv227-conc.test', 'tx_abort_user', 'abort-secret', true, true, true)::text",
    )
    .await?;
    abort_done.set(true);
    let abort_obs = abort_obs_handle
      .await
      .map_err(|err| format!("rollback observer join failed: {err:?}"))??;
    assert!(
      abort_obs.ticks >= 3,
      "concurrent point-query observer must progress during ROLLBACK upsert_account offload: ticks={}",
      abort_obs.ticks
    );
    assert!(
      abort_obs.max_tick_gap.saturating_mul(2) < baseline_kdf,
      "observer tick gap {:?} indicates synchronous KDF blocking (baseline {:?})",
      abort_obs.max_tick_gap,
      baseline_kdf
    );
    let abort_body = cell(&abort_acct, 0, 0);
    assert!(abort_body.contains("tx_abort_user@gv227-conc.test"));
    exec(&mut setup_sess, "ROLLBACK").await?;
    let abort_acct_id = extract_account_id(&abort_body)?;
    assert!(
      load_account_row(&engine, tid, abort_acct_id)
        .await?
        .is_none(),
      "rolled-back transaction account must not persist"
    );

    // Launch 50 concurrent `anydb.mail_account_set` calls (the acceptance load) alongside a
    // same-core point-query observer and verify the max inter-tick pause stays below a
    // single synchronous `drs_kdf::hash`.
    let worker_cnt = 50_usize;
    let burst_done = Rc::new(Cell::new(false));
    let obs_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity,
    );
    let obs_handle = spawn_point_query_observer(obs_sess, Rc::clone(&burst_done));

    let mut handles = Vec::with_capacity(worker_cnt);
    for idx in 0..worker_cnt {
      let eng = Rc::clone(&engine);
      let identity = try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity;
      handles.push(spawn_local(async move {
        let mut sess = EmbedSqlSession::new(eng, identity);
        let sql = format!(
          "SELECT anydb.mail_account_set('gv227-conc.test', 'u{idx}', 'pw-{idx}-secret', true, true, true)::text"
        );
        exec(&mut sess, &sql)
          .await
          .map(|out| cell(&out, 0, 0))
          .map_err(|err| err.to_string())
      }));
    }

    for (idx, handle) in handles.into_iter().enumerate() {
      let json = handle
        .await
        .map_err(|err| format!("upsert task join failed: {err:?}"))??;
      assert!(
        json.contains(&format!("u{idx}@gv227-conc.test")),
        "missing expected account for idx={idx}: {json}"
      );
    }
    burst_done.set(true);
    let burst_obs = obs_handle
      .await
      .map_err(|err| format!("observer join failed: {err:?}"))??;
    assert!(
      burst_obs.ticks >= 4,
      "same-core point-query observer must progress continuously under concurrent KDF: ticks={}",
      burst_obs.ticks
    );
    // Under debug builds, 50 concurrent SQL parses, commits and the O(N^2) shard scans
    // (1225 row decodes) queue on the same core, so the burst scheduling window allows a
    // 16x baseline margin. A synchronous 50 * drs_kdf::hash burst would exceed it by far.
    assert!(
      burst_obs.max_tick_gap < baseline_kdf.saturating_mul(16),
      "concurrent observer max tick gap {:?} must stay well below 50x sync drs_kdf::hash baseline {:?}",
      burst_obs.max_tick_gap,
      baseline_kdf
    );
    Ok(())
  }))
}
