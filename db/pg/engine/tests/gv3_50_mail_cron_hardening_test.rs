//! GV3_50 regression tests: explicit missing-schema/fence errors, bounded
//! indexed control-plane lookups, and persisted expired forward state.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::{CronJobRow, CronJobRowKey, GlobalNameRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
  table_prefix,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use hio::Runtime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestAccountRow, TestForwardDestRow, TestForwardDestRowKey,
  TestForwardTokenIdxRow, TestForwardTokenIdxRowKey, TestMailDomainRow, TestQuotaGroupRow,
  seed_mock_tenant_row,
};
use probe_store::{ProbeMetric, ProbeStore};
use simple::{exec, try_exec};
use support::TestPlane;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

async fn setup_probe_engine()
-> Result<(Rc<EngineCtx<ProbeStore, TestPlane>>, Rc<ProbeMetric>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store,
    keyspace,
    Rc::new(TestPlane::new()),
    &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok((engine, metric))
}

fn assert_scan_limit_budget(metric: &ProbeMetric, prefixes: &[Vec<u8>]) -> TestResult {
  let limits = metric.scan_limit_li.borrow();
  let starts = metric.scan_start_li.borrow();
  for (start, limit) in starts.iter().zip(limits.iter()) {
    if prefixes.iter().any(|prefix| start.starts_with(prefix)) && *limit > 2 {
      return Err(format!("expected indexed scan limit <= 2, saw {limit}").into());
    }
  }
  Ok(())
}

const TEST_FORWARD_RATE_KEY_PREFIX: &[u8] = b"mail_fwd_rate\x00";

async fn sweep_expired_forward_tokens_like_reclaim<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, TestPlane>>,
  now_ms: u64,
) -> Result<(usize, usize), Box<dyn error::Error>> {
  let mut txn = engine
    .rel_catalog()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestForwardTokenIdxRow::TABLE,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::empty(), usize::MAX);
  let expired = {
    let mut scan = txn.scan(TestForwardTokenIdxRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut skipped = 0usize;
    let mut expired = Vec::new();
    while scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_at::<TestForwardTokenIdxRow>(
          TestForwardTokenIdxRow::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        )?;
        let reclaimable = row.used_ms > 0 || (row.expires_ms > 0 && now_ms >= row.expires_ms);
        if row.token_hash.starts_with(TEST_FORWARD_RATE_KEY_PREFIX) {
          if reclaimable {
            skipped = skipped.saturating_add(1);
          }
          continue;
        }
        if reclaimable {
          expired.push(row.token_hash);
        }
      }
    }
    (expired, skipped)
  };
  let (expired_hashes, skipped) = expired;
  let removed = expired_hashes.len();
  for token_hash in expired_hashes {
    TestForwardTokenIdxRow::remove(&mut txn, &TestForwardTokenIdxRowKey { token_hash }).await?;
  }
  txn.commit().await?;
  Ok((skipped, removed))
}

#[test]
fn gv3_50_forward_expired_state_persists_across_failed_verify() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_forward_org",
        "gv3_50_forward_db",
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
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('late@ext.example')",
    )
    .await?;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestForwardDestRow::TABLE,
        )
        .await?;
      let mut row = TestForwardDestRow::get(
        &txn,
        &TestForwardDestRowKey {
          tenant_id: tid.get(),
          dest_norm: String::from("late@ext.example"),
        },
      )
      .await?
      .ok_or("missing forward dest row")?;
      row.token_expires_ms = base_ms.saturating_sub(1);
      row.updated_ms = base_ms;
      TestForwardDestRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    }
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_verify('late@ext.example', 'expired-token')",
    )
    .await
    else {
      return Err("expired token verification must fail".into());
    };
    assert_eq!(diag.sqlstate, "22023");
    let txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestForwardDestRow::TABLE,
      )
      .await?;
    let after = TestForwardDestRow::get(
      &txn,
      &TestForwardDestRowKey {
        tenant_id: tid.get(),
        dest_norm: String::from("late@ext.example"),
      },
    )
    .await?
    .ok_or("missing forward dest row after expiry")?;
    let _ = txn.rollback().await;
    assert_eq!(after.verify_state, 3);
    assert!(after.verify_token_hash.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_indexed_control_plane_lookups_scan_bounded() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_index_org",
        "gv3_50_index_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut dom_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      TestMailDomainRow::put(
        &mut dom_txn,
        &TestMailDomainRow {
          domain_id: idx,
          tenant_id: tid.get(),
          domain_norm: format!("d{idx:05}.example"),
          bind_mode: 1,
          dns_manage_mode: 1,
          daily_send_quota: 1000,
          created_ms: base_ms,
          updated_ms: base_ms,
          ..TestMailDomainRow::default()
        },
      )
      .await?;
    }
    dom_txn.commit().await?;
    let mut acct_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestAccountRow::TABLE,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      TestAccountRow::put(
        &mut acct_txn,
        &TestAccountRow {
          account_id: idx,
          tenant_id: tid.get(),
          domain_id: 5_000,
          local_part_norm: format!("user{idx:05}"),
          daily_send_limit: 1000,
          send_enabled: true,
          recv_enabled: true,
          enabled: true,
          created_ms: base_ms,
          updated_ms: base_ms,
          ..TestAccountRow::default()
        },
      )
      .await?;
    }
    acct_txn.commit().await?;
    let mut grp_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestQuotaGroupRow::TABLE,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      TestQuotaGroupRow::put(
        &mut grp_txn,
        &TestQuotaGroupRow {
          tenant_id: tid.get(),
          group_id: idx,
          group_name: format!("grp{idx:05}"),
          daily_send_limit: 1000,
          daily_send_byte_limit: 104_857_600,
          daily_forward_limit: 1000,
          burst_per_min: 60,
          reset_tz_offset_min: 0,
          enabled: true,
          created_ms: base_ms,
          updated_ms: base_ms,
        },
      )
      .await?;
    }
    grp_txn.commit().await?;
    let mut fwd_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestForwardDestRow::TABLE,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      TestForwardDestRow::put(
        &mut fwd_txn,
        &TestForwardDestRow {
          tenant_id: tid.get(),
          dest_norm: format!("fwd{idx:05}@remote.example"),
          dest_id: idx,
          verify_state: 1,
          created_ms: base_ms,
          updated_ms: base_ms,
          ..TestForwardDestRow::default()
        },
      )
      .await?;
    }
    fwd_txn.commit().await?;
    let mut cron_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::CRON_JOB,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      CronJobRow::put(
        &mut cron_txn,
        &CronJobRow {
          job_id: idx,
          tenant_id: tid.get(),
          name: format!("cjob{idx:05}"),
          expr: String::from("*/5 * * * *"),
          tz_offset_sec: 0,
          action: Vec::new(),
          enabled: true,
          next_fire_sec: 0,
          owner_epoch: 1,
          lease_until_ms: 0,
          created_ms: base_ms,
          updated_ms: base_ms,
          engine_kind: 1,
          username: String::from("admin"),
          db_name: String::new(),
          command: String::new(),
        },
      )
      .await?;
    }
    cron_txn.commit().await?;
    let mut orphan_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::CRON_JOB,
      )
      .await?;
    CronJobRow::put(
      &mut orphan_txn,
      &CronJobRow {
        job_id: 10_001,
        tenant_id: tid.get(),
        name: String::from("cjob_orphan"),
        expr: String::from("*/5 * * * *"),
        tz_offset_sec: 0,
        action: Vec::new(),
        enabled: true,
        next_fire_sec: 0,
        owner_epoch: 1,
        lease_until_ms: 0,
        created_ms: base_ms,
        updated_ms: base_ms,
        engine_kind: 1,
        username: String::new(),
        db_name: String::new(),
        command: String::from("SELECT 7"),
      },
    )
    .await?;
    orphan_txn.commit().await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    let _ = exec(&mut sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    let shard = ShardKey::from_u64(tid.get());
    let prefixes = vec![
      table_prefix(true, shard.as_slice(), sys_table_id::MAIL_DOMAIN)?,
      table_prefix(true, shard.as_slice(), sys_table_id::MAIL_ACCOUNT)?,
      table_prefix(true, shard.as_slice(), sys_table_id::MAIL_QUOTA_GROUP)?,
      table_prefix(true, shard.as_slice(), sys_table_id::MAIL_FORWARD_DEST)?,
      table_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?,
      table_prefix(false, &[], sys_table_id::MAIL_FORWARD_TOKEN_IDX)?,
    ];
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('d05000.example', 'recv_only')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_set('grp05000', 10, 5, 5)",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;

    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_account_set('d05000.example', 'user05000', 'pw', true, true, true)",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;

    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('base+alias@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;

    let before_rows = exec(&mut sess, "SELECT count(*) FROM cron.job").await?;
    assert_eq!(cell(&before_rows, 0, 0), "10001");
    metric.reset();
    let out = exec(
      &mut sess,
      "SELECT cron.schedule('cjob05000', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "5000");
    assert_scan_limit_budget(&metric, &prefixes)?;
    metric.reset();
    let out = exec(
      &mut sess,
      "SELECT cron.schedule('cjob05000', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "5000");
    assert_scan_limit_budget(&metric, &prefixes)?;
    let after_same_user = exec(&mut sess, "SELECT count(*) FROM cron.job").await?;
    assert_eq!(cell(&after_same_user, 0, 0), "10001");

    // An empty-username row is a different owner even with the same job name.
    metric.reset();
    let out = exec(
      &mut sess,
      "SELECT cron.schedule('cjob_orphan', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "10002");
    assert_scan_limit_budget(&metric, &prefixes)?;
    let after_other_user = exec(&mut sess, "SELECT count(*) FROM cron.job").await?;
    assert_eq!(cell(&after_other_user, 0, 0), "10002");
    let txn = engine
      .rel_catalog()
      .begin(tid, DatabaseId::new(1), SchemaId::new(1), CronJobRow::TABLE)
      .await?;
    let original = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: tid.get(),
        job_id: 10_001,
      },
    )
    .await?
    .ok_or("missing orphan cron row")?;
    let _ = txn.rollback().await;
    assert_eq!(original.job_id, 10_001);
    assert_eq!(original.name, "cjob_orphan");
    assert!(original.username.is_empty());
    assert_eq!(original.command, "SELECT 7");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_missing_global_name_schema_is_explicit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_missing_global_org",
        "gv3_50_missing_global_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    engine
      .rel_catalog()
      .unregister_static_table(GlobalNameRow::TABLE);
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('missing-global.example', 'recv_only')",
    )
    .await
    else {
      return Err("bind_domain must fail when GlobalNameRow schema is missing".into());
    };
    assert_eq!(diag.sqlstate, "22023");
    assert!(
      diag.message.contains("not registered"),
      "unexpected message: {}",
      diag.message
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_forward_rate_cooldown_survives_reclaim_under_10k_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_rate_org",
        "gv3_50_rate_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;

    let mut token_txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestForwardTokenIdxRow::TABLE,
      )
      .await?;
    for idx in 1..=10_000_u64 {
      let mut token_hash = vec![0x11_u8; 32];
      token_hash[24..32].copy_from_slice(&idx.to_be_bytes());
      TestForwardTokenIdxRow::put(
        &mut token_txn,
        &TestForwardTokenIdxRow {
          token_hash,
          tenant_id: tid.get(),
          dest_norm: format!("filler{idx:05}@remote.example"),
          token_kind: 1,
          expires_ms: base_ms.saturating_add(365 * 24 * 3600 * 1000),
          used_ms: 0,
        },
      )
      .await?;
    }
    token_txn.commit().await?;

    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    let shard = ShardKey::from_u64(tid.get());
    let prefixes = vec![
      table_prefix(true, shard.as_slice(), sys_table_id::MAIL_FORWARD_DEST)?,
      table_prefix(false, &[], sys_table_id::MAIL_FORWARD_TOKEN_IDX)?,
    ];

    // 120-second send cooldown applies to the same base address across +tags.
    let t120 = base_ms;
    let _ = try_set_wall_clock_us(t120 * 1000);
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate120+1@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    metric.reset();
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate120+2@remote.example')",
    )
    .await
    else {
      return Err("120-second forward send cooldown must reject +tag alias".into());
    };
    assert_eq!(diag.sqlstate, "54000");
    assert_scan_limit_budget(&metric, &prefixes)?;
    let sweep_now = t120 + 30_000;
    let _ = try_set_wall_clock_us(sweep_now * 1000);
    let (skipped, _removed) = sweep_expired_forward_tokens_like_reclaim(&engine, sweep_now).await?;
    assert!(
      skipped >= 1,
      "active 120-second rate record must be protected from reclaim"
    );
    metric.reset();
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate120+2@remote.example')",
    )
    .await
    else {
      return Err("120-second cooldown must remain active after reclaim".into());
    };
    assert_eq!(diag.sqlstate, "54000");
    assert_scan_limit_budget(&metric, &prefixes)?;

    // 24-hour per-base resend counter survives reclaim under 10k token rows.
    let t24 = base_ms + 10_000_000;
    let _ = try_set_wall_clock_us(t24 * 1000);
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate24+1@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    let _ = try_set_wall_clock_us((t24 + 121_000) * 1000);
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_resend('rate24+1@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    let _ = try_set_wall_clock_us((t24 + 242_000) * 1000);
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_resend('rate24+1@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    let t24_check = t24 + 500_000;
    let _ = try_set_wall_clock_us(t24_check * 1000);
    let (skipped, _removed) = sweep_expired_forward_tokens_like_reclaim(&engine, t24_check).await?;
    assert!(
      skipped >= 1,
      "active 24-hour resend counter must be protected from reclaim"
    );
    metric.reset();
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate24+2@remote.example')",
    )
    .await
    else {
      return Err("24-hour resend limit must reject +tag alias".into());
    };
    assert_eq!(diag.sqlstate, "54000");
    assert_scan_limit_budget(&metric, &prefixes)?;

    // 30-day recipient opt-out cooldown survives reclaim for +tag aliases.
    let t30 = base_ms + 20_000_000;
    let _ = try_set_wall_clock_us(t30 * 1000);
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate30+1@remote.example')",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestForwardDestRow::TABLE,
        )
        .await?;
      let mut row = TestForwardDestRow::get(
        &txn,
        &TestForwardDestRowKey {
          tenant_id: tid.get(),
          dest_norm: String::from("rate30+1@remote.example"),
        },
      )
      .await?
      .ok_or("missing rate30 forward dest row")?;
      row.optout_cooldown_until_ms = t30.saturating_add(30 * 24 * 3600 * 1000);
      row.updated_ms = t30;
      TestForwardDestRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    }
    metric.reset();
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_rm('rate30+1@remote.example', false)",
    )
    .await?;
    assert_scan_limit_budget(&metric, &prefixes)?;
    let t30_check = t30 + 1_000_000;
    let _ = try_set_wall_clock_us(t30_check * 1000);
    let (skipped, _removed) = sweep_expired_forward_tokens_like_reclaim(&engine, t30_check).await?;
    assert!(
      skipped >= 1,
      "active 30-day opt-out cooldown must be protected from reclaim"
    );
    metric.reset();
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('rate30+2@remote.example')",
    )
    .await
    else {
      return Err("30-day opt-out cooldown must reject +tag alias".into());
    };
    assert_eq!(diag.sqlstate, "42501");
    assert_scan_limit_budget(&metric, &prefixes)?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
