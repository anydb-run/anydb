//! Regression tests for `GV2_28`: `anydb.mail_traffic_hourly` and `anydb.mail_traffic_daily`
//! must exclude `GRANULARITY_LIFETIME` (`0`) zero-period rollups and `GRANULARITY_MONTH` (`2`),
//! aggregating hourly deltas with hour granularity rollups in hourly view and
//! day-merged hourly deltas with day granularity rollups in daily view.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::{UsageDeltaRow, UsageRollupRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_usage::{GRANULARITY_LIFETIME, GRANULARITY_MONTH};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::TEST_MAIL_TABLE_LI;
use simple::exec;

type TestResult = Result<(), Box<dyn error::Error>>;

const GRANULARITY_HOUR: u8 = 1;
const GRANULARITY_DAY: u8 = 3;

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

#[test]
fn mail_traffic_views_exclude_lifetime_zero_bucket_and_prevent_double_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed("gv2_28_org", "db_main", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)
        .map_err(|err| err.to_string())?
        .identity,
    );

    let hour_h: u64 = 486_120;
    let day_d: u64 = hour_h / 24;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          UsageDeltaRow::TABLE,
        )
        .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: tid.get(),
          subject_kind: 3,
          subject_id: tid.get(),
          engine_id: EngineId::MAIL.get(),
          hour_ts: hour_h,
          obj_cnt: 1,
          byte_cnt: 512,
          req_cnt: 2,
          in_byte: 200,
          out_byte: 400,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageRollupRow::put(
        &mut txn,
        &UsageRollupRow {
          tenant_id: tid.get(),
          subject_kind: 3,
          subject_id: tid.get(),
          engine_id: EngineId::MAIL.get(),
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 50,
          byte_cnt: 50_000,
          req_cnt: 100,
          in_byte: 10_000,
          out_byte: 20_000,
          lua_cpu_ns: 0,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let hourly = exec(
      &mut sess,
      "SELECT hour_ts, req_cnt, in_byte, out_byte FROM anydb.mail_traffic_hourly ORDER BY hour_ts",
    )
    .await?;
    assert_eq!(hourly.row_li.len(), 1);
    assert_eq!(cell(&hourly, 0, 0), hour_h.to_string());
    assert_eq!(cell(&hourly, 0, 1), "2");
    assert_eq!(cell(&hourly, 0, 2), "200");
    assert_eq!(cell(&hourly, 0, 3), "400");

    let hourly_zero = exec(
      &mut sess,
      "SELECT count(*) FROM anydb.mail_traffic_hourly WHERE hour_ts = 0",
    )
    .await?;
    assert_eq!(cell(&hourly_zero, 0, 0), "0");

    let daily = exec(
      &mut sess,
      "SELECT day_ts, req_cnt, in_byte, out_byte FROM anydb.mail_traffic_daily ORDER BY day_ts",
    )
    .await?;
    assert_eq!(daily.row_li.len(), 1);
    assert_eq!(cell(&daily, 0, 0), day_d.to_string());
    assert_eq!(cell(&daily, 0, 1), "2");
    assert_eq!(cell(&daily, 0, 2), "200");
    assert_eq!(cell(&daily, 0, 3), "400");

    let daily_zero = exec(
      &mut sess,
      "SELECT count(*) FROM anydb.mail_traffic_daily WHERE day_ts = 0",
    )
    .await?;
    assert_eq!(cell(&daily_zero, 0, 0), "0");

    // Verify hourly view uses hour (1) rollups and daily view uses day (3) rollups,
    // while monthly (2) is ignored.
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          UsageRollupRow::TABLE,
        )
        .await?;
      UsageRollupRow::put(
        &mut txn,
        &UsageRollupRow {
          tenant_id: tid.get(),
          subject_kind: 3,
          subject_id: tid.get(),
          engine_id: EngineId::MAIL.get(),
          granularity: GRANULARITY_HOUR,
          period_ts: hour_h + 1,
          obj_cnt: 1,
          byte_cnt: 100,
          req_cnt: 3,
          in_byte: 30,
          out_byte: 60,
          lua_cpu_ns: 0,
        },
      )
      .await?;
      UsageRollupRow::put(
        &mut txn,
        &UsageRollupRow {
          tenant_id: tid.get(),
          subject_kind: 3,
          subject_id: tid.get(),
          engine_id: EngineId::MAIL.get(),
          granularity: GRANULARITY_DAY,
          period_ts: day_d + 1,
          obj_cnt: 2,
          byte_cnt: 200,
          req_cnt: 5,
          in_byte: 50,
          out_byte: 100,
          lua_cpu_ns: 0,
        },
      )
      .await?;
      UsageRollupRow::put(
        &mut txn,
        &UsageRollupRow {
          tenant_id: tid.get(),
          subject_kind: 3,
          subject_id: tid.get(),
          engine_id: EngineId::MAIL.get(),
          granularity: GRANULARITY_MONTH,
          period_ts: 202_506,
          obj_cnt: 9,
          byte_cnt: 9_000,
          req_cnt: 999,
          in_byte: 900,
          out_byte: 1_800,
          lua_cpu_ns: 0,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let hourly_full = exec(
      &mut sess,
      "SELECT hour_ts, req_cnt FROM anydb.mail_traffic_hourly ORDER BY hour_ts",
    )
    .await?;
    assert_eq!(hourly_full.row_li.len(), 2);
    assert_eq!(cell(&hourly_full, 0, 0), hour_h.to_string());
    assert_eq!(cell(&hourly_full, 0, 1), "2");
    assert_eq!(cell(&hourly_full, 1, 0), (hour_h + 1).to_string());
    assert_eq!(cell(&hourly_full, 1, 1), "3");

    let daily_full = exec(
      &mut sess,
      "SELECT day_ts, req_cnt FROM anydb.mail_traffic_daily ORDER BY day_ts",
    )
    .await?;
    assert_eq!(daily_full.row_li.len(), 2);
    assert_eq!(cell(&daily_full, 0, 0), day_d.to_string());
    assert_eq!(cell(&daily_full, 0, 1), "2");
    assert_eq!(cell(&daily_full, 1, 0), (day_d + 1).to_string());
    assert_eq!(cell(&daily_full, 1, 1), "5");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}
