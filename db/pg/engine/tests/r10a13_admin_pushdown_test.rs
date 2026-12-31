//! Static-table predicate and LIMIT pushdown guards for R14 `anydb.*` tables.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_exec::DEFAULT_CHUNK_ROW_CNT;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, SharedEngineCfg, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::UsageRollupRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, row_prefix};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn query<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

#[test]
fn usage_point_query_scans_only_target_key_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("anydb_sys"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let metric = Rc::new(ProbeMetric::default());
    let pg_store = ProbeStore::with_metric(cluster.scoped(pg_ks.clone()), Rc::clone(&metric));
    let sys_store = ProbeStore::with_metric(cluster.scoped(sys_ks.clone()), Rc::clone(&metric));
    let plane = MockTenantPlane::new();
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace_and_plane(
      pg_store,
      pg_ks,
      sys_store,
      sys_ks,
      Rc::new(plane),
      &pg_cfg,
    )?);
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "platform_sys",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;

    // Fill two complete pages and a short tail in a single tenant shard.
    let target_tenant = TenantId::new(plat_org.tenant_id).ok_or("root tenant")?;
    let mut txn = engine
      .rel_catalog()
      .begin(
        target_tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        UsageRollupRow::TABLE,
      )
      .await?;
    let subject_cnt = u64::try_from(DEFAULT_CHUNK_ROW_CNT)? + 1;
    for subject_id in 1..=subject_cnt {
      for period_ts in [202_503_u64, 202_504] {
        UsageRollupRow::put(
          &mut txn,
          &UsageRollupRow {
            tenant_id: target_tenant.get(),
            subject_kind: 1,
            subject_id,
            engine_id: EngineId::PG.get(),
            granularity: 2,
            period_ts,
            obj_cnt: 100,
            byte_cnt: 1_024,
            req_cnt: 10,
            in_byte: 512,
            out_byte: 512,
            lua_cpu_ns: 0,
          },
        )
        .await?;
      }
    }
    txn.commit().await?;

    let plat_auth = try_auth_lookup(plat_org, plat_db, plat_root)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);
    let _ = query(&mut sess, "SELECT 1")
      .await
      .map_err(|(state, msg)| format!("warmup query failed ({state}): {msg}"))?;
    let sql = format!(
      "SELECT tenant_id, period_ts, subject_id FROM anydb.usage_rollup \
       WHERE tenant_id = {} AND period_ts = 202503 AND subject_id = 202 LIMIT 1",
      target_tenant.get(),
    );
    *metric.scan_prefix_filter.borrow_mut() = Some(row_prefix(
      true,
      &target_tenant.get().to_be_bytes(),
      UsageRollupRow::TABLE,
    )?);
    metric.reset();
    let rows = query(&mut sess, &sql)
      .await
      .map_err(|(state, msg)| format!("query failed ({state}): {msg}"))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
      rows[0][0].as_deref(),
      Some(target_tenant.get().to_string().as_str())
    );
    assert_eq!(rows[0][1].as_deref(), Some("202503"));
    assert_eq!(rows[0][2].as_deref(), Some("202"));
    let page_limit = u32::try_from(DEFAULT_CHUNK_ROW_CNT)?;
    assert_eq!(
      metric.filtered_scan_limit_li.borrow().as_slice(),
      &[page_limit],
      "LIMIT must stop after the first qualifying page"
    );

    // Restart the same statement shape with a predicate matching only the tail.
    metric.reset();
    let tail_sql = sql.replace("subject_id = 202", &format!("subject_id = {subject_cnt}"));
    let tail = query(&mut sess, &tail_sql)
      .await
      .map_err(|(state, msg)| format!("tail query failed ({state}): {msg}"))?;
    assert_eq!(tail.len(), 1);
    assert_eq!(
      tail[0][2].as_deref(),
      Some(subject_cnt.to_string().as_str())
    );
    assert_eq!(
      metric.filtered_scan_limit_li.borrow().as_slice(),
      &[page_limit; 3],
      "the filter must resume across both full pages"
    );

    // LATERAL resets the right scan after each left row. Both matches are on
    // the first page, so a leaked resume handle would lose the second one.
    let lateral = query(
      &mut sess,
      "SELECT picked.subject_id FROM (VALUES (1), (2)) AS wanted(id), \
         LATERAL (SELECT subject_id FROM anydb.usage_rollup AS u \
                  WHERE u.subject_id = wanted.id LIMIT 1) AS picked ORDER BY picked.subject_id",
    )
    .await
    .map_err(|(state, msg)| format!("lateral rescan failed ({state}): {msg}"))?;
    assert_eq!(
      lateral,
      vec![vec![Some(String::from("1"))], vec![Some(String::from("2"))]]
    );

    // The full aggregate must see every handle exactly once, including page boundaries.
    let all = query(
      &mut sess,
      "SELECT count(*), count(DISTINCT subject_id) FROM anydb.usage_rollup",
    )
    .await
    .map_err(|(state, msg)| format!("aggregate failed ({state}): {msg}"))?;
    assert_eq!(
      all,
      vec![vec![
        Some((subject_cnt * 2).to_string()),
        Some(subject_cnt.to_string())
      ]]
    );
    Ok(())
  }))
}
