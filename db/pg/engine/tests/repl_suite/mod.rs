//! Replication backend storage contract over the mock catalog.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{ColId, SqlType, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_fts::TiKvGinStore;
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{
  EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage, auth::auth_lookup,
  parse_conninfo,
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplFrame, ReplMsg, ReplStreamSpi, SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{
  InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState, Origin, PgReplStream,
  ReplBackend, ReplConfig, SlotState, SnapshotRecord, SslMode, StreamSetup, StreamingMode,
  slot_key, snapshot_key,
};
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{support, support::SimEngine};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Searches one committed GIN index through an independent snapshot.
async fn gin_hit_li(
  engine: &EngineCtx<MockTiKvClient>,
  parent_id: u64,
  col_id: ColId,
  query: &TsQuery,
) -> Result<Vec<Handle>, Box<dyn error::Error>> {
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  let budget = txn.budget();
  let mut store = TiKvGinStore::new(&mut txn);
  engine
    .tier2
    .gin_search(&mut store, parent_id, col_id, query, budget)
    .await
    .ok_or("missing gin")?
    .map_err(Into::into)
}

#[test]
fn catalog_rows_support_lease_style_compare_and_put() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut backend = engine.repl_backend_with::<MockCdcFeed, _>(
      tenant.tenant_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().expect("mock engine")),
    );
    assert_eq!(backend.keyspace_id(), engine.probe().keyspace.id().get());
    assert_eq!(backend.cluster_id(), 7);
    let key = b"repl/slot/s1";
    assert!(backend.get(key).await?.is_none());
    backend.put(key, b"epoch-1").await?;
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-1".as_slice())
    );
    assert!(
      !backend
        .compare_and_put(key, Some(b"stale"), b"epoch-2")
        .await?
    );
    assert!(
      backend
        .compare_and_put(key, Some(b"epoch-1"), b"epoch-2")
        .await?
    );
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-2".as_slice())
    );
    backend.delete(key).await?;
    assert!(backend.get(key).await?.is_none());
    // The same writes are visible through the CDC feed.
    let batch = backend
      .poll(0)
      .await?
      .ok_or("the committed writes must reach the CDC feed")?;
    assert!(!batch.event_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row[idx]
    .as_deref()
    .map(|b| String::from_utf8_lossy(b).into_owned())
    .unwrap_or_default()
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|c| c.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

fn push_pgoutput_frame(msg: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  msg.encode(PgOutputVersion::V4, &mut out).expect("encode");
  out
}

mod backend;
mod inbound;
mod partition;
mod pgadmin;
mod publisher;
