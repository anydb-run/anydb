//! r4c3b2a startup trigger: a cold load adopts the pre-mapping HNSW graph rows
//! of every resident index, a finished marker makes the next cold load skip,
//! and the marker keeps later legacy rows from being adopted after the pass.
//!
//! The vector type and the HNSW access method come from the `vector`
//! extension, so the suite shares the `pgvector` feature gate of the other
//! HNSW sessions.

#![cfg(feature = "pgvector")]

use std::thread::Builder;

use anydb_base::IndexId;
mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_index::{
  BACKFILL_TAG, HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, REVERSE_TAG, VectorMetric,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SessionExecSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn on_worker<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(f)
    .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
    .join()
    .map_err(|_| -> Box<dyn error::Error> { "test worker panicked".into() })?
    .map_err(|err| err.into())
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Reads the first cell of the single row a scalar query returns.
async fn scalar_text(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  let cell = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .ok_or("scalar query returned no cell")?
    .unwrap_or_default();
  Ok(String::from_utf8_lossy(cell).into_owned())
}

/// Counts the rows of one mapping tag directly under the index prefix.
fn mapping_row_cnt(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  tag: u8,
) -> Result<u64, Box<dyn error::Error>> {
  let base = spec.base_prefix()?;
  let end = anydb_base::strinc(&base).ok_or("index prefix has no upper bound")?;
  let packed = codec.pack_range(&base, &end);
  let pair_li = cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 10_000);
  Ok(
    pair_li
      .iter()
      .filter(|(key, _)| {
        codec
          .strip_key(key)
          .is_ok_and(|logical| logical.get(base.len()) == Some(&tag))
      })
      .count() as u64,
  )
}

#[test]
fn cold_load_backfills_the_legacy_graph_once() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let (tenant, database, role) = engine
        .seed(
          "r4c3b2a",
          "r4c3b2a_db",
          "r4c3b2a_user",
          TimeoutCeiling::default(),
        )
        .await
        .map_err(|err| err.to_string())?;
      let auth = auth_lookup(tenant.clone(), database.clone(), role)
        .identity
        .clone();
      let engine = Rc::new(engine);
      let mut session = EmbedSqlSession::new(engine.clone(), auth);
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE bf_legacy (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX bf_legacy_hnsw ON bf_legacy USING hnsw (emb vector_l2_ops)",
      )
      .await?;

      let phys_table_id = scalar_text(
        &mut session,
        "SELECT relfilenode::text FROM pg_class WHERE relname = 'bf_legacy' AND relkind = 'r'",
      )
      .await?
      .parse::<i64>()
      .map_err(|err| format!("relfilenode: {err}"))?;
      let index_id = scalar_text(
        &mut session,
        "SELECT oid::text FROM pg_class WHERE relname = 'bf_legacy_hnsw' AND relkind = 'i'",
      )
      .await?
      .parse::<u64>()
      .map_err(|err| format!("index oid: {err}"))?;
      let spec = KvHnsw {
        phys_table_id,
        index_id: IndexId::new(index_id),
        scope_id: None,
      };
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;

      let budget = TimeoutBudget::empty();
      let mut probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)?;
      // The pre-mapping write path left graph rows without a mapping pair, so
      // the legacy graph is written here directly through the raw index.
      for (id, vector) in [
        (1_i64, [1.0_f32, 0.0, 0.0]),
        (2, [0.0, 1.0, 0.0]),
        (3, [0.0, 0.0, 1.0]),
      ] {
        probe
          .put_node(id as u64, &vector, &[], budget)
          .await
          .map_err(|err| err.to_string())?;
      }
      // The config row written by the first graph write proves the prefix
      // derived from the SQL-visible ids is the one the index lives under.
      let ts = cluster.tso_one();
      assert!(
        cluster
          .get_value(&codec.pack_key(&spec.meta_key()?), ts)
          .is_some()
      );
      for id in 1..=3_i64 {
        let legacy = probe
          .probe_mapping(id as u64, &Handle::Int(id), budget)
          .await?;
        assert!(
          legacy.graph_without_mapping(),
          "node {id} was already mapped before the startup pass"
        );
      }

      // A stale scope makes the next statement reload, and the reload runs the
      // startup backfill after the intent replay.
      engine.mark_db_stale(tenant.tenant_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM bf_legacy").await?;

      for id in 1..=3_i64 {
        let raw = Handle::Int(id).encode_handle();
        assert_eq!(probe.handle_of_node(id as u64, budget).await?, Some(raw));
        assert_eq!(
          probe.node_of_handle(&Handle::Int(id), budget).await?,
          Some(id as u64)
        );
      }
      assert_eq!(mapping_row_cnt(&cluster, &codec, &spec, HANDLE_TAG)?, 3);
      assert_eq!(mapping_row_cnt(&cluster, &codec, &spec, REVERSE_TAG)?, 3);
      let mut marker = spec.base_prefix()?;
      marker.push(BACKFILL_TAG);
      let ts = cluster.tso_one();
      assert_eq!(
        cluster.get_value(&codec.pack_key(&marker), ts),
        Some(vec![1_u8])
      );

      // A legacy row written after the finished pass stays unmapped: the
      // marker keeps every later cold load from rescanning, and the bind
      // policy keeps its node from being silently reused meanwhile.
      probe
        .put_node(4, &[0.0, 0.0, 1.0], &[], budget)
        .await
        .map_err(|err| err.to_string())?;
      engine.mark_db_stale(tenant.tenant_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM bf_legacy").await?;
      assert_eq!(mapping_row_cnt(&cluster, &codec, &spec, HANDLE_TAG)?, 3);
      assert_eq!(probe.handle_of_node(4, budget).await?, None);
      let late = probe.probe_mapping(4, &Handle::Int(4), budget).await?;
      assert!(late.graph_without_mapping());

      // The production write path binds instead: a committed row owns both a
      // graph node and its mapping pair without waiting for a startup pass.
      run_sql(&mut session, "INSERT INTO bf_legacy VALUES (5, '[0,0,2]')").await?;
      let bound_raw = Handle::Int(5).encode_handle();
      assert_eq!(probe.handle_of_node(5, budget).await?, Some(bound_raw));
      assert_eq!(
        probe.node_of_handle(&Handle::Int(5), budget).await?,
        Some(5)
      );
      assert_eq!(mapping_row_cnt(&cluster, &codec, &spec, HANDLE_TAG)?, 4);
      assert_eq!(mapping_row_cnt(&cluster, &codec, &spec, REVERSE_TAG)?, 4);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
