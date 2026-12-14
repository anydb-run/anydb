//! r4c3b2b production wiring: every HNSW graph write allocates its node
//! through the persisted handle mapping, a materialized-view refresh leaves a
//! mapping row per staged row, and a replayed intent keeps its binding across
//! both the bound and the pre-mapping layout.
//!
//! The vector type and the HNSW access method come from the `vector`
//! extension, so the suite shares the `pgvector` feature gate of the other
//! HNSW sessions.

#![cfg(feature = "pgvector")]

use std::thread::Builder;

use anydb_base::IndexId;

mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, biject64, unbiject64};
use anydb_index::{
  HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, REVERSE_TAG, VectorMetric, decode_vector, hnsw_node_id,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SessionExecSpi};
use anydb_runtime::AnyDbConfig;
use anydb_tuple::decode_i64;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Boxed error used by the raw mapping helpers.
type TestError = Box<dyn error::Error>;
/// `(node, space, handle_raw)` of one forward mapping row.
type MappingPair = (u64, u8, Vec<u8>);
/// Packed logical key and its optional value write.
type PackedPair = (Vec<u8>, Option<Vec<u8>>);
/// Raw logical key and value pair.
type RawPair = (Vec<u8>, Vec<u8>);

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

/// Reads one object identifier from `pg_class`.
async fn relation_id(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  relname: &str,
  relkind: &str,
  column: &str,
) -> Result<u64, Box<dyn error::Error>> {
  let sql =
    format!("SELECT oid::text FROM pg_class WHERE relname = '{relname}' AND relkind = '{relkind}'");
  scalar_text(session, &sql)
    .await?
    .parse::<u64>()
    .map_err(|err| format!("{column}: {err}").into())
}

/// Key `prefix || tag || u64_be(biject64(node))` of one node-scoped row.
fn node_row_key(spec: &KvHnsw, tag: u8, node: u64) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut key = spec.base_prefix()?;
  key.push(tag);
  key.extend_from_slice(&biject64(node).to_be_bytes());
  Ok(key)
}

/// Reverse mapping key `prefix || r || space || handle_raw` of one handle.
fn reverse_row_key(spec: &KvHnsw, space: u8, raw: &[u8]) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  key.push(space);
  key.extend_from_slice(raw);
  Ok(key)
}

/// `(node, space, handle_raw)` of every forward mapping row of one index.
fn mapping_pair_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
) -> Result<Vec<MappingPair>, TestError> {
  let base = spec.base_prefix()?;
  let end = anydb_base::strinc(&base).ok_or("index prefix has no upper bound")?;
  let packed = codec.pack_range(&base, &end);
  let pair_li = cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 10_000);
  let mut out = Vec::new();
  for (key, value) in pair_li {
    let logical = codec
      .strip_key(&key)
      .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?;
    if logical.get(base.len()) != Some(&HANDLE_TAG) {
      continue;
    }
    let raw_node = logical
      .get(base.len() + 1..base.len() + 9)
      .ok_or("mapping row has no node tail")?;
    let node = unbiject64(u64::from_be_bytes(raw_node.try_into()?));
    let (&space, raw) = value.split_first().ok_or("mapping row has no space byte")?;
    out.push((node, space, raw.to_vec()));
  }
  Ok(out)
}

/// Deletes raw logical keys through one mock commit.
fn raw_delete_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
) -> Result<(), Box<dyn error::Error>> {
  let packed_li: Vec<PackedPair> = key_li
    .iter()
    .map(|key| (codec.pack_key(key), None))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(packed_li, start_ts, commit_ts, 0);
  Ok(())
}

/// Commits raw logical key-value pairs through one mock transaction.
fn raw_put_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  pair_li: Vec<RawPair>,
) -> Result<(), Box<dyn error::Error>> {
  let packed_li: Vec<PackedPair> = pair_li
    .into_iter()
    .map(|(key, value)| (codec.pack_key(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(packed_li, start_ts, commit_ts, 0);
  Ok(())
}

/// Reads and decodes the vector row of one node.
fn vector_of_node(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  node: u64,
) -> Result<Option<Vec<f32>>, TestError> {
  match cluster.get_value(&codec.pack_key(&spec.vector_key(node)?), cluster.tso_one()) {
    Some(raw) => Ok(Some(
      decode_vector(&raw).map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?,
    )),
    None => Ok(None),
  }
}

/// Whether one node carries a tombstone row.
fn tombstone_exists(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  node: u64,
) -> Result<bool, Box<dyn error::Error>> {
  Ok(
    cluster
      .get_value(
        &codec.pack_key(&spec.tombstone_key(node)?),
        cluster.tso_one(),
      )
      .is_some(),
  )
}

/// Seeds one session over an isolated database of one fresh engine.
async fn bind_session(
  engine: &Rc<support::MockEngine>,
  tag: &str,
) -> Result<EmbedSqlSession<MockTiKvClient>, Box<dyn error::Error>> {
  let (tenant, database, role) = engine
    .seed(
      tag,
      &format!("{tag}_db"),
      &format!("{tag}_user"),
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

/// The spec of the HNSW index one SQL-named relation lives under.
async fn index_spec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  table: &str,
  index: &str,
  relkind: &str,
) -> Result<KvHnsw, Box<dyn error::Error>> {
  let phys_raw = scalar_text(
    session,
    &format!("SELECT relfilenode::text FROM pg_class WHERE relname = '{table}'"),
  )
  .await
  .map_err(|err| format!("relfilenode probe of {table}: {err}"))?;
  let phys_table_id = phys_raw
    .parse::<i64>()
    .map_err(|err| format!("relfilenode of {table}: {err}"))?;
  let index_id = relation_id(session, index, relkind, "index oid").await?;
  Ok(KvHnsw {
    phys_table_id,
    index_id: IndexId::new(index_id),
    scope_id: None,
  })
}

/// Asserts the integer-handle node identity: the primary-key bit pattern is
/// the node id, which is the pivot the direct `row_id as u64` writes relied
/// on.
#[test]
fn int_handle_node_id_matches_the_row_bit_pattern() -> TestResult {
  for row_id in [0_i64, 1, -1, 4_096, i64::MAX] {
    assert_eq!(hnsw_node_id(&Handle::Int(row_id)), row_id as u64);
  }
  Ok(())
}

/// A common handle whose hint collides with an unmapped graph never steals
/// that node: the bound write re-hashes to a free node, keeps both vectors,
/// and a delete touches only the node its own mapping names.
///
/// A real second preimage of the hint hash is not constructible through SQL,
/// so the collision is synthesized exactly as the binder sees it: the graph
/// rows of another row stand on this row's zero-salt hint while its mapping
/// pair is absent.
#[test]
fn common_hint_collision_keeps_every_row_apart() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let engine = Rc::new(engine);
      let mut session = bind_session(&engine, "r4c3b2bc").await?;
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE hv_bind (id text PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX hv_bind_hnsw ON hv_bind USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "hv_bind", "hv_bind_hnsw", "i").await?;
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();
      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;

      run_sql(
        &mut session,
        "INSERT INTO hv_bind VALUES ('r', '[1,0,0]'), ('q', '[3,0,0]')",
      )
      .await?;
      let pair_li = mapping_pair_li(&cluster, &codec, &spec)?;
      assert_eq!(pair_li.len(), 2, "each bound row owns one mapping pair");
      // The staged rows are told apart by their own graph vectors, and each
      // node must equal the salt-zero hint of its bound handle.
      let mut pair_of: [(u64, Vec<u8>); 2] = [(0, Vec::new()), (0, Vec::new())];
      for (node, space, raw) in &pair_li {
        assert_eq!(*space, 1, "a text primary key binds in the common space");
        assert_eq!(
          *node,
          hnsw_node_id(&Handle::Common(raw.clone())),
          "a clean bind lands on the zero-salt hint"
        );
        let slot = match vector_of_node(&cluster, &codec, &spec, *node)? {
          Some(vector) if vector == [1.0, 0.0, 0.0] => 0,
          Some(vector) if vector == [3.0, 0.0, 0.0] => 1,
          other => return Err(format!("unexpected bound vector {other:?}").into()),
        };
        pair_of[slot] = (*node, raw.clone());
      }
      let (node_r, raw_r) = pair_of[0].clone();
      let (node_q, raw_q) = pair_of[1].clone();

      // Synthesize the collision: row r's hint node keeps its graph rows but
      // loses its mapping pair, exactly the state a colliding pre-mapping row
      // would present to the next bind of r.
      let legacy_key_li = [
        node_row_key(&spec, HANDLE_TAG, node_r)?,
        reverse_row_key(&spec, 1, &raw_r)?,
      ];
      raw_delete_li(&cluster, &codec, &legacy_key_li)?;

      run_sql(
        &mut session,
        "UPDATE hv_bind SET emb = '[2,0,0]' WHERE id = 'r'",
      )
      .await?;
      let rebound = probe
        .node_of_handle(&Handle::Common(raw_r.clone()), budget)
        .await
        .map_err(|err| err.to_string())?
        .ok_or("row r lost its binding after the rebind")?;
      assert_ne!(rebound, node_r, "the colliding legacy node was reused");
      assert_eq!(
        probe
          .handle_of_node(rebound, budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(raw_r.clone())
      );
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, rebound)?,
        Some(vec![2.0, 0.0, 0.0])
      );
      // The unmapped graph rows of the colliding node stay untouched.
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, node_r)?,
        Some(vec![1.0, 0.0, 0.0])
      );
      assert!(!tombstone_exists(&cluster, &codec, &spec, node_r)?);

      // Deleting the now bound row tombstones exactly its own node.
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'r'").await?;
      assert!(tombstone_exists(&cluster, &codec, &spec, rebound)?);
      assert!(!tombstone_exists(&cluster, &codec, &spec, node_r)?);
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, node_r)?,
        Some(vec![1.0, 0.0, 0.0])
      );

      // An unbound delete cleans its own legacy shadow at the zero-salt hint
      // instead of leaking it: row q loses its mapping pair first.
      let legacy_key_li = [
        node_row_key(&spec, HANDLE_TAG, node_q)?,
        reverse_row_key(&spec, 1, &raw_q)?,
      ];
      raw_delete_li(&cluster, &codec, &legacy_key_li)?;
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'q'").await?;
      assert!(tombstone_exists(&cluster, &codec, &spec, node_q)?);
      // The unrelated legacy node of r is never touched by q's cleanup.
      assert!(!tombstone_exists(&cluster, &codec, &spec, node_r)?);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// A materialized-view refresh binds every staged row, so the swapped-in
/// graph carries a mapping pair per vector row instead of bare `row_id`
/// addresses.
#[test]
fn matview_refresh_binds_the_staging_graph() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let engine = Rc::new(engine);
      let mut session = bind_session(&engine, "r4c3b2bm").await?;
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE mv_src (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "INSERT INTO mv_src VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE MATERIALIZED VIEW mv_bnd AS SELECT id, emb FROM mv_src",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX mv_bnd_hnsw ON mv_bnd USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      run_sql(&mut session, "REFRESH MATERIALIZED VIEW mv_bnd").await?;

      // The backing relation is resolved through a suffix match: an equality
      // predicate on a name with leading underscores scans empty on this
      // virtual relation.
      let phys_table_id = scalar_text(
        &mut session,
        "SELECT relfilenode::text FROM pg_class \
         WHERE relkind = 'r' AND relname LIKE '%mv_bnd'",
      )
      .await?
      .parse::<i64>()
      .map_err(|err| format!("backing relfilenode: {err}"))?;
      let index_id = relation_id(&mut session, "mv_bnd_hnsw", "i", "index oid").await?;
      let spec = KvHnsw {
        phys_table_id,
        index_id: IndexId::new(index_id),
        scope_id: None,
      };
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let pair_li = mapping_pair_li(&cluster, &codec, &spec)?;
      assert_eq!(pair_li.len(), 2, "one bound mapping pair per staged row");
      for (node, space, raw) in &pair_li {
        assert_eq!(*space, 0, "an allocated row id binds in the int space");
        // An integer forward row stores the bare comparable `i64` of the row
        // id, exactly the form `Handle::encode_handle` writes.
        let value = decode_i64(raw).map_err(|err| err.to_string())?;
        assert_eq!(*node, value as u64);
        assert_eq!(hnsw_node_id(&Handle::Int(value)), *node);
      }
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// A replayed intent keeps its graph write and its mapping: the bound layout
/// allocates through the mapping, and the pre-mapping layout lands on its
/// bare node where the startup backfill adopts it.
#[test]
fn intent_replay_keeps_new_and_legacy_layouts() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let (tenant, database, role) = engine
        .seed(
          "r4c3b2bi",
          "r4c3b2bi_db",
          "r4c3b2bi_user",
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
        "CREATE TABLE it_wired (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX it_wired_hnsw ON it_wired USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "it_wired", "it_wired_hnsw", "i").await?;
      // The intent addresses the index registry by its logical table id,
      // which only the resident directory knows.
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(tenant.tenant_id, database.db_id, "it_wired")
        .ok_or("table it_wired is not resident")?
        .meta
        .table_id
        .get();
      let index_id = spec.index_id.get();
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();

      // Pre-mapping layout: tag | table | index | node | vector.
      let mut legacy = Vec::with_capacity(1 + 8 * 3 + 12);
      legacy.push(1_u8);
      legacy.extend_from_slice(&table_id.to_be_bytes());
      legacy.extend_from_slice(&index_id.to_be_bytes());
      legacy.extend_from_slice(&77_u64.to_be_bytes());
      legacy.extend_from_slice(&1.0_f32.to_le_bytes());
      legacy.extend_from_slice(&0.0_f32.to_le_bytes());
      legacy.extend_from_slice(&0.0_f32.to_le_bytes());
      // Bound layout: layout | tag | table | index | f32_n | vector | space |
      // handle.
      let mut bound = Vec::with_capacity(1 + 1 + 8 * 2 + 4 + 12 + 1 + 8);
      bound.push(2_u8);
      bound.push(1_u8);
      bound.extend_from_slice(&table_id.to_be_bytes());
      bound.extend_from_slice(&index_id.to_be_bytes());
      bound.extend_from_slice(&3_u32.to_be_bytes());
      bound.extend_from_slice(&0.0_f32.to_le_bytes());
      bound.extend_from_slice(&1.0_f32.to_le_bytes());
      bound.extend_from_slice(&0.0_f32.to_le_bytes());
      bound.push(0_u8);
      bound.extend_from_slice(&88_i64.to_be_bytes());
      let intent_li = [
        (
          anydb_catalog::hnsw_intent_key(tenant.tenant_id.get(), database.db_id.get(), 101, 0),
          legacy,
        ),
        (
          anydb_catalog::hnsw_intent_key(tenant.tenant_id.get(), database.db_id.get(), 102, 0),
          bound,
        ),
      ];
      raw_put_li(&cluster, &codec, intent_li.to_vec())?;

      // A stale scope makes the next statement reload, replay both intents
      // and adopt the legacy node afterwards.
      engine.mark_db_stale(tenant.tenant_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_wired").await?;

      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      let intent_begin =
        anydb_catalog::hnsw_intent_db_prefix(tenant.tenant_id.get(), database.db_id.get());
      let intent_end = anydb_base::strinc(&intent_begin).ok_or("intent prefix has no end")?;
      let packed = codec.pack_range(&intent_begin, &intent_end);
      assert!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100)
          .is_empty(),
        "the replay kept its intent rows"
      );

      // The legacy layout landed on its bare node unmapped, and the startup
      // backfill adopted the row afterwards.
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 77)?,
        Some(vec![1.0, 0.0, 0.0])
      );
      assert_eq!(
        probe
          .node_of_handle(&Handle::Int(77), budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(77)
      );
      // The bound layout allocated through the mapping during the replay.
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 88)?,
        Some(vec![0.0, 1.0, 0.0])
      );
      let raw_88 = Handle::Int(88).encode_handle();
      assert_eq!(
        probe
          .handle_of_node(88, budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(raw_88)
      );
      assert_eq!(hnsw_node_id(&Handle::Int(88)), 88_u64);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
