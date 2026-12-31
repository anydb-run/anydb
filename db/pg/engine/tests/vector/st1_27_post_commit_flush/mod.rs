//! ST1_27: post-commit failures and cancellations preserve the durable
//! transaction, its notifications, locks and recoverable index intents.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_index::{HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, REVERSE_TAG, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::KeyspaceCodec;
use hio_sync::AbortSource;
use ordkey::{encode_i64_arr, prefix_end};

use crate::{
  hnsw::{run_sql, scalar_text},
  mapping::{index_spec, raw_delete_li, raw_put_li},
  support::{self, TestPlane},
};

mod batch;
mod cancel;
mod failure;
mod gate;
mod semantics;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;
type RawPair = (Vec<u8>, Vec<u8>);

fn pgerr(err: Box<PgDiag>) -> TestError {
  format!("{} ({})", err.message, err.sqlstate).into()
}

/// Key `prefix || tag || u64_be(node)` of one node-scoped row.
fn node_row_key(spec: &KvHnsw, tag: u8, node: u64) -> Result<Vec<u8>, TestError> {
  let mut key = spec.base_prefix()?;
  key.push(tag);
  key.extend_from_slice(&node.to_be_bytes());
  Ok(key)
}

/// Reads and decodes the vector row of one node.
async fn vector_of_node<B: KvStore + Clone + 'static>(
  store: &B,
  spec: &KvHnsw,
  node: u64,
) -> Result<Option<Vec<f32>>, TestError> {
  match store
    .get(&spec.vector_key(node)?, None, None)
    .await
    .map_err(|err| -> TestError { err.to_string().into() })?
  {
    Some(raw) => Ok(Some(
      anydb_index::decode_vector(&raw).map_err(|err| -> TestError { err.to_string().into() })?,
    )),
    None => Ok(None),
  }
}

/// Engine, store, session and KV probe handles of one isolated database.
struct Fx<B: KvStore + Clone + 'static, P: anydb_spi_tenant::TenantPlaneSpi + 'static> {
  engine: Rc<EngineCtx<B, P>>,
  cluster: MockKvCluster,
  codec: KeyspaceCodec,
  auth: SessionIdentity,
  session: EmbedSqlSession<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl<B: KvStore + Clone + 'static, P: anydb_spi_tenant::TenantPlaneSpi + 'static> Fx<B, P> {
  fn new_session(&self) -> EmbedSqlSession<B, P> {
    EmbedSqlSession::new(Rc::clone(&self.engine), self.auth.clone())
  }

  async fn exec(&mut self, sql: &str) -> Result<(), TestError> {
    run_sql(&mut self.session, sql).await
  }

  async fn scalar(&mut self, sql: &str) -> Result<String, TestError> {
    scalar_text(&mut self.session, sql).await
  }

  async fn vector_table(&mut self, table: &str) -> Result<KvHnsw, TestError> {
    self.exec("CREATE EXTENSION IF NOT EXISTS vector").await?;
    self
      .exec(&format!(
        "CREATE TABLE {table} (id int PRIMARY KEY, emb vector(3))"
      ))
      .await?;
    self
      .exec(&format!(
        "CREATE INDEX {table}_hnsw ON {table} USING hnsw (emb vector_l2_ops)"
      ))
      .await?;
    index_spec(&mut self.session, table, &format!("{table}_hnsw"), "i").await
  }

  async fn forge_node(&self, spec: &KvHnsw, node: u64) -> Result<Vec<u8>, TestError> {
    let forged_key = node_row_key(spec, HANDLE_TAG, node)?;
    let mut forged_value = vec![0_u8];
    forged_value.extend_from_slice(&encode_i64_arr(9999));
    raw_put_li(
      &self.cluster,
      &self.codec,
      vec![(forged_key.clone(), forged_value)],
    )
    .await?;
    Ok(forged_key)
  }

  async fn forge_existing_node(&self, spec: &KvHnsw, node: u64) -> Result<Vec<u8>, TestError> {
    let mut rev_key = spec.base_prefix()?;
    rev_key.push(REVERSE_TAG);
    rev_key.push(0_u8);
    let id = i64::try_from(node).map_err(|err| err.to_string())?;
    rev_key.extend_from_slice(&Handle::Int(id).encode_handle());
    raw_delete_li(&self.cluster, &self.codec, &[rev_key]).await?;
    self.forge_node(spec, node).await
  }

  async fn intent_pair_li(&self) -> Result<Vec<RawPair>, TestError> {
    let begin = anydb_catalog::hnsw_intent_db_prefix(self.org_id.get(), self.db_id.get());
    let end = prefix_end(&begin).ok_or("intent prefix has no end")?;
    Ok(
      self
        .engine
        .kv_backend()
        .scan(&KeyRange::forward(begin, end, 100), None, None)
        .await
        .map_err(|err| -> TestError { err.to_string().into() })?
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect(),
    )
  }

  async fn assert_locks_free(&self, table: &str, advisory_key: i64) -> Result<(), TestError> {
    let mut probe = self.new_session();
    run_sql(&mut probe, "BEGIN").await?;
    let adv = scalar_text(
      &mut probe,
      &format!("SELECT pg_try_advisory_xact_lock({advisory_key})"),
    )
    .await?;
    assert_eq!(adv, "t", "advisory lock must be released");
    {
      let locked = probe
        .execute_simple(
          &format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT"),
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await;
      assert!(locked.is_ok(), "table lock must be released");
    }
    run_sql(&mut probe, "ROLLBACK").await?;
    Ok(())
  }

  async fn recover(
    &mut self,
    table: &str,
    spec: &KvHnsw,
    forged_key: Vec<u8>,
    node: u64,
    expected: Vec<f32>,
  ) -> Result<(), TestError> {
    raw_delete_li(&self.cluster, &self.codec, &[forged_key]).await?;
    self.engine.mark_db_stale(self.org_id, self.db_id, 0, None);
    run_sql(&mut self.session, &format!("SELECT count(*) FROM {table}")).await?;
    assert!(
      self.intent_pair_li().await?.is_empty(),
      "the replay must consume its intent rows"
    );
    let probe = KvHnswIndex::new(self.engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
      .map_err(|err| err.to_string())?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Int(i64::try_from(node).map_err(|err| err.to_string())?);
    assert_eq!(
      probe
        .node_of_handle(&handle, budget)
        .await
        .map_err(|err| err.to_string())?,
      Some(node)
    );
    assert_eq!(
      probe
        .handle_of_node(node, budget)
        .await
        .map_err(|err| err.to_string())?,
      Some(handle.encode_handle())
    );
    assert_eq!(
      vector_of_node(&self.engine.kv_backend(), spec, node).await?,
      Some(expected)
    );
    Ok(())
  }
}

fn take_notifies<B: KvStore + Clone + 'static, P: anydb_spi_tenant::TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
) -> Vec<(String, String)> {
  session.take_notification_li()
}

async fn seed_fx<B: KvStore + Clone + 'static, P: anydb_spi_tenant::TenantPlaneSpi + 'static>(
  engine: Rc<EngineCtx<B, P>>,
  cluster: MockKvCluster,
  codec: KeyspaceCodec,
  tag: &str,
) -> Result<Fx<B, P>, TestError> {
  let (org, database, role) = engine
    .seed(
      tag,
      &format!("{tag}_db"),
      &format!("{tag}_user"),
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  Ok(Fx {
    engine,
    cluster,
    codec,
    auth,
    session,
    org_id,
    db_id,
  })
}

async fn mock_fx(tag: &str) -> Result<Fx<ScopedMemKvStore, TestPlane>, TestError> {
  let cfg = AnyDbConfig::default();
  let (engine, cluster) = support::engine_parts(&cfg).map_err(|err| err.to_string())?;
  let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
  seed_fx(Rc::new(engine), cluster, codec, tag).await
}
