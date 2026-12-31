//! A seeded SQL session with observable KV reads for foreign key tests.

use std::{error, rc::Rc};

use anydb_base::{TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};

use crate::{
  probe_store::{ProbeCdcFeed, ProbeMetric, ProbeStore},
  support,
  support::TestPlane,
};

pub(super) type ProbeEngine = EngineCtx<ProbeStore, TestPlane>;
pub(super) type ProbeInstance = AnyDbInstance<ProbeStore, TestPlane, ProbeCdcFeed>;
pub(super) type ProbeSession = EmbedSqlSession<ProbeStore, TestPlane>;

pub(super) fn probe_engine(
  cfg: &AnyDbConfig,
) -> anydb_pg_engine::Result<(ProbeEngine, Rc<ProbeMetric>)> {
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = TestPlane::new();
  let engine =
    EngineCtx::from_backend_with_keyspace_and_plane(client, keyspace, Rc::new(plane), cfg)?;
  Ok((engine, metric))
}

pub(super) async fn setup_probe()
-> Result<(ProbeInstance, ProbeSession, Rc<ProbeMetric>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let (engine, metric) = probe_engine(&cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let session = EmbedSqlSession::new(
    handle,
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((instance, session, metric))
}
