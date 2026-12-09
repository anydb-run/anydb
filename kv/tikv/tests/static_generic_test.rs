//! Static backend contracts and `RcCheckTs` protocol behaviour of the simulator.

use std::{error, slice, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  ClusterBackend, GetReq, GrpcCdcSource, KvClient, KvError, MockCluster, MockTiKvClient, PdClient,
  ReadMode, TiKvClient, TiKvTxn, TikvCluster, TxnCfg, TxnMode,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Trait implemented only by one type and itself.
trait Same<T> {}
impl<T> Same<T> for T {}

/// Asserts two types are the same at compile time.
fn assert_same<A: Same<B>, B>() {}

#[test]
fn tikv_cluster_binds_static_backend_types() {
  assert_same::<<TikvCluster as ClusterBackend>::Kv, TiKvClient>();
  assert_same::<<TikvCluster as ClusterBackend>::Keyspace, PdClient>();
  assert_same::<<TikvCluster as ClusterBackend>::Gc, PdClient>();
  assert_same::<<TikvCluster as ClusterBackend>::Cdc, GrpcCdcSource>();
  // A generic consumer resolves every associated type without a vtable.
  fn cluster_kv<C: ClusterBackend>(kv: C::Kv) -> C::Kv {
    kv
  }
  let _ = cluster_kv::<TikvCluster> as fn(TiKvClient) -> TiKvClient;
}

fn get_req(key: Vec<u8>, ts: u64) -> GetReq {
  GetReq {
    key_li: vec![key],
    ts,
    mode: ReadMode::RcCheckTs,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  }
}

#[test]
fn check_ts_read_reports_newer_commit_as_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = b"ssi-key".to_vec();
    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"value")?;
    let outcome = writer.commit().await?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let err = match client
      .get(get_req(key.clone(), outcome.commit_ts - 1))
      .await
    {
      Err(err) => err,
      Ok(_) => return Err("expected a conflict".into()),
    };
    assert!(matches!(err, KvError::Conflict));
    let value_li = client.get(get_req(key, outcome.commit_ts)).await?;
    assert_eq!(
      value_li.first().and_then(Option::as_deref),
      Some(&b"value"[..])
    );
    Ok(())
  })
}

#[test]
fn check_ts_read_reports_live_lock_as_locked() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = b"locked-key".to_vec();
    let cfg = TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    };
    let mut owner =
      TiKvTxn::begin_mock(cluster.clone(), codec.clone(), cfg, TimeoutBudget::empty()).await?;
    owner.put(&key, b"pending")?;
    owner.lock(slice::from_ref(&key), false).await?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let err = match client
      .get(get_req(key, owner.start_ts().saturating_add(1)))
      .await
    {
      Err(err) => err,
      Ok(_) => return Err("expected a locked key".into()),
    };
    assert!(matches!(err, KvError::KeyLocked(_)));
    Ok(())
  })
}
