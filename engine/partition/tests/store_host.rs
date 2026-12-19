//! Partition catalogue transitions against the real store transaction layer.

use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_catalog::{Catalog, gc_task_open_key};
use anydb_engine_spi::DestroyHost;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_partition::{
  BoundValue, Error as PartError, PartBound, PartValue, Partition, PartitionCatalogReq,
  PartitionDirectory, PartitionHost, PartitionMeta, PartitionScheme, PartitionState,
  PartitionStrategy, Result as PartResult, ScanPartOutcome, ScanReq, SchemeCfg, ValueKind,
  drop_partition,
};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

/// Prefix of the test-only catalogue row written for one partition path.
const PATH_PREFIX: &[u8] = b"/anydb/partition-test/";

/// Host that persists catalogue transitions through a real `SqlTxn<MockTiKvClient>`.
struct StoreHost {
  cluster: MockCluster,
  codec: KeyspaceCodec,
}

impl StoreHost {
  fn new() -> TestResult<Self> {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    Ok(Self { cluster, codec })
  }

  fn catalog(&self) -> TestResult<Catalog<MockTiKvClient>> {
    Ok(Catalog::new(MockTiKvClient::new(
      self.cluster.clone(),
      self.codec.clone(),
    ))?)
  }

  async fn begin(&self) -> PartResult<SqlTxn<MockTiKvClient>> {
    SqlTxn::begin(
      MockTiKvClient::new(self.cluster.clone(), self.codec.clone()),
      SqlTxnCfg::new(),
    )
    .await
    .map_err(|_| PartError::Host("failed to begin the store transaction"))
  }
}

/// Path key written by the catalogue transition.
fn path_key(path: &[usize]) -> Vec<u8> {
  let mut key = PATH_PREFIX.to_vec();
  for idx in path {
    key.extend_from_slice(&(*idx as u64).to_be_bytes());
  }
  key
}

/// One-byte durable phase tag.
fn state_tag(state: PartitionState) -> u8 {
  match state {
    PartitionState::Attached => 0,
    PartitionState::PendingDetach { .. } => 1,
    PartitionState::Detached => 2,
  }
}

fn map_store_error(_: anydb_store::Error) -> PartError {
  PartError::Host("store transaction failed")
}

impl DestroyHost for StoreHost {
  type Error = PartError;

  async fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    _budget: TimeoutBudget,
  ) -> PartResult<()> {
    let mut txn = self.begin().await?;
    txn
      .put(&gc_task_open_key(0, 0, phys_table_id as u64), b"drop")
      .map_err(map_store_error)?;
    txn.commit().await.map_err(map_store_error)?;
    Ok(())
  }
}

impl PartitionHost for StoreHost {
  async fn scan_window(
    &self,
    req_li: Vec<ScanReq>,
    _budget: TimeoutBudget,
  ) -> PartResult<Vec<ScanPartOutcome>> {
    Ok(
      req_li
        .into_iter()
        .map(|req| ScanPartOutcome {
          phys_table_id: req.phys_table_id,
          row_li: Vec::new(),
          exhausted: true,
        })
        .collect(),
    )
  }

  async fn scan_matching_any(
    &self,
    _phys_table_id: i64,
    _bound_li: &[PartBound],
    _budget: TimeoutBudget,
  ) -> PartResult<u64> {
    Ok(0)
  }

  async fn schema_barrier(&self, _schema_ver: u64, _budget: TimeoutBudget) -> PartResult<u64> {
    Ok(0)
  }

  async fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    _budget: TimeoutBudget,
  ) -> PartResult<u64> {
    let mut txn = self.begin().await?;
    let mut value = vec![state_tag(req.state)];
    if let Some(meta) = &req.partition_meta {
      value.extend_from_slice(meta.name.as_bytes());
    }
    txn
      .put(&path_key(req.path), &value)
      .map_err(map_store_error)?;
    for phys in &req.destroy_phys_li {
      txn
        .put(&gc_task_open_key(0, req.org_id, *phys as u64), b"drop")
        .map_err(map_store_error)?;
    }
    txn.commit().await.map_err(map_store_error)?;
    Ok(1)
  }
}

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn range_part(name: &str, table_id: u64, phys: i64, lower: i64, upper: i64) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Range {
      lower: vec![BoundValue::Value(val(lower))],
      upper: vec![BoundValue::Value(val(upper))],
    },
  )
}

fn default_part(name: &str, table_id: u64, phys: i64) -> Partition {
  Partition::new(PartitionMeta::new(name, table_id, phys), PartBound::Default)
}

fn scheme() -> PartResult<PartitionDirectory> {
  Ok(PartitionDirectory::new(PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      range_part("p1", 11, 101, 1, 10),
      default_part("d", 99, 9_999),
    ],
  )?))
}

#[test]
fn attach_and_drop_commit_catalogue_and_destroy_rows_together() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut host = StoreHost::new()?;
    let catalog = host.catalog()?;
    let mut dir = scheme()?;
    let budget = TimeoutBudget::empty();

    dir
      .attach(&mut host, &[], range_part("p2", 12, 102, 10, 20), budget)
      .await?;
    assert_eq!(dir.route(&[vec![val(15)]])?.phys_table_id, 102);
    let attached = catalog
      .get_raw(&path_key(&[2]), budget)
      .await?
      .expect("attach writes one committed catalogue row");
    assert_eq!(attached[0], state_tag(PartitionState::Attached));
    assert_eq!(&attached[1..], &b"p2"[..]);

    drop_partition(&mut host, &mut dir, &[0], budget).await?;
    let detached = catalog
      .get_raw(&path_key(&[0]), budget)
      .await?
      .expect("drop rewrites the catalogue row");
    assert_eq!(detached[0], state_tag(PartitionState::Detached));
    assert_eq!(
      catalog
        .get_raw(&gc_task_open_key(0, 0, 101), budget)
        .await?,
      Some(b"drop".to_vec()),
      "the destroy task commits in the same transaction"
    );
    assert_eq!(
      dir.route(&[vec![val(5)]])?.phys_table_id,
      9_999,
      "a dropped range falls back to the default"
    );
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn detached_partition_can_be_attached_again_through_the_store() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut host = StoreHost::new()?;
    let catalog = host.catalog()?;
    let mut dir = scheme()?;
    let budget = TimeoutBudget::empty();

    drop_partition(&mut host, &mut dir, &[0], budget).await?;
    assert_eq!(
      catalog.get_raw(&path_key(&[0]), budget).await?,
      Some(vec![state_tag(PartitionState::Detached)])
    );
    // The dropped child's storage is queued for GC, so a re-attached
    // partition must come from a newly created physical table.
    dir
      .attach(&mut host, &[], range_part("p1", 11, 111, 1, 10), budget)
      .await?;
    assert_eq!(dir.route(&[vec![val(5)]])?.phys_table_id, 111);
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn dropped_physical_range_cannot_be_attached_again() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut host = StoreHost::new()?;
    let mut dir = scheme()?;
    let budget = TimeoutBudget::empty();

    drop_partition(&mut host, &mut dir, &[0], budget).await?;
    let err = dir
      .attach(&mut host, &[], range_part("p1", 11, 101, 1, 10), budget)
      .await
      .expect_err("a queued physical range must not be re-attached");
    assert!(matches!(err, PartError::PhysTableDestroyed(101)));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
