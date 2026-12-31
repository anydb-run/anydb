//! ST1_15: `BASE_BACKUP` served from the configured backup root, incremental
//! delta export, fail-closed rejections, and preflight plus chained upgrade.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{
  DatabaseId, OrgId, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, TimeoutBudget,
};
use anydb_catalog::TableMeta;
use anydb_pg_err::SQLSTATE_DATA_CORRUPTED;
use anydb_pg_proto::{ReplHandlerSpi, ReplOutcome};
use anydb_pg_repl::{
  BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupRootUpgrade, BackupSlotPin, CAP_DICT_KEY_PIN,
  CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ChangeBatch, Error,
  PgReplService, PgReplStream, ReplBackend, ReplConfig, ReplWrite, RestoreEnv,
  RestorePreflightSink, Result, ShardBackupSpan, upgrade_and_reexport,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};

const ALL_CAPS: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;
/// Cluster identifier reported by the mock backend.
const CLUSTER_ID: u64 = 9;
/// Keyspace identifier reported by the mock backend.
const KEYSPACE_ID: u32 = 3;

type RowEntryLi = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Default)]
struct MockState {
  row_map: RowEntryLi,
  tso: u64,
}

#[derive(Clone, Default)]
struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  fn new() -> Self {
    Self::default()
  }

  fn set_tso(&self, ts: u64) {
    self.inner.borrow_mut().tso = ts;
  }
}

impl ReplBackend for MockBackend {
  fn keyspace_id(&self) -> u32 {
    KEYSPACE_ID
  }

  fn cluster_id(&self) -> u64 {
    CLUSTER_ID
  }

  async fn current_tso(&self) -> Result<u64> {
    Ok(self.inner.borrow().tso)
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let state = self.inner.borrow();
    Ok(
      state
        .row_map
        .iter()
        .find(|(saved, _)| saved.as_slice() == key)
        .map(|(_, value)| value.clone()),
    )
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    let mut state = self.inner.borrow_mut();
    state.row_map.retain(|(saved, _)| saved.as_slice() != key);
    state.row_map.push((key.to_vec(), value.to_vec()));
    Ok(())
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    let current = state
      .row_map
      .iter()
      .find(|(saved, _)| saved.as_slice() == key)
      .map(|(_, value)| value.clone());
    if current.as_deref() != expected {
      return Ok(false);
    }
    state.row_map.retain(|(saved, _)| saved.as_slice() != key);
    state.row_map.push((key.to_vec(), new.to_vec()));
    Ok(true)
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    for (key, expected) in guard_li {
      let current = state
        .row_map
        .iter()
        .find(|(saved, _)| saved.as_slice() == key.as_slice())
        .map(|(_, value)| value.clone());
      if current != *expected {
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => {
          state
            .row_map
            .retain(|(saved, _)| saved.as_slice() != key.as_slice());
          state.row_map.push((key.clone(), value.clone()));
        }
        ReplWrite::Delete { key } => {
          state
            .row_map
            .retain(|(saved, _)| saved.as_slice() != key.as_slice());
        }
      }
    }
    Ok(true)
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .row_map
      .retain(|(saved, _)| saved.as_slice() != key);
    Ok(())
  }

  async fn poll(&mut self, _checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    Ok(None)
  }

  async fn table(&self, _phys_table_id: i64) -> Result<Option<TableMeta>> {
    Ok(None)
  }

  async fn schema_name(&self, _schema_id: u64) -> Result<String> {
    Ok("public".into())
  }

  async fn update_service_safe_point(
    &self,
    _service_id: &str,
    _safe: u64,
    _ttl: i64,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete_service_safe_point(&self, _service_id: &str) -> Result<()> {
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

#[derive(Default)]
struct RecordingSink {
  shard_li: Vec<ShardBackupSpan>,
  catalog_li: Vec<CatalogWatermark>,
}

impl RecordingSink {
  fn write_cnt(&self) -> usize {
    self.shard_li.len() + self.catalog_li.len()
  }
}

impl RestorePreflightSink for RecordingSink {
  fn apply_shard_span(&mut self, span: &ShardBackupSpan) -> Result<()> {
    self.shard_li.push(span.clone());
    Ok(())
  }

  fn apply_catalog_watermark(&mut self, watermark: &CatalogWatermark) -> Result<()> {
    self.catalog_li.push(watermark.clone());
    Ok(())
  }
}

fn config() -> ReplConfig {
  ReplConfig::try_new(OrgId::new(1), DatabaseId::new(1), "app")
    .expect("ReplConfig::try_new must succeed")
}

fn session() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    tenant_name: "org".into(),
    db_id: SpiDatabaseId::new(1),
    db_name: "app".into(),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: "repl".into(),
    is_superuser: true,
    is_system: false,
    can_replicate: true,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

fn span(
  shard_id: u64,
  manifest_seq: u64,
  replay_from: u64,
  retained_min: u64,
  flushed: u64,
  objs: &[&str],
) -> ShardBackupSpan {
  ShardBackupSpan {
    shard_id,
    manifest_seq,
    wal_replay_start_seq: replay_from,
    wal_retained_min_seq: retained_min,
    wal_flushed_seq: flushed,
    sst_obj_li: objs.iter().map(|obj| (*obj).to_owned()).collect(),
  }
}

fn base_catalog() -> CatalogWatermark {
  CatalogWatermark {
    next_phys_table_id: 12,
    next_phys_index_id: 13,
    next_pg_oid: 20_001,
    preserved_phys_id_li: vec![3, 7, 11],
    dict_ver: 9,
    key_ref: String::from("keys/v1"),
  }
}

fn manifest(
  epochs: (u64, Option<u64>),
  ts: u64,
  cluster_id: u64,
  keyspace_id: u32,
  shard_li: Vec<ShardBackupSpan>,
) -> BackupRootManifest {
  BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: ALL_CAPS,
    root_epoch: epochs.0,
    parent_root_epoch: epochs.1,
    consistent_read_ts: ts,
    cluster_id,
    keyspace_id,
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li,
    catalog: base_catalog(),
  }
}

fn full_root() -> BackupRootManifest {
  manifest(
    (1, None),
    1_000,
    CLUSTER_ID,
    KEYSPACE_ID,
    vec![
      span(10, 100, 5, 4, 7, &["sst/0001", "sst/0002"]),
      span(11, 200, 9, 8, 9, &["sst/0101"]),
    ],
  )
}

fn incremental_root() -> BackupRootManifest {
  manifest(
    (2, Some(1)),
    2_000,
    CLUSTER_ID,
    KEYSPACE_ID,
    vec![
      span(10, 101, 8, 4, 9, &["sst/0001", "sst/0002", "sst/0003"]),
      span(11, 201, 9, 8, 9, &["sst/0101"]),
    ],
  )
}

fn env_with(objs: &[&str], reader_ver: u16, max_ver: u16) -> RestoreEnv {
  let mut available_objs: HashSet<String> = HashSet::new();
  for obj in objs {
    let _ = available_objs.insert((*obj).to_owned());
  }
  let mut available_dicts: HashSet<u64> = HashSet::new();
  let _ = available_dicts.insert(9);
  let mut available_keys: HashSet<String> = HashSet::new();
  let _ = available_keys.insert(String::from("keys/v1"));
  RestoreEnv {
    reader_ver,
    max_supported_ver: max_ver,
    supported_caps: ALL_CAPS,
    available_objs,
    available_dicts,
    available_keys,
  }
}

/// Text form of one result cell, or `None` for SQL NULL.
fn cell(row: &[Option<&[u8]>], index: usize) -> Option<String> {
  row
    .get(index)
    .and_then(|value| *value)
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
}

fn assert_rowset(outcome: &ReplOutcome<'_, PgReplStream<MockBackend>>) {
  let ReplOutcome::RowSet {
    col_li,
    row_li,
    tag,
  } = outcome
  else {
    panic!("expected BASE_BACKUP row set");
  };
  assert_eq!(*tag, "BASE_BACKUP");
  assert_eq!(col_li.len(), 5);
  assert_eq!(col_li[0].name, "root_epoch");
  assert_eq!(col_li[1].name, "consistent_read_ts");
  assert_eq!(col_li[2].name, "shard_cnt");
  assert_eq!(col_li[3].name, "export_obj_cnt");
  assert_eq!(col_li[4].name, "manifest");
  assert_eq!(row_li.len(), 1);
}

#[test]
fn base_backup_serves_the_full_root_manifest() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(4_000);
  let root = full_root();
  let mut service = PgReplService::new(backend, config()).with_backup_root(root.clone());
  assert_eq!(service.backup_root(), Some(&root));
  let session = session();
  let abort = AbortSource::new().token();

  runtime.block_on(Box::pin(async {
    let outcome = service
      .handle_command(&session, "BASE_BACKUP", TimeoutBudget::empty(), &abort)
      .await
      .expect("base backup");
    assert_rowset(&outcome);
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 0).as_deref(), Some("1"));
    assert_eq!(cell(row, 1).as_deref(), Some("1000"));
    assert_eq!(cell(row, 2).as_deref(), Some("2"));
    assert_eq!(cell(row, 3).as_deref(), Some("3"));
    let encoded = row
      .get(4)
      .and_then(|value| *value)
      .expect("encoded manifest");
    let decoded = BackupRootManifest::decode(encoded).expect("decode manifest");
    assert_eq!(decoded, root);
    assert_eq!(decoded.parent_root_epoch, None);
  }));
}

#[test]
fn base_backup_can_omit_the_encoded_manifest() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(4_000);
  let mut service = PgReplService::new(backend, config()).with_backup_root(full_root());
  let session = session();
  let abort = AbortSource::new().token();

  runtime.block_on(Box::pin(async {
    let outcome = service
      .handle_command(
        &session,
        "BASE_BACKUP (MANIFEST 'no', PROGRESS true)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("base backup without manifest");
    assert_rowset(&outcome);
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 3).as_deref(), Some("3"));
    assert_eq!(cell(row, 4), None, "manifest column must be SQL NULL");
  }));
}

#[test]
fn base_backup_incremental_exports_only_new_objects() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(4_000);
  let full = full_root();
  let inc = incremental_root();
  let mut service =
    PgReplService::new(backend, config()).with_backup_pair(inc.clone(), Some(full.clone()));
  let session = session();
  let abort = AbortSource::new().token();

  runtime.block_on(Box::pin(async {
    let outcome = service
      .handle_command(
        &session,
        "BASE_BACKUP (LABEL 'nightly', INCREMENTAL, PARENT_ROOT_EPOCH 1, MANIFEST 'yes')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("incremental backup");
    assert_rowset(&outcome);
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 0).as_deref(), Some("2"));
    assert_eq!(cell(row, 1).as_deref(), Some("2000"));
    assert_eq!(
      cell(row, 3).as_deref(),
      Some("1"),
      "only the new object may be exported"
    );
    let encoded = row
      .get(4)
      .and_then(|value| *value)
      .expect("encoded manifest");
    let decoded = BackupRootManifest::decode(encoded).expect("decode manifest");
    assert_eq!(decoded, inc);
    assert_eq!(decoded.parent_root_epoch, Some(1));
    assert_eq!(
      decoded.incremental_export_objs(Some(&full)),
      vec![String::from("sst/0003")]
    );

    // The parent epoch defaults to the one recorded inside the active root.
    let outcome = service
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("incremental backup without explicit epoch");
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 3).as_deref(), Some("1"));

    // Without a parent root the delta cannot be computed, so everything is exported.
    let mut solo = PgReplService::new(MockBackend::new(), config()).with_backup_root(inc.clone());
    let outcome = solo
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL, PARENT_ROOT_EPOCH 1)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("incremental backup without configured parent");
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 3).as_deref(), Some("4"));
  }));
}

#[test]
fn base_backup_fails_closed() {
  let runtime = MockRuntime::new().expect("runtime");
  let abort = AbortSource::new().token();
  let session = session();

  runtime.block_on(Box::pin(async {
    let mut unconfigured = PgReplService::new(MockBackend::new(), config());
    let error = unconfigured
      .handle_command(&session, "BASE_BACKUP", TimeoutBudget::empty(), &abort)
      .await
      .err()
      .expect("unconfigured backup root must fail");
    assert_eq!(error.sqlstate, SQLSTATE_FEATURE_NOT_SUPPORTED);

    let foreign_cluster = manifest(
      (1, None),
      1_000,
      CLUSTER_ID + 1,
      KEYSPACE_ID,
      vec![span(10, 100, 5, 4, 7, &["sst/0001"])],
    );
    let mut service =
      PgReplService::new(MockBackend::new(), config()).with_backup_root(foreign_cluster);
    let error = service
      .handle_command(&session, "BASE_BACKUP", TimeoutBudget::empty(), &abort)
      .await
      .err()
      .expect("foreign cluster root must fail");
    assert_eq!(error.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    let foreign_keyspace = manifest(
      (1, None),
      1_000,
      CLUSTER_ID,
      KEYSPACE_ID + 1,
      vec![span(10, 100, 5, 4, 7, &["sst/0001"])],
    );
    let mut service =
      PgReplService::new(MockBackend::new(), config()).with_backup_root(foreign_keyspace);
    let error = service
      .handle_command(&session, "BASE_BACKUP", TimeoutBudget::empty(), &abort)
      .await
      .err()
      .expect("foreign keyspace root must fail");
    assert_eq!(error.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    // An incremental request against a root without a parent cannot be served.
    let mut no_parent =
      PgReplService::new(MockBackend::new(), config()).with_backup_root(full_root());
    let error = no_parent
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .err()
      .expect("incremental without parent epoch must fail");
    assert_eq!(error.sqlstate, SQLSTATE_DATA_CORRUPTED);

    // A request naming a different parent epoch than the root records.
    let mut mismatch = PgReplService::new(MockBackend::new(), config())
      .with_backup_pair(incremental_root(), Some(full_root()));
    let error = mismatch
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL, PARENT_ROOT_EPOCH 7)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .err()
      .expect("parent epoch mismatch must fail");
    assert_eq!(error.sqlstate, SQLSTATE_DATA_CORRUPTED);

    // A parent root whose epoch is not the recorded parent epoch.
    let stale_parent = manifest(
      (9, None),
      1_500,
      CLUSTER_ID,
      KEYSPACE_ID,
      vec![span(10, 100, 5, 4, 7, &["sst/0001"])],
    );
    let mut stale = PgReplService::new(MockBackend::new(), config())
      .with_backup_pair(incremental_root(), Some(stale_parent));
    let error = stale
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL, PARENT_ROOT_EPOCH 1)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .err()
      .expect("stale parent root must fail");
    assert_eq!(error.sqlstate, SQLSTATE_DATA_CORRUPTED);
  }));
}

#[test]
fn preflight_and_upgrade_backup_root_end_to_end() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(6_000);
  let v1 = full_root();
  let v1_env = env_with(&["sst/0001", "sst/0002", "sst/0101"], 1, 1);
  let mut service = PgReplService::new(backend, config()).with_backup_root(v1.clone());

  let mut sink = RecordingSink::default();
  let plan = service
    .preflight_backup_root(&v1_env, &mut sink)
    .expect("preflight the configured root");
  assert_eq!(plan.root_epoch, 1);
  assert_eq!(plan.consistent_read_ts, 1_000);
  assert_eq!(plan.obj_li.len(), 3);
  assert_eq!(plan.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert_eq!(sink.write_cnt(), 3);

  let mut missing = RecordingSink::default();
  let narrow_env = env_with(&["sst/0001", "sst/0101"], 1, 1);
  let error = service
    .preflight_backup_root(&narrow_env, &mut missing)
    .expect_err("missing object must fail closed");
  assert!(matches!(error, Error::Corrupt(_)));
  assert_eq!(missing.write_cnt(), 0);

  let next = service
    .upgrade_backup_root(
      &v1_env,
      BackupRootUpgrade {
        format_ver: BACKUP_ROOT_FORMAT_VER,
        cap_mask: ALL_CAPS,
        root_epoch: 2,
        consistent_read_ts: 5_000,
        added_objs: &[(10, vec![String::from("sst/0003")])],
      },
    )
    .expect("upgrade the active root");
  assert_eq!(next.format_ver, BACKUP_ROOT_FORMAT_VER);
  assert_eq!(next.parent_root_epoch, Some(1));
  assert_eq!(next.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert_eq!(service.backup_root(), Some(&next));

  // A failed upgrade leaves the active root untouched.
  let v2_env = env_with(&["sst/0001", "sst/0002", "sst/0101", "sst/0003"], 2, 2);
  let error = service
    .upgrade_backup_root(
      &v2_env,
      BackupRootUpgrade {
        format_ver: BACKUP_ROOT_FORMAT_VER,
        cap_mask: ALL_CAPS,
        root_epoch: 2,
        consistent_read_ts: 5_000,
        added_objs: &[],
      },
    )
    .expect_err("non-increasing epoch must fail");
  assert!(matches!(
    error,
    Error::Corrupt("backup root epoch must increase")
  ));
  assert_eq!(service.backup_root(), Some(&next));

  // The upgraded root is restorable by a newer reader and exports only its delta.
  let mut v2_sink = RecordingSink::default();
  let plan = service
    .preflight_backup_root(&v2_env, &mut v2_sink)
    .expect("preflight the upgraded root");
  assert_eq!(plan.format_ver, BACKUP_ROOT_FORMAT_VER);
  assert_eq!(plan.consistent_read_ts, 5_000);
  assert_eq!(plan.obj_li.len(), 4);
  assert_eq!(v2_sink.write_cnt(), 3);

  let session = session();
  let abort = AbortSource::new().token();
  let expected = upgrade_and_reexport(
    &v1,
    &v1_env,
    BackupRootUpgrade {
      format_ver: BACKUP_ROOT_FORMAT_VER,
      cap_mask: ALL_CAPS,
      root_epoch: 2,
      consistent_read_ts: 5_000,
      added_objs: &[(10, vec![String::from("sst/0003")])],
    },
  )
  .expect("reference upgrade");
  assert_eq!(expected, next);

  runtime.block_on(Box::pin(async {
    let outcome = service
      .handle_command(
        &session,
        "BASE_BACKUP (INCREMENTAL, PARENT_ROOT_EPOCH 1)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("incremental backup over the shifted parent");
    assert_rowset(&outcome);
    let ReplOutcome::RowSet { row_li, .. } = &outcome else {
      panic!("expected rows");
    };
    let row: &[Option<&[u8]>] = row_li.first().expect("row");
    assert_eq!(cell(row, 0).as_deref(), Some("2"));
    assert_eq!(cell(row, 1).as_deref(), Some("5000"));
    assert_eq!(cell(row, 3).as_deref(), Some("1"));
    let encoded = row
      .get(4)
      .and_then(|value| *value)
      .expect("encoded manifest");
    let decoded = BackupRootManifest::decode(encoded).expect("decode manifest");
    assert_eq!(decoded, next);
  }));
}
