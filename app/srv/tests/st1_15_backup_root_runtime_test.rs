//! ST1_15: runtime backup root assembly, incremental export, zero-write restore preflight,
//! chained upgrade, and PG replication opener attachment.
#![cfg(all(feature = "role-sql", feature = "role-kv"))]

use std::rc::Rc;

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_kv_format::ShardBackupSpanMeta;
use anydb_pg_engine::{AnyDbConfig, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{
  BackupRootManifest, BackupRootUpgrade, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
  CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, RestoreEnv, ShardBackupSpan,
};
use anydb_pg_server::SessionOpenSpi;
use anydb_spi_rel::CatalogBackupScan;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use anydb_srv::server::backup_root::{
  BackupRootOpener, RuntimeBackupInput, RuntimeRestoreSink, assemble_backup_root,
  catalog_watermark_from_scan, export_runtime_backup_root, preflight_runtime_restore,
  shard_span_from_meta, upgrade_runtime_backup_root,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};

mod support;

type TestResult<T = ()> = Result<T, String>;

const ALL_CAPS: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;

fn span(shard_id: u64, objs: &[&str]) -> ShardBackupSpan {
  ShardBackupSpan {
    shard_id,
    manifest_seq: 10 + shard_id,
    wal_replay_start_seq: 5,
    wal_retained_min_seq: 4,
    wal_flushed_seq: 6,
    sst_obj_li: objs.iter().map(|obj| (*obj).to_owned()).collect(),
  }
}

fn catalog() -> CatalogWatermark {
  CatalogWatermark {
    next_phys_table_id: 12,
    next_phys_index_id: 13,
    next_pg_oid: 20_001,
    preserved_phys_id_li: vec![3, 7, 11],
    dict_ver: 9,
    key_ref: String::from("keys/v1"),
  }
}

fn input(epoch: u64, parent: Option<u64>, shard_li: Vec<ShardBackupSpan>) -> RuntimeBackupInput {
  RuntimeBackupInput {
    root_epoch: epoch,
    parent_root_epoch: parent,
    consistent_read_ts: 1_000 * epoch,
    cluster_id: 0x5151_0001,
    keyspace_id: 7,
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li,
    catalog: catalog(),
  }
}

fn root() -> TestResult<BackupRootManifest> {
  assemble_backup_root(input(
    1,
    None,
    vec![span(11, &["sst/0101"]), span(10, &["sst/0001", "sst/0002"])],
  ))
  .map_err(|err| err.to_string())
}

fn env_for(objs: &[&str]) -> RestoreEnv {
  let mut available_objs: HashSet<String> = HashSet::new();
  for obj in objs {
    let _ = available_objs.insert((*obj).to_owned());
  }
  let mut available_dicts: HashSet<u64> = HashSet::new();
  let _ = available_dicts.insert(9);
  let mut available_keys: HashSet<String> = HashSet::new();
  let _ = available_keys.insert(String::from("keys/v1"));
  RestoreEnv {
    reader_ver: 1,
    max_supported_ver: 1,
    supported_caps: ALL_CAPS,
    available_objs,
    available_dicts,
    available_keys,
  }
}

#[test]
fn st1_15_runtime_root_assembly_sorts_shards_and_derives_caps() -> TestResult {
  let root = assemble_backup_root(input(
    1,
    None,
    vec![span(11, &["sst/0101"]), span(10, &["sst/0001"])],
  ))
  .map_err(|err| err.to_string())?;
  assert_eq!(
    root
      .shard_li
      .iter()
      .map(|span| span.shard_id)
      .collect::<Vec<_>>(),
    vec![10, 11]
  );
  assert_eq!(root.cap_mask, ALL_CAPS);
  let err = assemble_backup_root(input(
    1,
    None,
    vec![span(10, &["sst/0001"]), span(10, &["sst/0002"])],
  ))
  .err()
  .ok_or("duplicate shard id must fail")?;
  assert_eq!(
    err.to_string(),
    "corrupt replication state: backup root duplicate shard id"
  );
  let scan = CatalogBackupScan {
    preserved_phys_id_li: vec![3, 7, 11],
    max_phys_table_id: 11,
    max_pg_oid: 20_000,
  };
  assert_eq!(
    catalog_watermark_from_scan(&scan, 12, 13, 20_001, 9, String::from("keys/v1"))
      .map_err(|err| err.to_string())?,
    catalog()
  );
  let err = catalog_watermark_from_scan(&scan, 11, 13, 20_001, 9, String::from("keys/v1"))
    .err()
    .ok_or("ceiling below committed maximum must fail")?;
  assert_eq!(
    err.to_string(),
    "corrupt replication state: backup catalog watermark below committed maximum"
  );
  Ok(())
}

#[test]
fn st1_15_runtime_export_is_incremental_and_rejects_wal_gap() -> TestResult {
  let first = export_runtime_backup_root(
    input(
      1,
      None,
      vec![span(10, &["sst/0001", "sst/0002"]), span(11, &["sst/0101"])],
    ),
    None,
  )
  .map_err(|err| err.to_string())?;
  assert_eq!(first.export_obj_li.len(), 3);

  let second = export_runtime_backup_root(
    input(
      2,
      Some(1),
      vec![
        span(10, &["sst/0001", "sst/0002", "sst/0003"]),
        span(11, &["sst/0101"]),
      ],
    ),
    Some(&first.root),
  )
  .map_err(|err| err.to_string())?;
  assert_eq!(second.export_obj_li, vec![String::from("sst/0003")]);

  let mut broken = input(3, Some(2), vec![span(10, &["sst/0001"])]);
  broken.shard_li[0].wal_retained_min_seq = 9;
  let err = export_runtime_backup_root(broken, Some(&second.root))
    .err()
    .ok_or("WAL gap must fail export")?;
  assert_eq!(
    err.to_string(),
    "corrupt replication state: shard backup wal log gap"
  );
  Ok(())
}

#[test]
fn st1_15_runtime_preflight_is_zero_write_on_missing_object_and_upgrade_keeps_ids() -> TestResult {
  let root = root()?;
  let mut sink = RuntimeRestoreSink::default();
  let err = preflight_runtime_restore(&root, &env_for(&["sst/0001"]), &mut sink)
    .err()
    .ok_or("missing object must reject restore")?;
  assert_eq!(
    err.to_string(),
    "corrupt replication state: backup root sst object missing"
  );
  assert_eq!(sink.write_cnt(), 0);

  let mut accepted = RuntimeRestoreSink::default();
  let plan = preflight_runtime_restore(
    &root,
    &env_for(&["sst/0001", "sst/0002", "sst/0101"]),
    &mut accepted,
  )
  .map_err(|err| err.to_string())?;
  assert_eq!(plan.consistent_read_ts, 1_000);
  assert_eq!(accepted.write_cnt(), 3);
  assert_eq!(accepted.shard_li().len(), 2);
  assert_eq!(accepted.catalog(), Some(&catalog()));

  let upgraded = upgrade_runtime_backup_root(
    &root,
    &env_for(&["sst/0001", "sst/0002", "sst/0101"]),
    BackupRootUpgrade {
      format_ver: 2,
      cap_mask: ALL_CAPS,
      root_epoch: 2,
      consistent_read_ts: 2_000,
      added_objs: &[(10, vec![String::from("sst/0003")])],
    },
  )
  .map_err(|err| err.to_string())?;
  assert_eq!(upgraded.parent_root_epoch, Some(1));
  assert_eq!(upgraded.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert_eq!(
    upgraded
      .shard_li
      .iter()
      .find(|span| span.shard_id == 10)
      .map(|span| span.sst_obj_li.as_slice()),
    Some(
      [
        String::from("sst/0001"),
        String::from("sst/0002"),
        String::from("sst/0003"),
      ]
      .as_slice()
    )
  );
  Ok(())
}

#[test]
fn st1_15_live_meta_converts_and_opener_attaches_root_to_replication_service() -> TestResult {
  let meta = ShardBackupSpanMeta {
    shard_id: 10,
    epoch: 1,
    manifest_seq: 17,
    wal_replay_start_seq: 5,
    wal_retained_min_seq: 4,
    wal_flushed_seq: 6,
    low_watermark_seq: 4,
    sst_obj_li: vec![String::from("sst/0001")],
    checkpoint_sst_obj_li: Vec::new(),
  };
  let converted = shard_span_from_meta(&meta);
  assert_eq!(converted.shard_id, 10);
  assert_eq!(converted.sst_obj_li, vec![String::from("sst/0001")]);

  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  let backup_root = root()?;
  rt.block_on(Box::pin(async move {
    let cfg = AnyDbConfig::default();
    let (engine, cluster) = support::engine_parts(&cfg).map_err(|err| err.to_string())?;
    let engine = Rc::new(engine);
    engine
      .seed("st1_15_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|err| err.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("st1_15_org"));
    let abort = AbortSource::new();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "admin",
      database_name: "main_db",
      tenant_hint: Some("st1_15_org"),
      sni_host: None,
      is_tls: false,
      default_tenant: Some("st1_15_org"),
    };
    let lookup = auth
      .resolve_auth(&req, None, &abort.token())
      .await
      .map_err(|err| format!("{err:?}"))?;
    let opener = BackupRootOpener::new(
      support::opener(Rc::clone(&engine), cluster),
      Some(backup_root.clone()),
    );
    let service = opener
      .open_repl(&lookup.identity)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert_eq!(service.backup_root(), Some(&backup_root));
    let mut session = opener
      .open_session(&lookup.identity, false)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let out = session
      .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert!(matches!(out.last(), Some(ExecOutput::RowSet(_))));
    Ok::<(), String>(())
  }))
}
