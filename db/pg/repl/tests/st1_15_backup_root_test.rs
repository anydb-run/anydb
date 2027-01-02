//! ST1_15: backup root manifest, incremental object export, fail-closed restore
//! preflight, and chained format-upgrade re-export.

use anydb_pg_repl::{
  BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupRootUpgrade, BackupSlotPin, CAP_DICT_KEY_PIN,
  CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, Error, RestoreEnv,
  RestorePlan, RestorePreflightSink, Result, ShardBackupSpan, TSO_ORDER_MASK, export_backup_root,
  preflight_restore, upgrade_and_reexport,
};
use anydb_spi_type::{ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, encode_anyframe_v1};
use ihash::{HashSet, HashSetExt};

const ALL_CAPS: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;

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

fn slot_pin(name: &str, confirmed_flush_lsn: u64, restart_lsn: u64) -> BackupSlotPin {
  BackupSlotPin {
    name: name.to_owned(),
    confirmed_flush_lsn,
    restart_lsn,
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
  shard_li: Vec<ShardBackupSpan>,
) -> BackupRootManifest {
  BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: ALL_CAPS,
    root_epoch: epochs.0,
    parent_root_epoch: epochs.1,
    consistent_read_ts: ts,
    cluster_id: 0x5151_0001,
    keyspace_id: 7,
    slot_li: vec![slot_pin("repl_a", 41, 39)],
    shard_li,
    catalog: base_catalog(),
  }
}

fn base_root() -> BackupRootManifest {
  manifest(
    (1, None),
    1_000,
    vec![
      span(10, 100, 5, 4, 7, &["sst/0001", "sst/0002"]),
      span(11, 200, 9, 8, 9, &["sst/0101"]),
    ],
  )
}

fn env_with(objs: &[&str], dict_li: &[u64], key_li: &[&str]) -> RestoreEnv {
  let mut available_objs: HashSet<String> = HashSet::new();
  for obj in objs {
    let _ = available_objs.insert((*obj).to_owned());
  }
  let mut available_dicts: HashSet<u64> = HashSet::new();
  for dict in dict_li {
    let _ = available_dicts.insert(*dict);
  }
  let mut available_keys: HashSet<String> = HashSet::new();
  for key in key_li {
    let _ = available_keys.insert((*key).to_owned());
  }
  RestoreEnv {
    reader_ver: 1,
    max_supported_ver: 1,
    supported_caps: ALL_CAPS,
    available_objs,
    available_dicts,
    available_keys,
  }
}

fn base_env() -> RestoreEnv {
  env_with(&["sst/0001", "sst/0002", "sst/0101"], &[9], &["keys/v1"])
}

fn assert_fail_closed(
  root: &BackupRootManifest,
  env: &RestoreEnv,
  expect: impl Fn(&Error) -> bool,
) {
  let mut sink = RecordingSink::default();
  let err = preflight_restore(root, env, &mut sink).expect_err("preflight must fail closed");
  assert!(expect(&err), "unexpected preflight error: {err:?}");
  assert_eq!(
    sink.write_cnt(),
    0,
    "rejected preflight must not touch the sink"
  );
}

#[test]
fn st1_15_full_and_two_incrementals_export_no_duplicate_objects() {
  let full = manifest(
    (1, None),
    1_000,
    vec![
      span(10, 100, 5, 4, 7, &["sst/0001", "sst/0002", "sst/shared"]),
      span(11, 200, 9, 8, 9, &["sst/0101", "sst/shared"]),
    ],
  );
  assert_eq!(
    full.incremental_export_objs(None),
    vec!["sst/0001", "sst/0002", "sst/shared", "sst/0101"]
  );
  let encoded = full.encode().expect("encode full root");
  let decoded = BackupRootManifest::decode(&encoded).expect("decode full root");
  assert_eq!(decoded, full);
  assert_eq!(decoded.parent_root_epoch, None);

  let inc1 = manifest(
    (2, Some(1)),
    2_000,
    vec![
      span(
        10,
        101,
        8,
        4,
        9,
        &["sst/0001", "sst/0002", "sst/shared", "sst/0003"],
      ),
      span(11, 201, 9, 8, 9, &["sst/0101", "sst/shared"]),
    ],
  );
  assert_eq!(inc1.incremental_export_objs(Some(&full)), vec!["sst/0003"]);
  let inc1_bytes = inc1.encode().expect("encode inc1 root");
  let inc1_decoded = BackupRootManifest::decode(&inc1_bytes).expect("decode inc1 root");
  assert_eq!(inc1_decoded, inc1);
  assert_eq!(inc1_decoded.parent_root_epoch, Some(1));

  let inc2 = manifest(
    (3, Some(2)),
    3_000,
    vec![
      span(
        10,
        102,
        10,
        4,
        11,
        &["sst/0001", "sst/0002", "sst/shared", "sst/0003", "sst/0004"],
      ),
      span(11, 202, 10, 8, 10, &["sst/0101", "sst/shared", "sst/0201"]),
    ],
  );
  assert_eq!(
    inc2.incremental_export_objs(Some(&inc1)),
    vec!["sst/0004", "sst/0201"]
  );
  assert_eq!(
    inc2.incremental_export_objs(Some(&full)),
    vec!["sst/0003", "sst/0004", "sst/0201"]
  );
  assert_eq!(inc2.incremental_export_objs(None).len(), 7);

  // The same restore target serves both consistent read timestamps.
  let restore_env = env_with(
    &[
      "sst/0001",
      "sst/0002",
      "sst/shared",
      "sst/0101",
      "sst/0003",
      "sst/0004",
      "sst/0201",
    ],
    &[9],
    &["keys/v1"],
  );
  let mut full_sink = RecordingSink::default();
  let full_plan: RestorePlan =
    preflight_restore(&full, &restore_env, &mut full_sink).expect("restore full root");
  assert_eq!(full_plan.consistent_read_ts, 1_000);
  assert_eq!(full_plan.root_epoch, 1);
  assert_eq!(full_plan.format_ver, BACKUP_ROOT_FORMAT_VER);
  assert_eq!(full_plan.cap_mask, ALL_CAPS);
  assert_eq!(full_plan.shard_li, full.shard_li);
  assert_eq!(full_plan.catalog, full.catalog);
  assert_eq!(full_plan.obj_li.len(), 4);
  assert_eq!(full_sink.shard_li, full.shard_li);
  assert_eq!(full_sink.catalog_li, vec![full.catalog.clone()]);
  assert_eq!(full_sink.write_cnt(), 3);

  let mut inc2_sink = RecordingSink::default();
  let inc2_plan =
    preflight_restore(&inc2, &restore_env, &mut inc2_sink).expect("restore inc2 root");
  assert_eq!(inc2_plan.consistent_read_ts, 3_000);
  assert_eq!(inc2_plan.root_epoch, 3);
  assert_eq!(inc2_plan.obj_li.len(), 7);
  assert_eq!(inc2_sink.write_cnt(), 3);
  assert_ne!(full_plan.consistent_read_ts, inc2_plan.consistent_read_ts);
}

#[test]
fn st1_15_restore_preflight_fails_closed_with_zero_sink_writes() {
  let root = base_root();
  let good_env = base_env();
  let mut ok_sink = RecordingSink::default();
  preflight_restore(&root, &good_env, &mut ok_sink).expect("baseline restore");
  assert_eq!(ok_sink.write_cnt(), 3);

  let mut missing_obj = base_env();
  assert!(missing_obj.available_objs.remove("sst/0002"));
  assert_fail_closed(&root, &missing_obj, |err| {
    matches!(err, Error::Corrupt("backup root sst object missing"))
  });

  let mut old_reader = base_env();
  old_reader.reader_ver = 0;
  assert_fail_closed(&root, &old_reader, |err| {
    matches!(err, Error::Unsupported("backup reader version"))
  });

  let mut narrow_caps = base_env();
  narrow_caps.supported_caps = ALL_CAPS & !CAP_DICT_KEY_PIN;
  assert_fail_closed(&root, &narrow_caps, |err| {
    matches!(err, Error::Unsupported("backup root capability"))
  });

  let mut gap_low = root.clone();
  gap_low.shard_li[0].wal_retained_min_seq = 6;
  assert_fail_closed(&gap_low, &good_env, |err| {
    matches!(err, Error::Corrupt("shard backup wal log gap"))
  });

  let mut gap_high = root.clone();
  gap_high.shard_li[1].wal_replay_start_seq = 12;
  assert_fail_closed(&gap_high, &good_env, |err| {
    matches!(err, Error::Corrupt("shard backup wal log gap"))
  });

  let mut no_shard = root.clone();
  no_shard.shard_li.clear();
  assert_fail_closed(&no_shard, &good_env, |err| {
    matches!(err, Error::Corrupt("backup root shard list is empty"))
  });

  let mut dup_shard = root.clone();
  let duplicate = dup_shard.shard_li[0].clone();
  dup_shard.shard_li.push(duplicate);
  assert_fail_closed(&dup_shard, &good_env, |err| {
    matches!(err, Error::Corrupt("backup root duplicate shard id"))
  });

  let mut missing_dict = base_env();
  missing_dict.available_dicts.clear();
  assert_fail_closed(&root, &missing_dict, |err| {
    matches!(err, Error::Corrupt("backup root dictionary missing"))
  });

  let mut missing_key = base_env();
  missing_key.available_keys.clear();
  assert_fail_closed(&root, &missing_key, |err| {
    matches!(err, Error::Corrupt("backup root key reference missing"))
  });

  let mut future = root.clone();
  future.format_ver = 2;
  future.min_reader_ver = 2;
  assert_fail_closed(&future, &good_env, |err| {
    matches!(err, Error::Unsupported("backup root format version"))
  });

  let mut zero_ts = root.clone();
  zero_ts.consistent_read_ts = 0;
  assert_fail_closed(&zero_ts, &good_env, |err| {
    matches!(
      err,
      Error::Corrupt("backup root consistent_read_ts is zero")
    )
  });

  let mut overflow_ts = root.clone();
  overflow_ts.consistent_read_ts = TSO_ORDER_MASK + 1;
  assert_fail_closed(&overflow_ts, &good_env, |err| {
    matches!(err, Error::TsoOverflow(_))
  });

  let mut bad_phys = root.clone();
  bad_phys.catalog.preserved_phys_id_li = vec![3, 13];
  assert_fail_closed(&bad_phys, &good_env, |err| {
    matches!(
      err,
      Error::Corrupt("backup root preserved physical id out of range")
    )
  });

  let mut zero_phys = root.clone();
  zero_phys.catalog.preserved_phys_id_li = vec![0, 3];
  assert_fail_closed(&zero_phys, &good_env, |err| {
    matches!(
      err,
      Error::Corrupt("backup root preserved physical id out of range")
    )
  });

  let mut bad_min_reader = root.clone();
  bad_min_reader.min_reader_ver = 2;
  assert_fail_closed(&bad_min_reader, &good_env, |err| {
    matches!(err, Error::Corrupt("backup root min_reader_ver"))
  });

  let mut empty_obj_name = root.clone();
  empty_obj_name.shard_li[0]
    .sst_obj_li
    .push(String::from(" "));
  assert_fail_closed(&empty_obj_name, &good_env, |err| {
    matches!(err, Error::Corrupt("backup root sst object name empty"))
  });

  assert!(matches!(
    export_backup_root(&gap_low, None),
    Err(Error::Corrupt("shard backup wal log gap"))
  ));
  let mut empty_key = root.clone();
  empty_key.catalog.key_ref.clear();
  assert!(matches!(
    export_backup_root(&empty_key, None),
    Err(Error::Corrupt("backup root key reference missing"))
  ));

  let encoded = root.encode().expect("encode root");
  assert!(matches!(
    BackupRootManifest::decode(&[]).map_err(Error::from),
    Err(Error::Corrupt("backup root truncated"))
  ));
  assert!(matches!(
    BackupRootManifest::decode(&encoded[..encoded.len() - 1]).map_err(Error::from),
    Err(Error::Corrupt(_))
  ));
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert!(matches!(
    BackupRootManifest::decode(&trailing).map_err(Error::from),
    Err(Error::Corrupt("backup root trailing bytes"))
  ));
  let future_bytes = encode_anyframe_v1(*b"BKRM", 2, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, b"")
    .expect("encode future frame");
  assert!(matches!(
    BackupRootManifest::decode(&future_bytes).map_err(Error::from),
    Err(Error::Unsupported("backup root format version"))
  ));
  let zero_bytes = encode_anyframe_v1(*b"BKRM", 0, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, b"")
    .expect("encode zero frame");
  assert!(matches!(
    BackupRootManifest::decode(&zero_bytes).map_err(Error::from),
    Err(Error::Unsupported("backup root format version"))
  ));

  let mut untouched = RecordingSink::default();
  assert!(preflight_restore(&future, &good_env, &mut untouched).is_err());
  assert_eq!(untouched.write_cnt(), 0);
}

#[test]
fn st1_15_chained_restore_upgrade_reexport_preserves_non_contiguous_phys_ids() {
  let v1 = base_root();
  let v1_env = base_env();
  let upgraded = upgrade_and_reexport(
    &v1,
    &v1_env,
    BackupRootUpgrade {
      format_ver: 2,
      cap_mask: ALL_CAPS,
      root_epoch: 2,
      consistent_read_ts: 5_000,
      added_objs: &[(10, vec![String::from("sst/0004")])],
    },
  )
  .expect("upgrade to v2");
  assert_eq!(upgraded.format_ver, 2);
  assert_eq!(upgraded.min_reader_ver, 2);
  assert_eq!(upgraded.root_epoch, 2);
  assert_eq!(upgraded.parent_root_epoch, Some(v1.root_epoch));
  assert_eq!(upgraded.cap_mask, ALL_CAPS);
  assert_eq!(upgraded.consistent_read_ts, 5_000);
  assert_eq!(upgraded.cluster_id, v1.cluster_id);
  assert_eq!(upgraded.keyspace_id, v1.keyspace_id);
  assert_eq!(upgraded.slot_li, v1.slot_li);
  assert_eq!(upgraded.catalog, v1.catalog);
  assert_eq!(
    upgraded.catalog.preserved_phys_id_li,
    vec![3, 7, 11],
    "non-contiguous physical IDs must survive the upgrade"
  );
  let span10 = upgraded
    .shard_li
    .iter()
    .find(|span| span.shard_id == 10)
    .expect("shard 10 span");
  assert!(span10.sst_obj_li.contains(&String::from("sst/0004")));
  assert_eq!(
    upgraded.incremental_export_objs(Some(&v1)),
    vec!["sst/0004"]
  );

  // The upgraded root is invisible to a v1 target and restorable by a v2 target.
  assert_fail_closed(&upgraded, &v1_env, |err| {
    matches!(err, Error::Unsupported("backup root format version"))
  });
  let mut upgraded_env = base_env();
  upgraded_env.reader_ver = 2;
  upgraded_env.max_supported_ver = 2;
  assert!(upgraded_env.available_objs.insert("sst/0004".to_owned()));
  let mut sink = RecordingSink::default();
  let plan = preflight_restore(&upgraded, &upgraded_env, &mut sink).expect("restore upgraded");
  assert_eq!(plan.format_ver, 2);
  assert_eq!(plan.consistent_read_ts, 5_000);
  assert_eq!(plan.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert!(plan.obj_li.contains(&String::from("sst/0004")));
  assert_eq!(sink.write_cnt(), 3);

  // A second chained upgrade keeps the parent chain and the preserved IDs.
  let next = upgrade_and_reexport(
    &upgraded,
    &upgraded_env,
    BackupRootUpgrade {
      format_ver: 3,
      cap_mask: ALL_CAPS,
      root_epoch: 3,
      consistent_read_ts: 6_000,
      added_objs: &[(11, vec![String::from("sst/0201")])],
    },
  )
  .expect("upgrade to v3");
  assert_eq!(next.format_ver, 3);
  assert_eq!(next.parent_root_epoch, Some(2));
  assert_eq!(next.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert_eq!(
    next.incremental_export_objs(Some(&upgraded)),
    vec!["sst/0201"]
  );

  assert!(matches!(
    upgrade_and_reexport(
      &v1,
      &v1_env,
      BackupRootUpgrade {
        format_ver: 2,
        cap_mask: ALL_CAPS,
        root_epoch: 1,
        consistent_read_ts: 5_000,
        added_objs: &[],
      },
    ),
    Err(Error::Corrupt("backup root epoch must increase"))
  ));
  assert!(matches!(
    upgrade_and_reexport(
      &v1,
      &v1_env,
      BackupRootUpgrade {
        format_ver: 2,
        cap_mask: ALL_CAPS,
        root_epoch: 2,
        consistent_read_ts: 5_000,
        added_objs: &[(99, vec![String::from("sst/x")])],
      },
    ),
    Err(Error::Corrupt("upgrade shard id not found"))
  ));
  assert!(matches!(
    upgrade_and_reexport(
      &v1,
      &v1_env,
      BackupRootUpgrade {
        format_ver: 0,
        cap_mask: ALL_CAPS,
        root_epoch: 2,
        consistent_read_ts: 5_000,
        added_objs: &[],
      },
    ),
    Err(Error::Unsupported("backup root format downgrade"))
  ));
  let mut bad_env = base_env();
  bad_env.reader_ver = 0;
  assert!(matches!(
    upgrade_and_reexport(
      &v1,
      &bad_env,
      BackupRootUpgrade {
        format_ver: 2,
        cap_mask: ALL_CAPS,
        root_epoch: 2,
        consistent_read_ts: 5_000,
        added_objs: &[],
      },
    ),
    Err(Error::Unsupported("backup reader version"))
  ));

  // Rollback drill: after a rejected downgrade and ts regression, the prior v1 root stays restorable.
  assert!(matches!(
    upgrade_and_reexport(
      &upgraded,
      &upgraded_env,
      BackupRootUpgrade {
        format_ver: 1,
        cap_mask: ALL_CAPS,
        root_epoch: 3,
        consistent_read_ts: 6_000,
        added_objs: &[],
      },
    ),
    Err(Error::Unsupported("backup root format downgrade"))
  ));
  assert!(matches!(
    upgrade_and_reexport(
      &upgraded,
      &upgraded_env,
      BackupRootUpgrade {
        format_ver: 3,
        cap_mask: ALL_CAPS,
        root_epoch: 3,
        consistent_read_ts: 4_999,
        added_objs: &[],
      },
    ),
    Err(Error::Corrupt(
      "backup root consistent_read_ts must not decrease"
    ))
  ));
  let mut rollback_sink = RecordingSink::default();
  let rollback_plan =
    preflight_restore(&v1, &v1_env, &mut rollback_sink).expect("rollback to prior v1 root");
  assert_eq!(rollback_plan.consistent_read_ts, 1_000);
  assert_eq!(rollback_plan.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  assert_eq!(rollback_sink.write_cnt(), 3);
}
