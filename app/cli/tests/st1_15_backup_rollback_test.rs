//! CLI `ST1_15` multi-point incremental export, fail-closed validation, and rollback drill.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use anydb_cli::{
  cfg::CliFileCfg,
  cli::{build_cfg, configure_cmd},
  command::{
    self,
    backup::manifest::{
      BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
      CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, RestorePlan, ShardBackupSpan,
      encode_manifest_json,
    },
  },
};
use clap_args::clap::Command;

const ALL_CAPS: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;

struct Outcome {
  status: i32,
  error: String,
}

async fn run_cli(arg_li: &[String]) -> Outcome {
  let mut full = Vec::with_capacity(arg_li.len() + 1);
  full.push(String::from("anydb"));
  full.extend(arg_li.iter().cloned());
  let matches = configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse");
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let mut buf = Vec::new();
  match command::dispatch(&matches, &cfg, &mut buf).await {
    Ok(()) => Outcome {
      status: 0,
      error: String::new(),
    },
    Err(err) => Outcome {
      status: 1,
      error: err.to_string(),
    },
  }
}

fn temp_dir(name: &str) -> PathBuf {
  static SEQ: AtomicU64 = AtomicU64::new(0);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("st1_15_cli_{name}_{}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temporary dir");
  dir
}

fn write_obj(dir: &Path, key: &str, data: &[u8]) {
  let path = dir.join(key);
  fs::create_dir_all(path.parent().expect("parent")).expect("create obj dir");
  fs::write(path, data).expect("write obj");
}

fn write_manifest(path: &Path, root: &BackupRootManifest) {
  fs::write(path, encode_manifest_json(root).expect("encode json")).expect("write manifest");
}

fn dir_arg(value: &Path) -> String {
  value.display().to_string()
}

fn root_at(
  epochs: (u64, Option<u64>),
  ts: u64,
  s10_objs: &[&str],
  s11_objs: &[&str],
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
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li: vec![
      ShardBackupSpan {
        shard_id: 10,
        manifest_seq: 100 + epochs.0,
        wal_replay_start_seq: 5 + epochs.0,
        wal_retained_min_seq: 4,
        wal_flushed_seq: 7 + epochs.0,
        sst_obj_li: s10_objs.iter().map(|s| (*s).to_owned()).collect(),
      },
      ShardBackupSpan {
        shard_id: 11,
        manifest_seq: 200 + epochs.0,
        wal_replay_start_seq: 9,
        wal_retained_min_seq: 8,
        wal_flushed_seq: 9 + epochs.0,
        sst_obj_li: s11_objs.iter().map(|s| (*s).to_owned()).collect(),
      },
    ],
    catalog: CatalogWatermark {
      next_phys_table_id: 12,
      next_phys_index_id: 13,
      next_pg_oid: 20_001,
      preserved_phys_id_li: vec![3, 7, 11],
      dict_ver: 9,
      key_ref: String::from("keys/v1"),
    },
  }
}

#[hio::test]
async fn st1_15_full_plus_two_incrementals_restore_two_points_and_rollback_after_downgrade() {
  let dir = temp_dir("chain_rollback");
  let src = dir.join("src");
  let dst = dir.join("dst");
  for (key, body) in [
    ("sst/0001", b"v1-a".as_slice()),
    ("sst/0002", b"v1-b".as_slice()),
    ("sst/0101", b"v1-c".as_slice()),
    ("sst/0003", b"inc1-d".as_slice()),
    ("sst/0004", b"inc2-e".as_slice()),
    ("sst/0201", b"inc2-f".as_slice()),
  ] {
    write_obj(&src, key, body);
  }

  let r1 = root_at((1, None), 1_000, &["sst/0001", "sst/0002"], &["sst/0101"]);
  let r2 = root_at(
    (2, Some(1)),
    2_000,
    &["sst/0001", "sst/0002", "sst/0003"],
    &["sst/0101"],
  );
  let r3 = root_at(
    (3, Some(2)),
    3_000,
    &["sst/0001", "sst/0002", "sst/0003", "sst/0004"],
    &["sst/0101", "sst/0201"],
  );
  let (s1, s2, s3) = (
    dir.join("s1.json"),
    dir.join("s2.json"),
    dir.join("s3.json"),
  );
  write_manifest(&s1, &r1);
  write_manifest(&s2, &r2);
  write_manifest(&s3, &r3);
  let (o1, o2, o3) = (
    dir.join("out/r1.abr"),
    dir.join("out/r2.abr"),
    dir.join("out/r3.abr"),
  );

  // Export 1 full + 2 incrementals into an isolated destination store.
  assert_eq!(
    run_cli(&[
      "backup".into(),
      "export".into(),
      "--spec".into(),
      dir_arg(&s1),
      "--out".into(),
      dir_arg(&o1),
      "--source-dir".into(),
      dir_arg(&src),
      "--dest-dir".into(),
      dir_arg(&dst),
    ])
    .await
    .status,
    0
  );
  // Sentinel on immutable published SST verifies zero redundant copy across inc1 and inc2.
  write_obj(&dst, "sst/0001", b"immutable-sentinel");
  assert_eq!(
    run_cli(&[
      "backup".into(),
      "export".into(),
      "--spec".into(),
      dir_arg(&s2),
      "--out".into(),
      dir_arg(&o2),
      "--parent".into(),
      dir_arg(&o1),
      "--source-dir".into(),
      dir_arg(&src),
      "--dest-dir".into(),
      dir_arg(&dst),
    ])
    .await
    .status,
    0
  );
  assert_eq!(
    run_cli(&[
      "backup".into(),
      "export".into(),
      "--spec".into(),
      dir_arg(&s3),
      "--out".into(),
      dir_arg(&o3),
      "--parent".into(),
      dir_arg(&o2),
      "--source-dir".into(),
      dir_arg(&src),
      "--dest-dir".into(),
      dir_arg(&dst),
    ])
    .await
    .status,
    0
  );
  assert_eq!(
    fs::read(dst.join("sst/0001")).expect("sentinel read"),
    b"immutable-sentinel".as_slice()
  );
  assert!(dst.join("sst/0004").is_file() && dst.join("sst/0201").is_file());

  // Restore preflight to two distinct timestamps (`1000` and `3000`).
  let (p1, p3) = (dir.join("plan1.json"), dir.join("plan3.json"));
  for (root_p, plan_p, want_ts) in [(&o1, &p1, 1_000_u64), (&o3, &p3, 3_000_u64)] {
    let out = run_cli(&[
      "backup".into(),
      "preflight-restore".into(),
      "--root".into(),
      dir_arg(root_p),
      "--obj-dir".into(),
      dir_arg(&dst),
      "--reader-ver".into(),
      "1".into(),
      "--max-ver".into(),
      "1".into(),
      "--caps".into(),
      "0xf".into(),
      "--dict-ver".into(),
      "9".into(),
      "--key-ref".into(),
      "keys/v1".into(),
      "--apply-plan-out".into(),
      dir_arg(plan_p),
    ])
    .await;
    assert_eq!(out.status, 0, "preflight failed: {}", out.error);
    let plan: RestorePlan =
      sonic_rs::from_str(&fs::read_to_string(plan_p).expect("plan")).expect("parse plan");
    assert_eq!(plan.consistent_read_ts, want_ts);
    assert_eq!(plan.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  }

  // Export fails closed on WAL gap with zero writes.
  let mut bad_wal = r1.clone();
  bad_wal.shard_li[0].wal_retained_min_seq = 9;
  let bad_spec = dir.join("bad_wal.json");
  let bad_out = dir.join("never/out.abr");
  let bad_dst = dir.join("never_dst");
  write_manifest(&bad_spec, &bad_wal);
  let res = run_cli(&[
    "backup".into(),
    "export".into(),
    "--spec".into(),
    dir_arg(&bad_spec),
    "--out".into(),
    dir_arg(&bad_out),
    "--source-dir".into(),
    dir_arg(&src),
    "--dest-dir".into(),
    dir_arg(&bad_dst),
  ])
  .await;
  assert_ne!(res.status, 0, "export must reject WAL gap before copying");
  assert!(!bad_out.exists() && !bad_dst.exists());

  // Mixed-version preflight with `min_reader_ver > format_ver` fails closed.
  let mut bad_ver = r1.clone();
  bad_ver.min_reader_ver = 2;
  let bad_ver_spec = dir.join("bad_ver.json");
  let blocked_plan = dir.join("blocked_plan.json");
  write_manifest(&bad_ver_spec, &bad_ver);
  let res = run_cli(&[
    "backup".into(),
    "preflight-restore".into(),
    "--root".into(),
    dir_arg(&bad_ver_spec),
    "--obj-dir".into(),
    dir_arg(&dst),
    "--reader-ver".into(),
    "2".into(),
    "--max-ver".into(),
    "2".into(),
    "--caps".into(),
    "0xf".into(),
    "--dict-ver".into(),
    "9".into(),
    "--key-ref".into(),
    "keys/v1".into(),
    "--apply-plan-out".into(),
    dir_arg(&blocked_plan),
  ])
  .await;
  assert_ne!(res.status, 0);
  assert!(!blocked_plan.exists());

  // Upgrade v1 -> v2, fail downgrade v2 -> v1, then confirm rollback restore of v1 succeeds.
  let v2 = dir.join("v2.json");
  let res = run_cli(&[
    "backup".into(),
    "upgrade-reexport".into(),
    "--prev".into(),
    dir_arg(&o1),
    "--out".into(),
    dir_arg(&v2),
    "--obj-dir".into(),
    dir_arg(&dst),
    "--reader-ver".into(),
    "1".into(),
    "--max-ver".into(),
    "1".into(),
    "--caps".into(),
    "0xf".into(),
    "--dict-ver".into(),
    "9".into(),
    "--key-ref".into(),
    "keys/v1".into(),
    "--next-format-ver".into(),
    "2".into(),
    "--next-epoch".into(),
    "2".into(),
    "--next-ts".into(),
    "4000".into(),
    "--json-out".into(),
  ])
  .await;
  assert_eq!(res.status, 0, "upgrade v1->v2 failed: {}", res.error);
  let downgrade = dir.join("downgrade.abr");
  let res = run_cli(&[
    "backup".into(),
    "upgrade-reexport".into(),
    "--prev".into(),
    dir_arg(&v2),
    "--out".into(),
    dir_arg(&downgrade),
    "--obj-dir".into(),
    dir_arg(&dst),
    "--reader-ver".into(),
    "2".into(),
    "--max-ver".into(),
    "2".into(),
    "--caps".into(),
    "0xf".into(),
    "--dict-ver".into(),
    "9".into(),
    "--key-ref".into(),
    "keys/v1".into(),
    "--next-format-ver".into(),
    "1".into(),
    "--next-epoch".into(),
    "3".into(),
    "--next-ts".into(),
    "5000".into(),
  ])
  .await;
  assert_ne!(res.status, 0);
  assert!(!downgrade.exists());

  let rollback_plan = dir.join("rollback_plan.json");
  let res = run_cli(&[
    "backup".into(),
    "preflight-restore".into(),
    "--root".into(),
    dir_arg(&o1),
    "--obj-dir".into(),
    dir_arg(&dst),
    "--reader-ver".into(),
    "1".into(),
    "--max-ver".into(),
    "1".into(),
    "--caps".into(),
    "0xf".into(),
    "--dict-ver".into(),
    "9".into(),
    "--key-ref".into(),
    "keys/v1".into(),
    "--apply-plan-out".into(),
    dir_arg(&rollback_plan),
  ])
  .await;
  assert_eq!(res.status, 0, "rollback preflight failed: {}", res.error);
  assert!(rollback_plan.is_file());
  let _ = fs::remove_dir_all(&dir);
}
