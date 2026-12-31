//! End-to-end `anydb backup` coverage: manifest export, restore preflight, and
//! chained upgrade re-export, including the zero-write guarantees of every
//! fail-closed path.

use std::{
  env,
  error::Error as StdError,
  fs,
  path::{Path, PathBuf},
  process,
};

use anydb_cli::{
  cfg::CliFileCfg,
  cli::{build_cfg, configure_cmd},
  command::{
    self,
    backup::manifest::{
      BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
      CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, RestorePlan, ShardBackupSpan,
      decode_manifest, encode_manifest_json, encode_manifest_nested_text, load_manifest,
    },
  },
};
use clap_args::clap::Command;

const ALL_CAPS: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;
/// Capability mask of the restore target, written in hex on the command line.
const CAPS_HEX: &str = "0xf";

/// One command outcome: rendered failure and printable result text.
struct Outcome {
  error: String,
  text: String,
}

impl Outcome {
  fn ok(&self) -> bool {
    self.error.is_empty()
  }
}

async fn run_cli(arg_li: &[String]) -> Outcome {
  let mut full = vec![String::from("anydb")];
  full.extend(arg_li.iter().cloned());
  let matches = configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse");
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let mut out = Vec::new();
  let result = command::dispatch(&matches, &cfg, &mut out).await;
  let text = String::from_utf8(out).expect("utf-8 output");
  let error = match result {
    Ok(()) => String::new(),
    Err(err) => err.to_string(),
  };
  Outcome { error, text }
}

fn temp_dir(name: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb_cli_backup_{name}_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn write_obj(dir: &Path, key: &str, data: &[u8]) {
  let path = dir.join(key);
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).expect("create object directory");
  }
  fs::write(&path, data).expect("write object");
}

fn write_manifest(path: &Path, root: &BackupRootManifest) {
  fs::write(path, encode_manifest_json(root).expect("encode json")).expect("write manifest");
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
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li,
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

fn full_root() -> BackupRootManifest {
  manifest(
    (1, None),
    1_000,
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
    vec![
      span(10, 101, 8, 4, 9, &["sst/0001", "sst/0002", "sst/0003"]),
      span(11, 201, 9, 8, 9, &["sst/0101"]),
    ],
  )
}

fn dir_arg(value: &Path) -> String {
  value.display().to_string()
}

fn env_arg_li(obj_dir: &Path, reader_ver: &str, max_ver: &str) -> Vec<String> {
  vec![
    String::from("--obj-dir"),
    dir_arg(obj_dir),
    String::from("--reader-ver"),
    String::from(reader_ver),
    String::from("--max-ver"),
    String::from(max_ver),
    String::from("--caps"),
    String::from(CAPS_HEX),
    String::from("--dict-ver"),
    String::from("9"),
    String::from("--key-ref"),
    String::from("keys/v1"),
  ]
}

#[hio::test]
async fn backup_export_round_trips_binary_and_skips_unchanged_objects() {
  let dir = temp_dir("export");
  let src = dir.join("src");
  let dst = dir.join("dst");
  for (key, body) in [
    ("sst/0001", b"a".as_slice()),
    ("sst/0002", b"b".as_slice()),
    ("sst/0101", b"c".as_slice()),
    ("sst/0003", b"d".as_slice()),
  ] {
    write_obj(&src, key, body);
  }
  let full = full_root();
  let full_spec = dir.join("full.json");
  write_manifest(&full_spec, &full);
  let full_out = dir.join("out/full.abr");

  let mut arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&full_spec),
    String::from("--out"),
    dir_arg(&full_out),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "full export failed: {}", outcome.error);
  assert!(
    outcome.text.contains("ok"),
    "unexpected output: {}",
    outcome.text
  );
  for key in ["sst/0001", "sst/0002", "sst/0101"] {
    assert!(dst.join(key).is_file(), "full export must copy {key}");
  }
  assert!(
    !dst.join("sst/0003").exists(),
    "full export must not copy an unreferenced object"
  );

  // The binary manifest round-trips byte-for-byte with the library encoding.
  let raw = fs::read(&full_out).expect("read binary manifest");
  assert_eq!(raw, full.encode().expect("encode binary"));
  assert_eq!(decode_manifest(&raw).expect("decode binary"), full);
  assert_eq!(load_manifest(&full_out).expect("load binary"), full);

  // An incremental export keeps an already published object: identical content
  // is accepted and the immutable object is left in place.
  write_obj(&dst, "sst/0001", b"a");

  let incremental = incremental_root();
  let inc_spec = dir.join("inc.json");
  write_manifest(&inc_spec, &incremental);
  let inc_out = dir.join("out/inc.abr");
  arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&inc_spec),
    String::from("--out"),
    dir_arg(&inc_out),
    String::from("--parent"),
    dir_arg(&full_out),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "incremental export failed: {}", outcome.error);
  assert_eq!(
    fs::read(dst.join("sst/0001")).expect("read existing object"),
    b"a".as_slice(),
    "an unchanged immutable object must match its source"
  );
  assert_eq!(
    fs::read(dst.join("sst/0003")).expect("read new object"),
    b"d".as_slice()
  );
  let raw = fs::read(&inc_out).expect("read incremental manifest");
  assert_eq!(raw, incremental.encode().expect("encode incremental"));
  assert_eq!(
    load_manifest(&inc_out).expect("load incremental"),
    incremental
  );
  assert_eq!(
    incremental.incremental_export_objs(Some(&full)),
    vec![String::from("sst/0003")]
  );
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn backup_export_rejects_a_truncated_existing_object() {
  let dir = temp_dir("export_truncated");
  let src = dir.join("src");
  let dst = dir.join("dst");
  for (key, body) in [
    ("sst/0001", b"object-one-body".as_slice()),
    ("sst/0002", b"object-two-body".as_slice()),
    ("sst/0101", b"object-three-body".as_slice()),
  ] {
    write_obj(&src, key, body);
  }
  // A leftover truncated copy must fail the export instead of being skipped.
  write_obj(&dst, "sst/0001", b"object-one");
  let full = full_root();
  let full_spec = dir.join("full.json");
  write_manifest(&full_spec, &full);
  let out = dir.join("out/full.abr");
  let arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&full_spec),
    String::from("--out"),
    dir_arg(&out),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a truncated existing object must fail");
  assert!(
    outcome.error.contains("sst/0001"),
    "unexpected error: {}",
    outcome.error
  );
  assert!(
    !out.exists(),
    "a rejected export must not publish its output"
  );
  assert_eq!(
    fs::read(dst.join("sst/0001")).expect("read truncated object"),
    b"object-one".as_slice(),
    "the truncated object must not be replaced"
  );
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn backup_export_accepts_a_nested_text_spec() -> Result<(), Box<dyn StdError>> {
  let dir = temp_dir("export_nt");
  let root = full_root();
  let spec = dir.join("root.nt");
  let text = encode_manifest_nested_text(&root)?;
  fs::write(&spec, text).expect("write nested text spec");
  let out = dir.join("root.abr");
  let arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&spec),
    String::from("--out"),
    dir_arg(&out),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "nested text export failed: {}", outcome.error);
  assert_eq!(load_manifest(&out).expect("load manifest"), root);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn backup_export_rejects_a_broken_parent_chain_with_zero_writes() {
  let dir = temp_dir("export_reject");
  let src = dir.join("src");
  write_obj(&src, "sst/0001", b"a");
  let full = full_root();
  let full_spec = dir.join("full.json");
  write_manifest(&full_spec, &full);

  // The child names epoch 7 while the parent manifest is epoch 1.
  let mut wrong_parent = incremental_root();
  wrong_parent.parent_root_epoch = Some(7);
  let wrong_spec = dir.join("wrong.json");
  write_manifest(&wrong_spec, &wrong_parent);
  let out = dir.join("out/never.abr");
  let dst = dir.join("dst");
  let arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&wrong_spec),
    String::from("--out"),
    dir_arg(&out),
    String::from("--parent"),
    dir_arg(&full_spec),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "parent epoch mismatch must fail");
  assert!(
    !out.exists(),
    "a rejected export must not publish its output"
  );
  assert!(
    !dst.exists(),
    "a rejected export must not touch the destination directory"
  );

  // The child is valid but its new object is missing from the source.
  let incremental = incremental_root();
  let inc_spec = dir.join("inc.json");
  write_manifest(&inc_spec, &incremental);
  let arg_li = vec![
    String::from("backup"),
    String::from("export"),
    String::from("--spec"),
    dir_arg(&inc_spec),
    String::from("--out"),
    dir_arg(&out),
    String::from("--parent"),
    dir_arg(&full_spec),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
  ];
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a missing source object must fail");
  assert!(!out.exists());
  assert!(!dst.exists(), "the destination must stay untouched");
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn backup_preflight_restore_accepts_a_multi_shard_root() {
  let dir = temp_dir("preflight_ok");
  let objs = dir.join("objs");
  for key in ["sst/0001", "sst/0002", "sst/0101"] {
    write_obj(&objs, key, b"sst");
  }
  let root = full_root();
  let root_path = dir.join("full.abr");
  fs::write(&root_path, root.encode().expect("encode")).expect("write manifest");
  let plan_path = dir.join("plan/restore.json");

  let mut arg_li = vec![
    String::from("backup"),
    String::from("preflight-restore"),
    String::from("--root"),
    dir_arg(&root_path),
  ];
  arg_li.extend(env_arg_li(&objs, "1", "1"));
  arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "preflight failed: {}", outcome.error);
  assert!(
    outcome.text.contains("ok"),
    "unexpected output: {}",
    outcome.text
  );
  assert!(plan_path.is_file(), "the plan must be written on success");

  let text = fs::read_to_string(&plan_path).expect("read plan");
  let plan: RestorePlan = sonic_rs::from_str(&text).expect("parse plan");
  assert_eq!(plan.format_ver, BACKUP_ROOT_FORMAT_VER);
  assert_eq!(plan.cap_mask, ALL_CAPS);
  assert_eq!(plan.root_epoch, 1);
  assert_eq!(plan.consistent_read_ts, 1_000);
  assert_eq!(plan.shard_li, root.shard_li);
  assert_eq!(plan.shard_li.len(), 2);
  assert_eq!(plan.obj_li.len(), 3);
  assert_eq!(plan.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn backup_preflight_restore_fails_closed_with_zero_writes() {
  let dir = temp_dir("preflight_fail");
  let objs = dir.join("objs");
  for key in ["sst/0001", "sst/0002", "sst/0101"] {
    write_obj(&objs, key, b"sst");
  }
  let root = full_root();
  let root_path = dir.join("full.abr");
  fs::write(&root_path, root.encode().expect("encode")).expect("write manifest");
  let plan_path = dir.join("plan/restore.json");

  // A stale reader version, an unsupported capability, and a missing object
  // each have to fail before the plan file is created.
  let cases = [
    (env_arg_li(&objs, "0", "1"), String::from("stale")),
    (
      vec![
        String::from("--obj-dir"),
        dir_arg(&objs),
        String::from("--reader-ver"),
        String::from("1"),
        String::from("--max-ver"),
        String::from("1"),
        String::from("--caps"),
        String::from("0x7"),
        String::from("--dict-ver"),
        String::from("9"),
        String::from("--key-ref"),
        String::from("keys/v1"),
      ],
      String::from("caps"),
    ),
  ];
  for (env_li, label) in cases {
    let mut arg_li = vec![
      String::from("backup"),
      String::from("preflight-restore"),
      String::from("--root"),
      dir_arg(&root_path),
    ];
    arg_li.extend(env_li);
    arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
    let outcome = run_cli(&arg_li).await;
    assert!(!outcome.ok(), "{label} must fail closed");
    assert!(
      !plan_path.exists(),
      "{label} must not write the restore plan"
    );
  }

  // Missing SST object.
  let partial = dir.join("partial");
  for key in ["sst/0001", "sst/0101"] {
    write_obj(&partial, key, b"sst");
  }
  let mut arg_li = vec![
    String::from("backup"),
    String::from("preflight-restore"),
    String::from("--root"),
    dir_arg(&root_path),
  ];
  arg_li.extend(env_arg_li(&partial, "1", "1"));
  arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a missing SST object must fail closed");
  assert!(!plan_path.exists());

  // A pre-existing plan file is never replaced by a rejected preflight.
  fs::create_dir_all(plan_path.parent().expect("plan dir")).expect("create plan dir");
  fs::write(&plan_path, b"sentinel").expect("write sentinel");
  let mut arg_li = vec![
    String::from("backup"),
    String::from("preflight-restore"),
    String::from("--root"),
    dir_arg(&root_path),
  ];
  arg_li.extend(env_arg_li(&partial, "1", "1"));
  arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok());
  assert_eq!(
    fs::read(&plan_path).expect("read sentinel"),
    b"sentinel".as_slice(),
    "a rejected preflight must not touch an existing plan file"
  );
  let _ = fs::remove_file(&plan_path);

  // A WAL gap inside one shard span.
  let mut gap = full_root();
  gap.shard_li[0].wal_retained_min_seq = 6;
  let gap_path = dir.join("gap.json");
  write_manifest(&gap_path, &gap);
  let mut arg_li = vec![
    String::from("backup"),
    String::from("preflight-restore"),
    String::from("--root"),
    dir_arg(&gap_path),
  ];
  arg_li.extend(env_arg_li(&objs, "1", "1"));
  arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a WAL gap must fail closed");
  assert!(!plan_path.exists());

  // A non-contiguous preserved physical id beyond the catalog watermark.
  let mut bad_phys = full_root();
  bad_phys.catalog.preserved_phys_id_li = vec![3, 13];
  let bad_phys_path = dir.join("bad_phys.json");
  write_manifest(&bad_phys_path, &bad_phys);
  let mut arg_li = vec![
    String::from("backup"),
    String::from("preflight-restore"),
    String::from("--root"),
    dir_arg(&bad_phys_path),
  ];
  arg_li.extend(env_arg_li(&objs, "1", "1"));
  arg_li.extend([String::from("--apply-plan-out"), dir_arg(&plan_path)]);
  let outcome = run_cli(&arg_li).await;
  assert!(
    !outcome.ok(),
    "an out-of-range physical id must fail closed"
  );
  assert!(!plan_path.exists());
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn backup_upgrade_reexport_chains_and_preserves_physical_ids() {
  let dir = temp_dir("upgrade");
  let src = dir.join("src");
  let dst = dir.join("dst");
  for key in ["sst/0001", "sst/0002", "sst/0101", "sst/0004", "sst/0201"] {
    write_obj(&src, key, key.as_bytes());
  }
  let v1 = full_root();
  let v1_path = dir.join("v1.abr");
  fs::write(&v1_path, v1.encode().expect("encode v1")).expect("write v1");
  // Objects the v1 root already published: only new ones may ever be copied.
  for key in ["sst/0001", "sst/0002", "sst/0101"] {
    write_obj(&dst, key, b"published");
  }

  // v1 -> v2 upgrades the format version with --json-out, since a binary
  // manifest only encodes the layout version the build understands.
  let v2_path = dir.join("v2.json");
  let mut arg_li = vec![
    String::from("backup"),
    String::from("upgrade-reexport"),
    String::from("--prev"),
    dir_arg(&v1_path),
    String::from("--out"),
    dir_arg(&v2_path),
  ];
  arg_li.extend(env_arg_li(&dst, "1", "1"));
  arg_li.extend([
    String::from("--next-format-ver"),
    String::from("2"),
    String::from("--next-epoch"),
    String::from("2"),
    String::from("--next-ts"),
    String::from("5000"),
    String::from("--add-obj"),
    String::from("10:sst/0004"),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
    String::from("--json-out"),
  ]);
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "upgrade to v2 failed: {}", outcome.error);
  let v2 = load_manifest(&v2_path).expect("load v2");
  assert_eq!(v2.format_ver, 2);
  assert_eq!(v2.min_reader_ver, 2);
  assert_eq!(v2.root_epoch, 2);
  assert_eq!(v2.parent_root_epoch, Some(1));
  assert_eq!(v2.cap_mask, v1.cap_mask);
  assert_eq!(v2.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  let span10 = v2
    .shard_li
    .iter()
    .find(|span| span.shard_id == 10)
    .expect("shard 10");
  assert!(span10.sst_obj_li.contains(&String::from("sst/0004")));
  assert_eq!(
    v2.incremental_export_objs(Some(&v1)),
    vec![String::from("sst/0004")]
  );
  assert!(
    dst.join("sst/0004").is_file(),
    "the new object is published"
  );
  assert_eq!(
    fs::read(dst.join("sst/0001")).expect("read published object"),
    b"published".as_slice(),
    "objects already published are never copied again"
  );

  // v2 -> v3 keeps the chain and the preserved physical ids.
  let v3_path = dir.join("v3.json");
  let mut arg_li = vec![
    String::from("backup"),
    String::from("upgrade-reexport"),
    String::from("--prev"),
    dir_arg(&v2_path),
    String::from("--out"),
    dir_arg(&v3_path),
  ];
  arg_li.extend(env_arg_li(&dst, "2", "2"));
  arg_li.extend([
    String::from("--next-format-ver"),
    String::from("3"),
    String::from("--next-epoch"),
    String::from("3"),
    String::from("--next-ts"),
    String::from("6000"),
    String::from("--add-obj"),
    String::from("11:sst/0201"),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&dst),
    String::from("--json-out"),
  ]);
  let outcome = run_cli(&arg_li).await;
  assert!(outcome.ok(), "upgrade to v3 failed: {}", outcome.error);
  let v3 = load_manifest(&v3_path).expect("load v3");
  assert_eq!(v3.format_ver, 3);
  assert_eq!(v3.root_epoch, 3);
  assert_eq!(v3.parent_root_epoch, Some(2));
  assert_eq!(v3.catalog.preserved_phys_id_li, vec![3, 7, 11]);
  let span11 = v3
    .shard_li
    .iter()
    .find(|span| span.shard_id == 11)
    .expect("shard 11");
  assert!(span11.sst_obj_li.contains(&String::from("sst/0201")));
  assert!(dst.join("sst/0201").is_file());
  assert_eq!(
    v3.incremental_export_objs(Some(&v2)),
    vec![String::from("sst/0201")]
  );

  // A format downgrade is rejected and writes nothing.
  let blocked = dir.join("v4.json");
  let fresh_dst = dir.join("fresh_dst");
  let mut arg_li = vec![
    String::from("backup"),
    String::from("upgrade-reexport"),
    String::from("--prev"),
    dir_arg(&v2_path),
    String::from("--out"),
    dir_arg(&blocked),
  ];
  arg_li.extend(env_arg_li(&dst, "2", "2"));
  arg_li.extend([
    String::from("--next-format-ver"),
    String::from("1"),
    String::from("--next-epoch"),
    String::from("9"),
    String::from("--next-ts"),
    String::from("7000"),
    String::from("--add-obj"),
    String::from("10:sst/0004"),
    String::from("--source-dir"),
    dir_arg(&src),
    String::from("--dest-dir"),
    dir_arg(&fresh_dst),
    String::from("--json-out"),
  ]);
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a format downgrade must be rejected");
  assert!(!blocked.exists());
  assert!(!fresh_dst.exists());

  // A non-increasing epoch is rejected and writes nothing.
  let epoch_path = dir.join("v4_epoch.json");
  let arg_li = {
    let mut arg_li = vec![
      String::from("backup"),
      String::from("upgrade-reexport"),
      String::from("--prev"),
      dir_arg(&v2_path),
      String::from("--out"),
      dir_arg(&epoch_path),
    ];
    arg_li.extend(env_arg_li(&dst, "2", "2"));
    arg_li.extend([
      String::from("--next-format-ver"),
      String::from("3"),
      String::from("--next-epoch"),
      String::from("2"),
      String::from("--next-ts"),
      String::from("7000"),
      String::from("--source-dir"),
      dir_arg(&src),
      String::from("--dest-dir"),
      dir_arg(&fresh_dst),
      String::from("--json-out"),
    ]);
    arg_li
  };
  let outcome = run_cli(&arg_li).await;
  assert!(!outcome.ok(), "a non-increasing epoch must be rejected");
  assert!(!epoch_path.exists());
  assert!(!fresh_dst.exists());

  // An unrestorable prior manifest is rejected before the destination is used.
  let missing_objs = dir.join("missing_objs");
  fs::create_dir_all(&missing_objs).expect("create empty object directory");
  let unreadable_out = dir.join("v4_unreadable.json");
  let arg_li = {
    let mut arg_li = vec![
      String::from("backup"),
      String::from("upgrade-reexport"),
      String::from("--prev"),
      dir_arg(&v2_path),
      String::from("--out"),
      dir_arg(&unreadable_out),
    ];
    arg_li.extend(env_arg_li(&missing_objs, "2", "2"));
    arg_li.extend([
      String::from("--next-format-ver"),
      String::from("3"),
      String::from("--next-epoch"),
      String::from("5"),
      String::from("--next-ts"),
      String::from("7000"),
      String::from("--source-dir"),
      dir_arg(&src),
      String::from("--dest-dir"),
      dir_arg(&fresh_dst),
      String::from("--json-out"),
    ]);
    arg_li
  };
  let outcome = run_cli(&arg_li).await;
  assert!(
    !outcome.ok(),
    "an unrestorable prior manifest must be rejected"
  );
  assert!(!unreadable_out.exists());
  assert!(!fresh_dst.exists());
  let _ = fs::remove_dir_all(&dir);
}
