//! Startup validation for the mandatory compaction staging directory (GV4_14).

use std::{error::Error, fs, path::Path};

use anydb_compact::{ConfigErr, parse_conf_pair};
use anydb_runtime_meta::COMPACT_STAGING_SUBDIR;

const NODE_NT: &str = "\
node_id: compact-staging
peer_listen: 127.0.0.1:19401
consensus:
  seed_li:
    - 127.0.0.1:19402
";

const COMPACT_NT_NO_WORK_DIR: &str = "\
enabled: true
poll_ms: 250
heartbeat_ms: 1000
lease_timeout_ms: 5000
gc_grace_ms: 60000
max_job_cnt: 4
bottommost_level: 6
";

#[test]
fn missing_staging_directory_fails_startup_with_clear_error() -> Result<(), Box<dyn Error>> {
  let err = parse_conf_pair(Path::new("/etc/anydb"), NODE_NT, COMPACT_NT_NO_WORK_DIR)
    .err()
    .ok_or("compaction without compact.nt work_dir and node.nt data_dir must fail")?;
  assert!(
    matches!(&err, ConfigErr::Invalid(msg) if msg.contains("work_dir") && msg.contains("data_dir")),
    "unexpected staging configuration error: {err:?}"
  );
  Ok(())
}

#[test]
fn node_data_dir_hosts_the_default_staging_directory() -> Result<(), Box<dyn Error>> {
  let data_dir_node = format!("{NODE_NT}data_dir: /var/lib/anydb/node\n");
  let cfg = parse_conf_pair(
    Path::new("/etc/anydb"),
    &data_dir_node,
    COMPACT_NT_NO_WORK_DIR,
  )?;
  assert_eq!(
    cfg.work_dir,
    Path::new("/var/lib/anydb/node").join(COMPACT_STAGING_SUBDIR)
  );

  let storage_node = format!("{NODE_NT}storage:\n  data_dir: /var/lib/anydb/storage\n");
  let cfg = parse_conf_pair(
    Path::new("/etc/anydb"),
    &storage_node,
    COMPACT_NT_NO_WORK_DIR,
  )?;
  assert_eq!(
    cfg.work_dir,
    Path::new("/var/lib/anydb/storage").join(COMPACT_STAGING_SUBDIR)
  );
  Ok(())
}

#[test]
fn staging_sources_never_resolve_the_process_working_directory() -> Result<(), Box<dyn Error>> {
  let worker_src =
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compact/kv/compact_worker/src");
  for file in [
    "lib.rs",
    "runner.rs",
    "runner_exec.rs",
    "runner_exec/stage.rs",
    "worker.rs",
  ] {
    let src = fs::read_to_string(worker_src.join(file))?;
    assert!(
      !src.contains(concat!("fallback_staging", "_dir")),
      "{file} must not keep a staging directory fallback"
    );
    assert!(
      !src.contains(concat!("current", "_dir")),
      "{file} must not resolve the process working directory"
    );
    for merged in [
      "run_worker_loop_with_staging",
      "run_worker_and_gc_loop_with_staging",
    ] {
      assert!(
        !src.contains(merged),
        "{file} must expose a single staging-aware loop entry, found {merged}"
      );
    }
  }
  let config_src = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/config.rs"))?;
  assert!(
    !config_src.contains(concat!("current", "_dir")),
    "config.rs must not resolve the process working directory"
  );
  Ok(())
}
