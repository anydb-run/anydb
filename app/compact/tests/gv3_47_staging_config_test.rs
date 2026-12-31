//! Regression tests for pure compact.nt work_dir parsing and staging directory wiring.

use std::{error::Error, fs, path::Path, thread};

use anydb_compact::{ConfigErr, parse_conf_pair};
use anydb_runtime_meta::COMPACT_STAGING_SUBDIR;

const NODE_NT: &str = "\
node_id: compact-01
peer_listen: 127.0.0.1:19101
worker_core_cnt: 1
consensus:
  seed_li:
    - 127.0.0.1:19001
";

fn compact_nt(work_dir: Option<&Path>) -> String {
  let work_line = match work_dir {
    Some(dir) => format!("work_dir: {}\n", dir.display()),
    None => String::new(),
  };
  format!(
    "\
enabled: true
{work_line}poll_ms: 250
heartbeat_ms: 1000
lease_timeout_ms: 5000
gc_grace_ms: 60000
max_job_cnt: 4
bottommost_level: 6
"
  )
}

#[test]
fn parse_and_reload_keep_work_dir_pure_without_global_staging_state() -> Result<(), Box<dyn Error>>
{
  let conf_dir = Path::new("/etc/anydb");
  let first_dir = Path::new("/var/tmp/anydb-staging-first");
  let second_dir = Path::new("/var/tmp/anydb-staging-second");

  let first = parse_conf_pair(conf_dir, NODE_NT, &compact_nt(Some(first_dir)))?;
  assert_eq!(first.work_dir, first_dir);

  let next = parse_conf_pair(conf_dir, NODE_NT, &compact_nt(Some(second_dir)))?;
  assert_eq!(next.work_dir, second_dir);
  assert!(first.validate_reload(&next).is_err());

  let again = parse_conf_pair(conf_dir, NODE_NT, &compact_nt(Some(first_dir)))?;
  assert_eq!(again.work_dir, first_dir);

  // Omitted work_dir defaults under the node data directory; without both it must fail.
  let node_with_data_dir = format!("{NODE_NT}data_dir: /var/lib/anydb/compact\n");
  let defaulted = parse_conf_pair(conf_dir, &node_with_data_dir, &compact_nt(None))?;
  assert_eq!(
    defaulted.work_dir,
    Path::new("/var/lib/anydb/compact").join(COMPACT_STAGING_SUBDIR)
  );
  assert!(matches!(
    parse_conf_pair(conf_dir, NODE_NT, &compact_nt(None)),
    Err(ConfigErr::Invalid(msg)) if msg.contains("work_dir")
  ));
  Ok(())
}

#[test]
fn work_dir_parse_is_isolated_across_threads() -> Result<(), Box<dyn Error>> {
  let dirs = [
    "/var/tmp/anydb-staging-thread-a",
    "/var/tmp/anydb-staging-thread-b",
  ];
  let mut handles = Vec::new();
  for dir in dirs {
    let dir = dir.to_string();
    handles.push(thread::spawn(move || -> Result<String, String> {
      let expected = dir.clone();
      let parsed = parse_conf_pair(
        Path::new("/etc/anydb"),
        NODE_NT,
        &compact_nt(Some(Path::new(&dir))),
      )
      .map_err(|err| err.to_string())?;
      let got = parsed
        .work_dir
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| String::from("missing work_dir"))?;
      if got != expected {
        return Err(format!("expected work_dir {expected}, got {got}"));
      }
      Ok(got)
    }));
  }
  for (idx, handle) in handles.into_iter().enumerate() {
    let got = handle
      .join()
      .map_err(|_| String::from("config parse thread panicked"))?
      .map_err(|err| format!("config parse thread failed: {err}"))?;
    assert_eq!(got, dirs[idx]);
  }
  Ok(())
}

#[test]
fn config_and_worker_sources_wire_work_dir_without_thread_local_state() -> Result<(), Box<dyn Error>>
{
  let config_src = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/config.rs"))?;
  let worker_src = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/worker.rs"))?;
  assert!(
    !config_src.contains("thread_local"),
    "config.rs must not install thread-local staging state"
  );
  assert!(
    !config_src.contains("configure_staging_dir") && !config_src.contains("STAGING_DIR"),
    "config parsing must stay free of global staging side effects"
  );
  assert!(
    worker_src.contains("run_worker_and_gc_loop("),
    "service loop must use the single staging-aware loop entry"
  );
  assert!(
    worker_src.contains("staging_dir: Some(cfg.work_dir.clone())"),
    "service loop must pass cfg.work_dir into the worker loop"
  );
  Ok(())
}
