use std::{env, fs, process};

use anydb_compact::{ConfigErr, load_config, parse_config};

const VALID_NT: &str = "\
node_id: n1
listen_addr: 198.51.100.2:9310
obj_endpoint: http://198.51.100.1:9000
work_dir: /var/lib/anydb/compact
poll_ms: 500
heartbeat_ms: 2000
lease_timeout_ms: 10000
gc_grace_ms: 60000
max_job_cnt: 4
";

#[test]
fn parses_valid_compact_nt_and_rejects_bad_configs() {
  let cfg = parse_config(VALID_NT).unwrap();
  assert_eq!(cfg.node_id, "n1");
  assert_eq!(cfg.listen_addr, "198.51.100.2:9310");
  assert_eq!(cfg.max_job_cnt, 4);

  let bad_lease = VALID_NT.replace("lease_timeout_ms: 10000", "lease_timeout_ms: 2000");
  assert!(matches!(
    parse_config(&bad_lease),
    Err(ConfigErr::Invalid("lease_timeout_ms"))
  ));

  let empty_node = VALID_NT.replace("node_id: n1", "node_id: ");
  assert!(parse_config(&empty_node).is_err());

  let zero_jobs = VALID_NT.replace("max_job_cnt: 4", "max_job_cnt: 0");
  assert!(matches!(
    parse_config(&zero_jobs),
    Err(ConfigErr::Invalid("max_job_cnt"))
  ));
}

#[test]
fn loads_valid_and_rejects_invalid_config_file() {
  let dir = env::temp_dir().join(format!("anydb-compact-test-{}", process::id()));
  fs::create_dir_all(&dir).unwrap();
  let cfg_file = dir.join("compact.nt");
  fs::write(&cfg_file, VALID_NT).unwrap();
  assert_eq!(load_config(&cfg_file).unwrap().node_id, "n1");

  fs::write(&cfg_file, "node_id: bad\n").unwrap();
  assert!(load_config(&cfg_file).is_err());

  let _ = fs::remove_dir_all(&dir);
}
