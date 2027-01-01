//! First-use authorization is CLI-only. No test opens a storage target.

use std::fs;
#[cfg(feature = "role-obj")]
use std::{
  pin::pin,
  task::{Context, Waker},
  time::{Duration, Instant},
};

#[cfg(feature = "role-obj")]
use anydb_net::Shutdown;
use anydb_srv::{
  DaemonCfg,
  config::{FileCfg, NodeFileCfg, NvmeFileCfg, build_cfg, configure_cmd, load_conf_dir},
  error::Error,
  role::{CompiledRoleMask, ResolvedRoles, validate_node_roles},
};
use clap_args::clap::Command;
#[cfg(feature = "role-obj")]
use hio::MockRuntime;

#[cfg(feature = "role-obj")]
#[allow(dead_code)]
#[path = "../src/server/node_obj/rpc/wait.rs"]
mod wait;

#[path = "support/socket_dir.rs"]
mod socket_dir;

const CLUSTER: &str = "aAbBcCdDeEfF00112233445566778899";
const DISK_A: &str = "259:256:26214400000";
const DISK_B: &str = "259:257:26214400000";

#[cfg(feature = "role-obj")]
#[test]
fn raw_mount_wait_survives_slow_scans_without_extending_each_attempt() {
  let start = Instant::now();
  let ordinary = wait::mount_deadline(start, false);
  let first = wait::mount_deadline(start, true);
  let late = start + Duration::from_secs(50);
  assert_eq!(ordinary.duration_since(start), Duration::from_secs(30));
  assert!(wait::attempt_timeout(ordinary, late).is_zero());
  assert_eq!(wait::attempt_timeout(first, late), Duration::from_secs(2));
  let end = start + Duration::from_secs(15 * 60);
  let tail = Duration::from_millis(20);
  assert_eq!(wait::attempt_timeout(first, end - tail), tail);
  assert!(wait::attempt_timeout(first, end).is_zero());
}

#[cfg(feature = "role-obj")]
#[test]
fn shutdown_interrupts_raw_mount_retry_pause() {
  MockRuntime::new()
    .expect("mock runtime")
    .block_on(Box::pin(async {
      let stop = Shutdown::new();
      let peer = stop.child();
      let mut pause = pin!(wait::sleep_stop(Some(&peer), Duration::from_millis(30)));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(pause.as_mut().poll(&mut cx).is_pending());
      stop.trigger();
      // The child receives its parent's shutdown through a local watcher task.
      assert!(pause.await);
      assert!(peer.hit());
    }));
}

fn file() -> FileCfg {
  FileCfg {
    data_dir: Some("/mock/catalog".into()),
    worker_core_cnt: Some(1),
    role_li: Some(vec!["obj".into()]),
    node: Some(NodeFileCfg {
      nvme_li: Some(
        ["/mock/b", "/mock/a"]
          .map(|path| NvmeFileCfg {
            path: path.into(),
            ..Default::default()
          })
          .into(),
      ),
      ..Default::default()
    }),
    ..Default::default()
  }
}

fn resolve(file: FileCfg, arg_li: &[&str]) -> Result<DaemonCfg, String> {
  let matches = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(
      ["anydbd", "--pg-enabled", "false"]
        .into_iter()
        .chain(arg_li.iter().copied()),
    )
    .map_err(|err| err.to_string())?;
  build_cfg(&matches, file).map_err(|err| err.to_string())
}

fn request(file: FileCfg, roles: &str, cluster: &str, target: &str) -> Result<DaemonCfg, String> {
  resolve(
    file,
    &[
      "--roles",
      roles,
      "--init-raw-cluster",
      cluster,
      "--init-raw-device",
      DISK_A,
      "--init-raw-device",
      target,
    ],
  )
}

#[test]
fn ordinary_boot_cannot_inherit_raw_initialization() {
  assert!(
    resolve(file(), &[])
      .expect("ordinary configuration")
      .node
      .raw_init
      .is_none()
  );
  assert!(
    resolve(file(), &["--roles", "obj"])
      .expect("object configuration")
      .node
      .raw_init
      .is_none()
  );
  assert!(serde_nt::from_str::<NodeFileCfg>("init_raw_cluster: deadbeef\n").is_err());
  assert!(serde_nt::from_str::<FileCfg>("init_raw_device: 259:256:4096\n").is_err());
}

#[test]
fn raw_init_needs_explicit_role_and_both_arguments() {
  for arg_li in [
    &["--roles", "obj", "--init-raw-cluster", CLUSTER][..],
    &["--roles", "obj", "--init-raw-device", DISK_A],
    &[
      "--init-raw-cluster",
      CLUSTER,
      "--init-raw-device",
      DISK_A,
      "--init-raw-device",
      DISK_B,
    ],
    &[
      "--roles",
      "obj",
      "--init-raw-cluster",
      CLUSTER,
      "--init-raw-device",
      DISK_A,
    ],
  ] {
    assert!(resolve(file(), arg_li).is_err(), "{arg_li:?}");
  }
  for role in ["", "kv", "obj,kv", "obj,obj"] {
    assert!(request(file(), role, CLUSTER, DISK_B).is_err(), "{role}");
  }
}

#[test]
fn raw_init_rejects_unbound_and_ambiguous_identities() {
  for cluster in [
    "",
    "deadbeef",
    "00000000000000000000000000000000",
    "gabbccddeeff00112233445566778899",
    "+abbccddeeff00112233445566778899",
  ] {
    assert!(
      request(file(), "obj", cluster, DISK_B).is_err(),
      "{cluster}"
    );
  }
  for disk in [
    DISK_A,
    "259:256:4096",
    "259:257",
    "259:257:4096:1",
    "+259:1:4096",
    "259:-1:4096",
    "0:1:4096",
    "4096:1:4096",
    "259:1048576:4096",
    "259:1:0",
    "259:1:18446744073709551616",
  ] {
    assert!(request(file(), "obj", CLUSTER, disk).is_err(), "{disk}");
  }
  let mut missing = file();
  missing.node = None;
  assert!(request(missing, "obj", CLUSTER, DISK_B).is_err());
  let mut no_catalog = file();
  no_catalog.data_dir = None;
  assert!(request(no_catalog, "obj", CLUSTER, DISK_B).is_err());
  let mut duplicate = file();
  let disk_li = duplicate.node.as_mut().unwrap().nvme_li.as_mut().unwrap();
  disk_li[1].path = disk_li[0].path.clone();
  assert!(request(duplicate, "obj", CLUSTER, DISK_B).is_err());
  let mut extra = file();
  extra.node.as_mut().unwrap().dns_enabled = Some(true);
  assert!(request(extra, "obj", CLUSTER, DISK_B).is_err());
  let mut remote = file();
  remote.node.as_mut().unwrap().kv_peer_li = Some(vec!["127.0.0.1:3333".into()]);
  assert!(request(remote, "obj", CLUSTER, DISK_B).is_err());
  let mut multi = file();
  multi.worker_core_cnt = Some(2);
  assert!(request(multi, "obj", CLUSTER, DISK_B).is_err());
}

#[test]
fn directory_cli_selects_only_the_explicit_storage_role() {
  let dir = socket_dir::unique_dir("raw-init");
  let catalog = dir.join("catalog");
  let a = dir.join("mock-b");
  let b = dir.join("mock-a");
  fs::write(
    dir.join("node.nt"),
    format!(
      "node_id: 1\nworker_core_cnt: 1\ndata_dir: {}\n",
      catalog.display()
    ),
  )
  .expect("write node config");
  let disk_list = format!(
    "nvme_li:\n  -\n    path: {}\n  -\n    path: {}\n",
    a.display(),
    b.display()
  );
  let obj = dir.join("obj.nt");
  fs::write(&obj, format!("enabled: true\n{disk_list}")).expect("write object config");
  let matches = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from([
      "anydbd",
      "--conf-dir",
      dir.to_str().unwrap(),
      "--roles",
      "obj",
      "--init-raw-cluster",
      CLUSTER,
      "--init-raw-device",
      DISK_A,
      "--init-raw-device",
      DISK_B,
    ])
    .expect("raw initialization CLI");
  let result = load_conf_dir(&matches);
  if cfg!(all(target_os = "linux", feature = "role-obj")) {
    let cfg = result.expect("explicit storage config");
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("only obj");
    assert_eq!(
      roles,
      ResolvedRoles {
        obj: true,
        ..Default::default()
      }
    );
    assert_eq!(cfg.node.nvme_li[0].path, a);
    assert_eq!(cfg.node.nvme_li[1].path, b);
    assert!(cfg.node.raw_init.is_some());
  } else {
    assert!(result.is_err());
  }
  fs::write(&obj, format!("enabled: false\n{disk_list}")).expect("disable object storage");
  assert!(load_conf_dir(&matches).is_err());
  fs::write(&obj, "enabled: true\n").expect("remove listed storage");
  assert!(load_conf_dir(&matches).is_err());
  assert!(!a.exists() && !b.exists() && !catalog.exists());
  fs::remove_dir_all(dir).expect("remove test configuration");
}

#[test]
fn raw_init_preserves_the_approved_order_and_catalog() {
  let result = request(file(), "obj", CLUSTER, DISK_B);
  if !cfg!(all(target_os = "linux", feature = "role-obj")) {
    let err = result.expect_err("raw init requires Linux and role-obj");
    assert!(
      err.contains("raw initialization requires"),
      "unexpected error: {err}"
    );
    return;
  }
  let mut cfg = result.expect("explicitly initialized object role");
  let raw_init = cfg.node.raw_init.clone().expect("raw_init must be set");
  assert_eq!(cfg.node.nvme_li.len(), 2);
  cfg.node.nvme_li.swap(0, 1);
  let order_err = cfg
    .validate()
    .expect_err("swapped nvme_li must be rejected");
  assert!(
    matches!(order_err, Error::Invalid(ref msg) if msg == "raw initialization catalog or ordered device paths changed"),
    "unexpected order error: {order_err:?}"
  );
  cfg.node.nvme_li.swap(0, 1);
  cfg.validate().expect("restored order");
  cfg.engine.shared.data_dir = Some("/mock/other".into());
  let dir_err = cfg
    .validate()
    .expect_err("changed data_dir must be rejected");
  assert!(
    matches!(dir_err, Error::Invalid(ref msg) if msg == "raw initialization catalog or ordered device paths changed"),
    "unexpected data_dir error: {dir_err:?}"
  );
  cfg.engine.shared.data_dir = Some("/mock/catalog".into());
  cfg.node.nvme_li.clear();
  let clear_err = cfg
    .validate()
    .expect_err("cleared nvme_li must be rejected");
  assert!(
    matches!(clear_err, Error::Invalid(ref msg) if msg == "raw initialization catalog or ordered device paths changed"),
    "unexpected clear error: {clear_err:?}"
  );
  assert_eq!(cfg.node.raw_init.as_ref(), Some(&raw_init));
}
