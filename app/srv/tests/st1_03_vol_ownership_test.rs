#![cfg(feature = "role-obj")]
//! ST1_03 per-volume EC ownership stamp fail-closed regressions.

use std::{
  collections::BTreeMap,
  fs::{self, File},
  io::{Seek, SeekFrom, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  thread,
  time::Duration,
};

use anydb_net::Shutdown;
use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_LOCK_FILE, CATALOG_WAL_FILE, DiskCfg, DiskObjStore,
  seg_proto::SUPERBLOCK_SLOT_OFFSETS,
};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg, load_conf_dir},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::node::{boot_node_obj, core_io_ctx_cfg_for_core},
};
use clap_args::clap::Command;
use crc32c_simd::crc32c;
use hio::Runtime;
use hio_chan::mpmc;
use hio_exec::timeout;

#[path = "support/socket_dir.rs"]
mod socket_dir;

const OWNED_EC: &[u8] = b"owned-by-ec";
const RAW_IMAGE_LEN: u64 = 20 * 1024 * 1024;
const VOL_OWNER_KEY: &str = "sys/node/vol_owner";

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    Self(socket_dir::unique_dir(tag))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn base_cfg(root: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--pg-enabled", "false"])
    .expect("cli");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("cfg");
  cfg.conf_dir = root.to_path_buf();
  cfg.engine.shared.data_dir = Some(root.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = None;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg
}

fn cfg_with_drives(root: &Path, drives: &[&Path], ec_k: u8, ec_m: u8) -> DaemonCfg {
  let mut cfg = base_cfg(root);
  cfg.node.nvme_li = drives
    .iter()
    .map(|path| NvmeDeviceCfg {
      path: path.to_path_buf(),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    })
    .collect();
  cfg
}

fn write_conf(dir: &Path, data_dir: &Path, drives: &[&Path], ec: Option<(u8, u8)>) {
  fs::write(
    dir.join("node.nt"),
    format!(
      "node_id: 1\nworker_core_cnt: 1\ndata_dir: {}\n",
      data_dir.display()
    ),
  )
  .expect("node.nt");
  let mut obj = String::from("enabled: true\nnvme_li:\n");
  for path in drives {
    obj.push_str(&format!("  - path: {}\n", path.display()));
    if let Some((ec_k, ec_m)) = ec {
      obj.push_str(&format!("    ec_k: {ec_k}\n    ec_m: {ec_m}\n"));
    }
  }
  fs::write(dir.join("obj.nt"), obj).expect("obj.nt");
}

fn conf_cfg(conf: &Path) -> DaemonCfg {
  let conf_str = conf.to_str().expect("conf path");
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from([
      "anydbd",
      "--conf-dir",
      conf_str,
      "--roles",
      "obj",
      "--pg-enabled",
      "false",
    ])
    .expect("conf cli");
  load_conf_dir(&matches).expect("load conf dir")
}

fn roles_of(cfg: &DaemonCfg) -> ResolvedRoles {
  validate_node_roles(cfg, CompiledRoleMask::current(), &[]).expect("roles")
}

fn boot_put(cfg: &DaemonCfg, key: &str, payload: &[u8]) {
  let roles = roles_of(cfg);
  let key = ObjKey::parse(key).expect("key");
  let payload = payload.to_vec();
  Runtime::new().expect("rt").block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(cfg, roles, 0, &stop).await.expect("boot");
    let obj = obj_opt.expect("obj store");
    obj
      .put(&key, &payload, PutCond::if_absent())
      .await
      .expect("put");
    assert_eq!(obj.get(&key).await.expect("get").data, payload);
    drop(obj);
    stop.trigger();
    for handle in handles {
      let _ = handle.await;
    }
  }));
}

fn boot_get_expect(cfg: &DaemonCfg, key: &str, expected: &[u8]) {
  let roles = roles_of(cfg);
  let key = ObjKey::parse(key).expect("key");
  let expected = expected.to_vec();
  Runtime::new().expect("rt").block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(cfg, roles, 0, &stop).await.expect("boot");
    let obj = obj_opt.expect("obj store");
    assert_eq!(obj.get(&key).await.expect("get").data, expected);
    drop(obj);
    stop.trigger();
    for handle in handles {
      let _ = handle.await;
    }
  }));
}

fn boot_fail(cfg: &DaemonCfg) -> String {
  let roles = roles_of(cfg);
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    match boot_node_obj(cfg, roles, 0, &stop).await {
      Ok((obj, handles)) => {
        drop(obj);
        stop.trigger();
        for handle in handles {
          let _ = handle.await;
        }
        panic!("expected boot failure");
      }
      Err(err) => err.to_string(),
    }
  }))
}

type TreeSnapshot = BTreeMap<PathBuf, Option<Vec<u8>>>;

fn walk_tree(path: &Path, out: &mut TreeSnapshot) {
  let Ok(meta) = fs::symlink_metadata(path) else {
    return;
  };
  if meta.is_dir() {
    out.insert(path.to_path_buf(), None);
    if let Ok(entries) = fs::read_dir(path) {
      for entry in entries.flatten() {
        walk_tree(&entry.path(), out);
      }
    }
  } else if meta.is_file() {
    out.insert(
      path.to_path_buf(),
      Some(fs::read(path).expect("snapshot file")),
    );
  }
}

fn snapshot(root: &Path) -> TreeSnapshot {
  let mut out = TreeSnapshot::new();
  walk_tree(root, &mut out);
  out
}

fn assert_unchanged(root: &Path, before: &TreeSnapshot, label: &str) {
  let after = snapshot(root);
  let mut changed = Vec::new();
  for key in before.keys().chain(after.keys()) {
    if before.get(key) != after.get(key) && !changed.contains(key) {
      changed.push(key.clone());
    }
  }
  assert!(
    changed.is_empty(),
    "write detected for {label}: {changed:?}"
  );
}

fn tamper_layout_gen(drive_root: &Path) {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let disk = DiskObjStore::open_dir(DiskCfg::new(drive_root))
      .await
      .expect("open drive");
    let key = ObjKey::parse(VOL_OWNER_KEY).expect("vol_owner key");
    let mut raw = disk.get(&key).await.expect("get vol_owner").data;
    assert!(raw.len() >= 56);
    assert_eq!(&raw[..4], b"PEVO");
    let mut raw_gen = [0_u8; 8];
    raw_gen.copy_from_slice(&raw[12..20]);
    let next = u64::from_le_bytes(raw_gen).wrapping_add(1);
    raw[12..20].copy_from_slice(&next.to_le_bytes());
    let body_len = raw.len() - 4;
    let crc = crc32c(&raw[..body_len]);
    raw[body_len..].copy_from_slice(&crc.to_le_bytes());
    disk
      .put(&key, &raw, PutCond::overwrite())
      .await
      .expect("tamper vol_owner");
  }));
}

fn damage_superblock_slot(segment: &Path) {
  let offset = SUPERBLOCK_SLOT_OFFSETS[1];
  let mut file = fs::OpenOptions::new()
    .write(true)
    .open(segment)
    .expect("open seg0");
  file.seek(SeekFrom::Start(offset)).expect("seek slot");
  file
    .write_all(&[0xa5_u8; 256])
    .expect("corrupt superblock slot");
  file.sync_all().expect("sync damaged superblock slot");
}

fn append_torn_wal_tail(wal: &Path) {
  let original = fs::read(wal).expect("read catalog wal");
  assert!(original.len() >= 10, "expected non-empty catalog wal");
  let mut file = fs::OpenOptions::new()
    .append(true)
    .open(wal)
    .expect("open catalog wal");
  file
    .write_all(&original[..10])
    .expect("append torn wal tail");
  file.sync_all().expect("sync torn wal tail");
}

fn free_tcp_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  listener.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    let Ok(u0) = UdpSocket::bind("127.0.0.1:0") else {
      continue;
    };
    let base = u0.local_addr().expect("udp addr").port();
    if base < 65000
      && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
      && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
    {
      return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
    }
  }
  panic!("failed to allocate consecutive peer ports");
}

fn obj_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 1)
}

fn two_node_cfgs(root: &Path) -> (DaemonCfg, DaemonCfg) {
  let peer_li = [free_peer_block(), free_peer_block()];
  let obj_peer_li: Vec<SocketAddr> = peer_li.iter().map(|&p| obj_addr(p)).collect();
  let build = |id: u32, tag: &str, peer: SocketAddr| {
    let node_root = root.join(tag);
    let d0 = node_root.join("d0");
    let d1 = node_root.join("d1");
    fs::create_dir_all(&d0).expect("d0");
    fs::create_dir_all(&d1).expect("d1");
    let mut cfg = cfg_with_drives(&node_root, &[d0.as_path(), d1.as_path()], 2, 2);
    cfg.engine.shared.node_id = Some(id);
    cfg.node.peer_listen = Some(peer);
    cfg.node.obj_peer_li = obj_peer_li.clone();
    cfg.admin_listen = free_tcp_addr();
    cfg
  };
  (build(1, "n1", peer_li[0]), build(2, "n2", peer_li[1]))
}

fn two_node_converged(root: &Path, stagger_ms: u64) -> Result<(), String> {
  let (c1, c2) = two_node_cfgs(root);
  let (r1, r2) = (roles_of(&c1), roles_of(&c2));
  let (tx_written, rx_written) = mpmc::one_async::<()>();
  let (tx_done, rx_done) = mpmc::one_async::<()>();
  let wait = Duration::from_secs(60);
  thread::scope(|scope| {
    let h1 = scope.spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let stop = Shutdown::new();
        let (obj_opt, handles) = match boot_node_obj(&c1, r1, 0, &stop).await {
          Ok(pair) => pair,
          Err(err) => {
            stop.trigger();
            return Err(format!("node1 boot failed: {err}"));
          }
        };
        let outcome = async move {
          let obj = obj_opt.ok_or_else(|| String::from("node1 missing obj store"))?;
          let key = ObjKey::parse("st1_03/concurrent-owned").map_err(|err| err.to_string())?;
          obj
            .put(&key, OWNED_EC, PutCond::if_absent())
            .await
            .map_err(|err| format!("node1 put failed: {err}"))?;
          let _ = tx_written.try_send(());
          let done = timeout(wait, rx_done.recv()).await;
          drop(obj);
          Ok::<_, String>(done)
        }
        .await;
        stop.trigger();
        for handle in handles {
          let _ = handle.await;
        }
        outcome?
          .map_err(|_| String::from("node1 shutdown signal timed out"))?
          .map_err(|err| format!("node1 shutdown signal failed: {err}"))?;
        Ok(())
      }))
    });
    let h2 = scope.spawn(move || -> Result<(), String> {
      if stagger_ms > 0 {
        thread::sleep(Duration::from_millis(stagger_ms));
      }
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let stop = Shutdown::new();
        let (obj_opt, handles) = match boot_node_obj(&c2, r2, 0, &stop).await {
          Ok(pair) => pair,
          Err(err) => {
            stop.trigger();
            return Err(format!("node2 boot failed: {err}"));
          }
        };
        let outcome = async move {
          let obj = obj_opt.ok_or_else(|| String::from("node2 missing obj store"))?;
          timeout(wait, rx_written.recv())
            .await
            .map_err(|_| String::from("node2 write wait timed out"))?
            .map_err(|err| format!("node2 write wait failed: {err}"))?;
          let key = ObjKey::parse("st1_03/concurrent-owned").map_err(|err| err.to_string())?;
          let data = obj
            .get(&key)
            .await
            .map_err(|err| format!("node2 get failed: {err}"))?;
          if data.data != OWNED_EC {
            return Err(format!("node2 read mismatch: {:?}", data.data));
          }
          let _ = tx_done.try_send(());
          drop(obj);
          Ok::<(), String>(())
        }
        .await;
        stop.trigger();
        for handle in handles {
          let _ = handle.await;
        }
        outcome
      }))
    });
    let run1 = h1
      .join()
      .map_err(|_| String::from("node1 thread panicked"))?;
    let run2 = h2
      .join()
      .map_err(|_| String::from("node2 thread panicked"))?;
    run1?;
    run2
  })
}

fn make_orphan_mpool_layout(root: &Path) {
  let drive_roots = [
    root.join("n1/d0"),
    root.join("n1/d1"),
    root.join("n2/d0"),
    root.join("n2/d1"),
  ];
  Runtime::new().expect("rt orphan").block_on(Box::pin(async {
    let mkey = ObjKey::parse("m/sys/node/pool_layout").expect("mpool key");
    let mut kept = false;
    for drive in &drive_roots {
      let disk = DiskObjStore::open_dir(DiskCfg::new(drive.join("obj-core-0")))
        .await
        .expect("open drive");
      if disk.get(&mkey).await.is_ok() {
        if kept {
          disk
            .delete(&mkey, DeleteCond::any())
            .await
            .expect("delete mpool");
        } else {
          kept = true;
        }
      }
      let page = disk
        .list_page(&ListPageReq::prefix("d/", 512))
        .await
        .expect("list blobs");
      for item in page.item_li {
        if item.key.as_str().ends_with("/sys/node/pool_layout") {
          disk
            .delete(&item.key, DeleteCond::any())
            .await
            .expect("delete layout blob");
        }
      }
    }
    assert!(kept, "expected a replicated layout slot to orphan");
  }));
}

fn boot_concurrently_expect_failure(
  c1: DaemonCfg,
  c2: DaemonCfg,
) -> (Result<String, String>, Result<String, String>) {
  let (r1, r2) = (roles_of(&c1), roles_of(&c2));
  thread::scope(|scope| {
    let h1 = scope.spawn(move || -> Result<String, String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let stop = Shutdown::new();
        match boot_node_obj(&c1, r1, 0, &stop).await {
          Ok((obj_opt, handles)) => {
            drop(obj_opt);
            stop.trigger();
            for handle in handles {
              let _ = handle.await;
            }
            Err(String::from("node1 unexpectedly booted"))
          }
          Err(err) => Ok(err.to_string()),
        }
      }))
    });
    let h2 = scope.spawn(move || -> Result<String, String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let stop = Shutdown::new();
        match boot_node_obj(&c2, r2, 0, &stop).await {
          Ok((obj_opt, handles)) => {
            drop(obj_opt);
            stop.trigger();
            for handle in handles {
              let _ = handle.await;
            }
            Err(String::from("node2 unexpectedly booted"))
          }
          Err(err) => Ok(err.to_string()),
        }
      }))
    });
    (
      h1.join().expect("node1 join"),
      h2.join().expect("node2 join"),
    )
  })
}

#[test]
fn st1_03_directory_ec_owner_rejects_local_and_reordered_modes() {
  let tmp = TempDir::new("st1-03-dir-modes");
  let root = tmp.path();
  let (a, b) = (root.join("A"), root.join("B"));
  fs::create_dir_all(&a).expect("A");
  fs::create_dir_all(&b).expect("B");
  let (ap, bp) = (a.as_path(), b.as_path());
  let ec_cfg = cfg_with_drives(root, &[ap, bp], 1, 1);
  boot_put(&ec_cfg, "st1_03/owned", OWNED_EC);
  let before = snapshot(root);

  let local_ab = cfg_with_drives(root, &[ap, bp], 1, 0);
  let err = boot_fail(&local_ab);
  assert!(err.contains("pool_layout"), "{err}");
  assert_unchanged(root, &before, "1+0 (A,B)");

  let local_ba = cfg_with_drives(root, &[bp, ap], 1, 0);
  let err = boot_fail(&local_ba);
  assert!(err.contains("pool_layout"), "{err}");
  assert_unchanged(root, &before, "reordered 1+0 (B,A)");

  for (label, ec) in [("explicit", Some((1_u8, 0_u8))), ("omitted", None)] {
    let conf = TempDir::new(label);
    write_conf(conf.path(), root, &[bp, ap], ec);
    let cfg = conf_cfg(conf.path());
    assert_eq!((cfg.node.nvme_li[0].ec_k, cfg.node.nvme_li[0].ec_m), (1, 0));
    let err = boot_fail(&cfg);
    assert!(err.contains("pool_layout"), "{label}: {err}");
    assert_unchanged(root, &before, label);
  }
}

#[test]
fn st1_03_subset_reorder_and_layout_gen_divergence_fail_closed() {
  let tmp = TempDir::new("st1-03-subset");
  let root = tmp.path();
  let (a, b, c) = (root.join("A"), root.join("B"), root.join("C"));
  fs::create_dir_all(&a).expect("A");
  fs::create_dir_all(&b).expect("B");
  fs::create_dir_all(&c).expect("C");
  let (ap, bp, cp) = (a.as_path(), b.as_path(), c.as_path());
  let ec_cfg = cfg_with_drives(root, &[ap, bp], 1, 1);
  boot_put(&ec_cfg, "st1_03/owned", OWNED_EC);
  let before = snapshot(root);

  let cases = [
    ("subset-1+0", cfg_with_drives(root, &[bp], 1, 0)),
    ("subset-1+1", cfg_with_drives(root, &[bp], 1, 1)),
    ("bc-1+1", cfg_with_drives(root, &[bp, cp], 1, 1)),
    ("cb-1+1", cfg_with_drives(root, &[cp, bp], 1, 1)),
    ("bc-1+0", cfg_with_drives(root, &[bp, cp], 1, 0)),
    ("cb-1+0", cfg_with_drives(root, &[cp, bp], 1, 0)),
  ];
  for (label, cfg) in cases {
    let err = boot_fail(&cfg);
    assert!(
      err.contains("EC") || err.contains("pool_layout") || err.contains("mismatch"),
      "{label}: {err}"
    );
    assert_unchanged(root, &before, label);
  }

  let omit_cases: [(&str, Vec<&Path>); 2] = [("omit-b", vec![bp]), ("omit-bc", vec![bp, cp])];
  for (label, drives) in omit_cases {
    let conf = TempDir::new(label);
    write_conf(conf.path(), root, &drives, None);
    let cfg = conf_cfg(conf.path());
    assert_eq!((cfg.node.nvme_li[0].ec_k, cfg.node.nvme_li[0].ec_m), (1, 0));
    let err = boot_fail(&cfg);
    assert!(
      err.contains("EC") || err.contains("pool_layout") || err.contains("mismatch"),
      "{label}: {err}"
    );
    assert_unchanged(root, &before, label);
  }

  boot_get_expect(&ec_cfg, "st1_03/owned", OWNED_EC);
  let ec_ba = cfg_with_drives(root, &[bp, ap], 1, 1);
  boot_get_expect(&ec_ba, "st1_03/owned", OWNED_EC);

  tamper_layout_gen(&b.join("obj-core-0"));
  let tampered = snapshot(root);
  let err = boot_fail(&ec_cfg);
  assert!(err.contains("mismatch"), "{err}");
  assert_unchanged(root, &tampered, "layout_gen divergence");
}

#[test]
fn st1_03_local_volume_not_claimed_by_ec_and_empty_nvme_skips_probe() {
  let tmp = TempDir::new("st1-03-local");
  let root = tmp.path();
  let (a, b) = (root.join("A"), root.join("B"));
  fs::create_dir_all(&a).expect("A");
  fs::create_dir_all(&b).expect("B");
  let local_cfg = cfg_with_drives(root, &[a.as_path(), b.as_path()], 1, 0);
  boot_put(&local_cfg, "st1_03/local", b"owned-by-local");
  let before = snapshot(root);

  let ec_cfg = cfg_with_drives(root, &[a.as_path(), b.as_path()], 1, 1);
  let err = boot_fail(&ec_cfg);
  assert!(err.contains("missing layout"), "{err}");
  assert_unchanged(root, &before, "local claim by EC");

  let empty = TempDir::new("st1-03-no-nvme");
  let mut no_nvme = base_cfg(empty.path());
  no_nvme.node.nvme_li.clear();
  let roles = roles_of(&no_nvme);
  assert_eq!(
    core_io_ctx_cfg_for_core(&no_nvme, 0, 1, roles).fixed_buf_slots,
    32
  );
  boot_put(&no_nvme, "st1_03/no-nvme", b"directory-only");
  assert!(empty.path().join("obj-core-0").exists());
}

#[test]
fn st1_03_raw_images_ec_owner_reject_local_reordered_and_subset() {
  let tmp = TempDir::new("st1-03-raw");
  let root = tmp.path();
  let catalog = root.join("catalog");
  fs::create_dir_all(&catalog).expect("catalog");
  let (a_img, b_img) = (root.join("A.img"), root.join("B.img"));
  for path in [&a_img, &b_img] {
    File::create(path)
      .expect("create image")
      .set_len(RAW_IMAGE_LEN)
      .expect("image len");
  }
  let (a_path, b_path) = (a_img.as_path(), b_img.as_path());
  let mut ec_cfg = cfg_with_drives(root, &[a_path, b_path], 1, 1);
  ec_cfg.engine.shared.data_dir = Some(catalog);
  boot_put(&ec_cfg, "st1_03/raw-owned", OWNED_EC);
  let before = snapshot(root);

  let mut local_cfg = ec_cfg.clone();
  for disk in &mut local_cfg.node.nvme_li {
    disk.ec_m = 0;
  }
  let err = boot_fail(&local_cfg);
  assert!(err.contains("pool_layout"), "{err}");
  assert_unchanged(root, &before, "raw 1+0");

  let mut reordered = ec_cfg.clone();
  reordered.node.nvme_li.swap(0, 1);
  let err = boot_fail(&reordered);
  assert!(err.contains("raw") || err.contains("catalog"), "{err}");
  assert_unchanged(root, &before, "raw reordered");

  let mut subset = ec_cfg.clone();
  subset.node.nvme_li = vec![ec_cfg.node.nvme_li[1].clone()];
  let err = boot_fail(&subset);
  assert!(
    err.contains("EC") || err.contains("raw") || err.contains("pool_layout"),
    "{err}"
  );
  assert_unchanged(root, &before, "raw subset 1+1");

  let mut subset_local = subset.clone();
  subset_local.node.nvme_li[0].ec_m = 0;
  let err = boot_fail(&subset_local);
  assert!(
    err.contains("raw") || err.contains("catalog") || err.contains("pool_layout"),
    "{err}"
  );
  assert_unchanged(root, &before, "raw subset 1+0");

  boot_get_expect(&ec_cfg, "st1_03/raw-owned", OWNED_EC);
}

#[test]
fn st1_03_unclean_shutdown_damaged_volume_rejects_switches_without_writes() {
  let tmp = TempDir::new("st1-03-unclean");
  let root = tmp.path();
  let (a, b, c) = (root.join("A"), root.join("B"), root.join("C"));
  fs::create_dir_all(&a).expect("A");
  fs::create_dir_all(&b).expect("B");
  fs::create_dir_all(&c).expect("C");
  let (ap, bp, cp) = (a.as_path(), b.as_path(), c.as_path());
  let ec_cfg = cfg_with_drives(root, &[ap, bp], 1, 1);
  boot_put(&ec_cfg, "st1_03/owned", OWNED_EC);

  let b_drive = b.join("obj-core-0");
  let seg0 = b_drive.join("segments").join("seg_000000.dat");
  let cat = b_drive.join(CATALOG_DIR);
  damage_superblock_slot(&seg0);
  append_torn_wal_tail(&cat.join(CATALOG_WAL_FILE));
  fs::write(cat.join("lsm_000099.idx.tmp"), b"partial").expect("leftover tmp");
  fs::remove_file(cat.join(CATALOG_LOCK_FILE)).expect("remove catalog lock");
  assert!(!cat.join(CATALOG_LOCK_FILE).exists());

  tamper_layout_gen(&a.join("obj-core-0"));
  let before = snapshot(root);

  let local_cases = [
    ("unclean-1+0-b", cfg_with_drives(root, &[bp], 1, 0)),
    ("unclean-1+0-ba", cfg_with_drives(root, &[bp, ap], 1, 0)),
    ("unclean-1+0-bc", cfg_with_drives(root, &[bp, cp], 1, 0)),
  ];
  for (label, cfg) in local_cases {
    let err = boot_fail(&cfg);
    assert!(err.contains("pool_layout"), "{label}: {err}");
    assert_unchanged(root, &before, label);
  }

  let ec_b = cfg_with_drives(root, &[bp], 1, 1);
  let err = boot_fail(&ec_b);
  assert!(
    err.contains("EC") || err.contains("mismatch"),
    "unclean-1+1-b: {err}"
  );
  assert_unchanged(root, &before, "unclean-1+1-b");

  let ec_bc = cfg_with_drives(root, &[bp, cp], 1, 1);
  let err = boot_fail(&ec_bc);
  assert!(
    err.contains("EC") || err.contains("mismatch") || err.contains("layout"),
    "unclean-1+1-bc: {err}"
  );
  assert_unchanged(root, &before, "unclean-1+1-bc");

  let err = boot_fail(&ec_cfg);
  assert!(err.contains("mismatch"), "unclean-1+1-gen: {err}");
  assert_unchanged(root, &before, "unclean-1+1-gen");
  assert!(!cat.join(CATALOG_LOCK_FILE).exists());
  assert_eq!(
    fs::read(cat.join("lsm_000099.idx.tmp")).expect("tmp leftover"),
    b"partial"
  );
}

#[test]
fn st1_03_concurrent_multinode_cold_start_converges_without_false_claim() {
  for stagger_ms in [0_u64, 10] {
    let tmp = TempDir::new(&format!("st1-03-concurrent-{stagger_ms}"));
    two_node_converged(tmp.path(), stagger_ms)
      .unwrap_or_else(|err| panic!("stagger {stagger_ms}ms: {err}"));
  }

  let tmp = TempDir::new("st1-03-orphan-mpool");
  let root = tmp.path();
  two_node_converged(root, 0).expect("prepare existing EC volumes");
  make_orphan_mpool_layout(root);
  let before = snapshot(root);
  let (c1, c2) = two_node_cfgs(root);
  let (err1, err2) = boot_concurrently_expect_failure(c1, c2);
  let err1 = err1.expect("node1 boot must fail closed");
  let err2 = err2.expect("node2 boot must fail closed");
  let is_orphan_reject = |msg: &str| msg.contains("already claimed") || msg.contains("obj peer");
  assert!(
    err1.contains("already claimed") || err2.contains("already claimed"),
    "expected at least one node to report already claimed: node1={err1} node2={err2}"
  );
  assert!(is_orphan_reject(&err1), "node1: {err1}");
  assert!(is_orphan_reject(&err2), "node2: {err2}");
  assert_unchanged(root, &before, "orphan m/sys/node/pool_layout");
}
