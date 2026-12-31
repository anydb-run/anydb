#![cfg(feature = "role-obj")]
//! FD1_10 regression tests for verifiable EC pool init intent and deterministic resume.

use std::{
  cell::Cell,
  collections::BTreeMap,
  env,
  error::Error,
  fmt::Debug,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
  },
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore, InspectedVolKeys};
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::node_obj::{
    EcInitHook, EcInitStage, EcPoolLayout, boot_node_obj, boot_node_obj_with_init_hook,
    decode_ec_pool_layout,
  },
};
use clap_args::clap::Command;
use crc32c_simd::crc32c;
use hio::Runtime;

const INTENT_KEY: &str = "sys/node/pool_init";
const PECL_KEY: &str = "sys/node/pool_layout";
const OWNER_KEY: &str = "sys/node/vol_owner";
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";
const TOPO_GEN1_KEY: &str = "sys/pool/topo/g/0000000000000001";
const TOPO_GEN2_KEY: &str = "sys/pool/topo/g/0000000000000002";
const SNAP_KEYS: [&str; 6] = [
  INTENT_KEY,
  PECL_KEY,
  OWNER_KEY,
  TOPO_HEAD_KEY,
  TOPO_GEN1_KEY,
  TOPO_GEN2_KEY,
];
const DRIVE_CNT: usize = 16;

type TestRes = Result<(), Box<dyn Error>>;
type TreeSnapshot = BTreeMap<PathBuf, Option<Vec<u8>>>;

thread_local! {
  static FD1_10_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

fn le_u32(bytes: &[u8]) -> Result<u32, Box<dyn Error>> {
  Ok(u32::from_le_bytes(bytes.try_into().map_err(to_err)?))
}

fn le_u64(bytes: &[u8]) -> Result<u64, Box<dyn Error>> {
  Ok(u64::from_le_bytes(bytes.try_into().map_err(to_err)?))
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = FD1_10_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-fd1-10-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn build_ec_cfg(root: &Path, drive_dirs: &[PathBuf]) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = root.to_path_buf();
  cfg.engine.shared.data_dir = Some(root.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = None;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.node.nvme_li = drive_dirs
    .iter()
    .map(|path| NvmeDeviceCfg {
      path: path.clone(),
      io_budget_cost: 2048,
      ec_k: 3,
      ec_m: 1,
    })
    .collect();
  Ok(cfg)
}

struct Fixture {
  root: PathBuf,
  drive_dir_li: Vec<PathBuf>,
  cfg: DaemonCfg,
  roles: ResolvedRoles,
}

impl Fixture {
  fn new(tag: &str, drive_cnt: usize) -> Result<Self, Box<dyn Error>> {
    let root = unique_dir(tag)?;
    let mut drive_dir_li = Vec::with_capacity(drive_cnt);
    for idx in 0..drive_cnt {
      let drive_dir = root.join(format!("d{idx}"));
      fs::create_dir_all(&drive_dir)?;
      drive_dir_li.push(drive_dir);
    }
    let cfg = build_ec_cfg(&root, &drive_dir_li)?;
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
    Ok(Self {
      root,
      drive_dir_li,
      cfg,
      roles,
    })
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.root);
  }
}

fn stage_bit(stage: EcInitStage) -> u8 {
  match stage {
    EcInitStage::AfterPecl => 1,
    EcInitStage::AfterTopo => 2,
    EcInitStage::AfterFirstVolOwner => 4,
  }
}

fn expected_bits(stage: EcInitStage) -> u8 {
  match stage {
    EcInitStage::AfterPecl => 1,
    EcInitStage::AfterTopo => 1 | 2,
    EcInitStage::AfterFirstVolOwner => 1 | 2 | 4,
  }
}

fn key_value(inspected: &InspectedVolKeys, key: &str) -> Option<Vec<u8>> {
  inspected
    .values
    .get(key)
    .and_then(|value| value.as_ref())
    .cloned()
}

fn count_some(item_li: &[Option<Vec<u8>>]) -> usize {
  item_li.iter().filter(|item| item.is_some()).count()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PoolSnapshot {
  uuid_li: Vec<[u8; 16]>,
  intent: Vec<Option<Vec<u8>>>,
  pecl: Vec<Option<Vec<u8>>>,
  owner: Vec<Option<Vec<u8>>>,
  topo_head: Vec<Option<Vec<u8>>>,
  topo_gen1: Vec<Option<Vec<u8>>>,
  topo_gen2: Vec<Option<Vec<u8>>>,
}

async fn snapshot_pool(fx: &Fixture) -> Result<PoolSnapshot, Box<dyn Error>> {
  let key_li: Vec<ObjKey> = SNAP_KEYS
    .iter()
    .map(|raw| ObjKey::parse(raw))
    .collect::<Result<_, _>>()?;
  let key_ref_li: Vec<&ObjKey> = key_li.iter().collect();
  let mut snap = PoolSnapshot {
    uuid_li: Vec::with_capacity(fx.drive_dir_li.len()),
    intent: Vec::with_capacity(fx.drive_dir_li.len()),
    pecl: Vec::with_capacity(fx.drive_dir_li.len()),
    owner: Vec::with_capacity(fx.drive_dir_li.len()),
    topo_head: Vec::with_capacity(fx.drive_dir_li.len()),
    topo_gen1: Vec::with_capacity(fx.drive_dir_li.len()),
    topo_gen2: Vec::with_capacity(fx.drive_dir_li.len()),
  };
  for drive_dir in &fx.drive_dir_li {
    let inspected = DiskObjStore::inspect_dir_keys_readonly(
      &DiskCfg::new(drive_dir.join("obj-core-0")),
      &key_ref_li,
    )
    .await?
    .ok_or("missing initialized drive directory")?;
    snap.uuid_li.push(inspected.vol_uuid);
    snap.intent.push(key_value(&inspected, INTENT_KEY));
    snap.pecl.push(key_value(&inspected, PECL_KEY));
    snap.owner.push(key_value(&inspected, OWNER_KEY));
    snap.topo_head.push(key_value(&inspected, TOPO_HEAD_KEY));
    snap.topo_gen1.push(key_value(&inspected, TOPO_GEN1_KEY));
    snap.topo_gen2.push(key_value(&inspected, TOPO_GEN2_KEY));
  }
  Ok(snap)
}

fn decode_snapshot_layout(snap: &PoolSnapshot) -> Result<EcPoolLayout, Box<dyn Error>> {
  let raw = snap
    .pecl
    .iter()
    .flatten()
    .next()
    .ok_or("missing sys/node/pool_layout")?;
  let layout = decode_ec_pool_layout(raw)?;
  assert_eq!((layout.ec_k, layout.ec_m), (3, 1));
  assert_eq!(layout.slots.len(), DRIVE_CNT);
  Ok(layout)
}

fn assert_intent_frame(raw: &[u8]) -> TestRes {
  assert!(raw.len() >= 40, "init intent too short: {}", raw.len());
  assert_eq!(&raw[..4], b"PEII");
  assert_eq!(raw[4], 1);
  assert_eq!(raw[5], 3);
  assert_eq!(raw[6], 1);
  assert_eq!(raw[7], 0);
  assert_eq!(le_u32(&raw[8..12])?, 1);
  assert_eq!(le_u64(&raw[12..20])?, 1);
  let body_len = raw.len() - 4;
  let crc = crc32c(&raw[..body_len]);
  assert_eq!(le_u32(&raw[body_len..])?, crc);
  Ok(())
}

fn assert_owner_stamps(snap: &PoolSnapshot, layout: &EcPoolLayout) -> TestRes {
  let cluster_id = ihash::hash128(&icode::encode(layout)).to_le_bytes();
  assert_eq!(snap.owner.len(), DRIVE_CNT);
  for (idx, owner) in snap.owner.iter().enumerate() {
    let raw = owner.as_ref().ok_or("missing vol_owner")?;
    assert_eq!(raw.len(), 56);
    assert_eq!(&raw[..4], b"PEVO");
    assert_eq!(&raw[4..7], &[1_u8, layout.ec_k, layout.ec_m]);
    assert_eq!(raw[7], 0);
    assert_eq!(le_u32(&raw[8..12])?, 1);
    assert_eq!(le_u64(&raw[12..20])?, 1);
    assert_eq!(&raw[20..36], cluster_id.as_slice());
    assert_eq!(&raw[36..52], snap.uuid_li[idx].as_slice());
  }
  Ok(())
}

fn assert_completed_identity(
  before: &PoolSnapshot,
  after: &PoolSnapshot,
  topo_pre: bool,
) -> TestRes {
  assert_eq!(after.uuid_li, before.uuid_li);
  assert_eq!(after.pecl, before.pecl);
  if topo_pre {
    assert_eq!(after.topo_head, before.topo_head);
  }
  assert_eq!(count_some(&after.intent), 0, "pool_init must be deleted");
  assert_eq!(count_some(&after.owner), DRIVE_CNT);
  assert_eq!(count_some(&after.topo_head), 1);
  assert_eq!(count_some(&after.topo_gen1), 1);
  assert_eq!(
    count_some(&after.topo_gen2),
    0,
    "topology published more than once"
  );
  let layout = decode_snapshot_layout(after)?;
  assert_eq!(decode_snapshot_layout(before)?.slots, layout.slots);
  assert_owner_stamps(after, &layout)
}

async fn boot_rw(fx: &Fixture, put: Option<(&str, &[u8])>, check: &[(&str, &[u8])]) -> TestRes {
  let stop = Shutdown::new();
  let (obj_opt, handles) = boot_node_obj(&fx.cfg, fx.roles, 0, &stop).await?;
  let obj = obj_opt.ok_or("missing NodeObjStore")?;
  if let Some((raw_key, data)) = put {
    let key = ObjKey::parse(raw_key)?;
    obj.put(&key, data, PutCond::if_absent()).await?;
  }
  for (raw_key, expected) in check {
    let key = ObjKey::parse(raw_key)?;
    assert_eq!(
      obj.get(&key).await?.data.as_slice(),
      *expected,
      "key {raw_key}"
    );
  }
  drop(obj);
  stop.trigger();
  for handle in handles {
    let _ = handle.await;
  }
  Ok(())
}

async fn boot_interrupted(fx: &Fixture, target: EcInitStage) -> Result<u8, Box<dyn Error>> {
  let stop = Shutdown::new();
  let flags = Arc::new(AtomicU8::new(0));
  let seen = Arc::clone(&flags);
  let hook_stop = stop.clone();
  let hook: EcInitHook = Rc::new(move |stage| {
    seen.fetch_or(stage_bit(stage), Ordering::SeqCst);
    if stage == target {
      hook_stop.trigger();
    }
  });
  let res = boot_node_obj_with_init_hook(&fx.cfg, fx.roles, 0, &stop, Some(hook)).await;
  match res {
    Ok((obj, handles)) => {
      drop(obj);
      stop.trigger();
      for handle in handles {
        let _ = handle.await;
      }
      Err("boot unexpectedly succeeded".into())
    }
    Err(err) => {
      let msg = err.to_string();
      assert!(
        msg.contains("aborted on stop"),
        "unexpected abort error: {msg}"
      );
      Ok(flags.load(Ordering::SeqCst))
    }
  }
}

async fn run_stage_scenario(
  stage: EcInitStage,
  tag: &str,
) -> Result<(u8, usize, usize), Box<dyn Error>> {
  let fx = Fixture::new(tag, DRIVE_CNT)?;
  let bits = boot_interrupted(&fx, stage).await?;
  assert_eq!(bits, expected_bits(stage));
  let before = snapshot_pool(&fx).await?;
  assert_eq!(count_some(&before.intent), 1);
  assert_eq!(count_some(&before.pecl), 1);
  assert_intent_frame(
    before
      .intent
      .iter()
      .flatten()
      .next()
      .ok_or("missing intent")?,
  )?;
  let layout = decode_snapshot_layout(&before)?;
  assert_eq!(layout.slots.len(), DRIVE_CNT);
  match stage {
    EcInitStage::AfterPecl => {
      assert_eq!(count_some(&before.topo_head), 0);
      assert_eq!(count_some(&before.topo_gen1), 0);
      assert_eq!(count_some(&before.owner), 0);
    }
    EcInitStage::AfterTopo => {
      assert_eq!(count_some(&before.topo_head), 1);
      assert_eq!(count_some(&before.topo_gen1), 1);
      assert_eq!(count_some(&before.topo_gen2), 0);
      assert_eq!(count_some(&before.owner), 0);
    }
    EcInitStage::AfterFirstVolOwner => {
      assert_eq!(count_some(&before.topo_head), 1);
      assert_eq!(count_some(&before.topo_gen1), 1);
      assert_eq!(count_some(&before.owner), 1);
    }
  }
  let topo_pre = count_some(&before.topo_head) == 1;
  let key1 = format!("{tag}/resume-1");
  let data1: &[u8] = b"fd1-10-resume-1";
  boot_rw(&fx, Some((key1.as_str(), data1)), &[(key1.as_str(), data1)]).await?;
  let snap1 = snapshot_pool(&fx).await?;
  assert_completed_identity(&before, &snap1, topo_pre)?;
  let key2 = format!("{tag}/resume-2");
  let data2: &[u8] = b"fd1-10-resume-2";
  boot_rw(
    &fx,
    Some((key2.as_str(), data2)),
    &[(key1.as_str(), data1), (key2.as_str(), data2)],
  )
  .await?;
  let snap2 = snapshot_pool(&fx).await?;
  assert_completed_identity(&before, &snap2, topo_pre)?;
  assert_eq!(snap1, snap2);
  Ok((bits, count_some(&snap2.intent), count_some(&snap2.owner)))
}

fn copy_dir_all(src: &Path, dst: &Path) -> TestRes {
  fs::create_dir_all(dst)?;
  for entry in fs::read_dir(src)? {
    let entry = entry?;
    let ty = entry.file_type()?;
    let target = dst.join(entry.file_name());
    if ty.is_dir() {
      copy_dir_all(&entry.path(), &target)?;
    } else if ty.is_file() {
      fs::copy(entry.path(), &target)?;
    }
  }
  Ok(())
}

fn snapshot_tree(path: &Path, out: &mut TreeSnapshot) {
  let Ok(meta) = fs::symlink_metadata(path) else {
    return;
  };
  if meta.is_dir() {
    out.insert(path.to_path_buf(), None);
    if let Ok(entries) = fs::read_dir(path) {
      for entry in entries.flatten() {
        snapshot_tree(&entry.path(), out);
      }
    }
  } else if meta.is_file() {
    out.insert(
      path.to_path_buf(),
      Some(fs::read(path).expect("snapshot file")),
    );
  }
}

fn tree_snapshot(root: &Path) -> TreeSnapshot {
  let mut out = TreeSnapshot::new();
  snapshot_tree(root, &mut out);
  out
}

fn assert_tree_unchanged(root: &Path, before: &TreeSnapshot, label: &str) {
  let after = tree_snapshot(root);
  assert_eq!(&after, before, "write detected for {label}");
}

async fn reject_unchanged(
  root: &Path,
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  label: &str,
  expect: &str,
) -> TestRes {
  let before = tree_snapshot(root);
  let stop = Shutdown::new();
  let msg = match boot_node_obj(cfg, roles, 0, &stop).await {
    Ok((obj, handles)) => {
      drop(obj);
      stop.trigger();
      for handle in handles {
        let _ = handle.await;
      }
      return Err(format!("{label} unexpectedly booted").into());
    }
    Err(err) => err.to_string(),
  };
  assert!(
    msg.contains(expect),
    "{label}: expected `{expect}` in `{msg}`"
  );
  assert_tree_unchanged(root, &before, label);
  Ok(())
}

fn build_stale_intent(layout: &EcPoolLayout) -> Result<Vec<u8>, Box<dyn Error>> {
  let cluster_id = ihash::hash128(&icode::encode(layout)).to_le_bytes();
  let mut out = Vec::new();
  out.extend_from_slice(b"PEII");
  out.extend_from_slice(&[1_u8, layout.ec_k, layout.ec_m, 0]);
  out.extend_from_slice(&1_u32.to_le_bytes());
  out.extend_from_slice(&1_u64.to_le_bytes());
  out.extend_from_slice(&cluster_id);
  out.extend_from_slice(&icode::encode(&layout.slots));
  let crc = crc32c(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  Ok(out)
}

async fn completed_fixture(tag: &str) -> Result<Fixture, Box<dyn Error>> {
  let fx = Fixture::new(tag, DRIVE_CNT)?;
  let data: &[u8] = b"in-service";
  boot_rw(
    &fx,
    Some(("fd1_10/in-service", data)),
    &[("fd1_10/in-service", data)],
  )
  .await?;
  Ok(fx)
}

#[test]
fn fd1_10_clean_baseline_and_reopen() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    let fx = Fixture::new("baseline", DRIVE_CNT)?;
    let data: &[u8] = b"baseline-data";
    boot_rw(&fx, Some(("fd1_10/base", data)), &[("fd1_10/base", data)]).await?;
    let snap0 = snapshot_pool(&fx).await?;
    assert_eq!(count_some(&snap0.intent), 0, "pool_init must be deleted");
    assert_eq!(count_some(&snap0.pecl), 1);
    assert_eq!(count_some(&snap0.topo_head), 1);
    assert_eq!(count_some(&snap0.topo_gen1), 1);
    assert_eq!(count_some(&snap0.topo_gen2), 0);
    let layout = decode_snapshot_layout(&snap0)?;
    assert_owner_stamps(&snap0, &layout)?;

    boot_rw(&fx, None, &[("fd1_10/base", data)]).await?;
    let snap1 = snapshot_pool(&fx).await?;
    assert_eq!(snap0, snap1);
    assert_eq!(count_some(&snap1.intent), 0, "pool_init must stay deleted");
    assert_owner_stamps(&snap1, &layout)?;
    Ok(())
  }))
}

#[test]
fn fd1_10_interrupt_after_pecl_resumes_deterministically() -> TestRes {
  let (bits, intent_cnt, owner_cnt) = Runtime::new()
    .map_err(to_err)?
    .block_on(Box::pin(run_stage_scenario(EcInitStage::AfterPecl, "pecl")))?;
  assert_eq!(bits, expected_bits(EcInitStage::AfterPecl));
  assert_eq!((intent_cnt, owner_cnt), (0, DRIVE_CNT));
  Ok(())
}

#[test]
fn fd1_10_interrupt_after_topology_resumes_deterministically() -> TestRes {
  let (bits, intent_cnt, owner_cnt) = Runtime::new()
    .map_err(to_err)?
    .block_on(Box::pin(run_stage_scenario(EcInitStage::AfterTopo, "topo")))?;
  assert_eq!(bits, expected_bits(EcInitStage::AfterTopo));
  assert_eq!((intent_cnt, owner_cnt), (0, DRIVE_CNT));
  Ok(())
}

#[test]
fn fd1_10_interrupt_after_first_owner_resumes_deterministically() -> TestRes {
  let (bits, intent_cnt, owner_cnt) =
    Runtime::new()
      .map_err(to_err)?
      .block_on(Box::pin(run_stage_scenario(
        EcInitStage::AfterFirstVolOwner,
        "owner",
      )))?;
  assert_eq!(bits, expected_bits(EcInitStage::AfterFirstVolOwner));
  assert_eq!((intent_cnt, owner_cnt), (0, DRIVE_CNT));
  Ok(())
}

#[test]
fn fd1_10_fail_closed_negative_cases_do_not_write() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    let fx = completed_fixture("neg-missing-owner").await?;
    {
      let drive_root = fx.drive_dir_li[0].join("obj-core-0");
      let disk = DiskObjStore::open_dir(DiskCfg::new(drive_root)).await?;
      disk
        .delete(&ObjKey::parse(OWNER_KEY)?, DeleteCond::any())
        .await?;
    }
    reject_unchanged(
      &fx.root,
      &fx.cfg,
      fx.roles,
      "missing vol_owner",
      "vol_owner",
    )
    .await?;

    let fx = completed_fixture("neg-replace-drive").await?;
    let fresh = fx.root.join("fresh");
    fs::create_dir_all(&fresh)?;
    let mut swap_dirs = fx.drive_dir_li.clone();
    swap_dirs[0] = fresh;
    let swap_cfg = build_ec_cfg(&fx.root, &swap_dirs)?;
    let swap_roles = validate_node_roles(&swap_cfg, CompiledRoleMask::current(), &[])?;
    reject_unchanged(
      &fx.root,
      &swap_cfg,
      swap_roles,
      "fresh replacement drive",
      "cannot mix",
    )
    .await?;
    let dup_clone = fx.root.join("dup-clone");
    copy_dir_all(
      &fx.drive_dir_li[1].join("obj-core-0"),
      &dup_clone.join("obj-core-0"),
    )?;
    let mut dup_dirs = fx.drive_dir_li.clone();
    dup_dirs[0] = dup_clone;
    let dup_cfg = build_ec_cfg(&fx.root, &dup_dirs)?;
    let dup_roles = validate_node_roles(&dup_cfg, CompiledRoleMask::current(), &[])?;
    reject_unchanged(
      &fx.root,
      &dup_cfg,
      dup_roles,
      "duplicate replacement drive",
      "duplicate local volume",
    )
    .await?;
    let fx_snap = snapshot_pool(&fx).await?;
    let primary_idx = fx_snap
      .pecl
      .iter()
      .position(Option::is_some)
      .ok_or("missing pecl")?;
    let swap_idx = (primary_idx + 1) % DRIVE_CNT;
    let foreign = fx.root.join("foreign-formatted");
    fs::create_dir_all(&foreign)?;
    {
      let _ = DiskObjStore::open_dir(DiskCfg::new(foreign.join("obj-core-0"))).await?;
    }
    let mut foreign_dirs = fx.drive_dir_li.clone();
    foreign_dirs[swap_idx] = foreign;
    let foreign_cfg = build_ec_cfg(&fx.root, &foreign_dirs)?;
    let foreign_roles = validate_node_roles(&foreign_cfg, CompiledRoleMask::current(), &[])?;
    reject_unchanged(
      &fx.root,
      &foreign_cfg,
      foreign_roles,
      "formatted foreign replacement drive",
      "volume membership",
    )
    .await?;

    let fx = completed_fixture("neg-layout-gen").await?;
    {
      let drive_root = fx.drive_dir_li[0].join("obj-core-0");
      let disk = DiskObjStore::open_dir(DiskCfg::new(drive_root)).await?;
      let key = ObjKey::parse(OWNER_KEY)?;
      let mut raw = disk.get(&key).await?.data;
      assert_eq!(&raw[4..7], &[1_u8, 3, 1]);
      let next = le_u64(&raw[12..20])?.wrapping_add(1);
      raw[12..20].copy_from_slice(&next.to_le_bytes());
      let body_len = raw.len() - 4;
      let crc = crc32c(&raw[..body_len]);
      raw[body_len..].copy_from_slice(&crc.to_le_bytes());
      disk.put(&key, &raw, PutCond::overwrite()).await?;
    }
    reject_unchanged(
      &fx.root,
      &fx.cfg,
      fx.roles,
      "mixed layout_gen",
      "layout_gen",
    )
    .await?;

    let fx = completed_fixture("neg-stale-intent").await?;
    let before = snapshot_pool(&fx).await?;
    let layout = decode_snapshot_layout(&before)?;
    let primary_idx = before
      .pecl
      .iter()
      .position(Option::is_some)
      .ok_or("missing pecl")?;
    let stale = build_stale_intent(&layout)?;
    {
      let drive_root = fx.drive_dir_li[primary_idx].join("obj-core-0");
      let disk = DiskObjStore::open_dir(DiskCfg::new(drive_root)).await?;
      disk
        .put(&ObjKey::parse(INTENT_KEY)?, &stale, PutCond::overwrite())
        .await?;
    }
    reject_unchanged(
      &fx.root,
      &fx.cfg,
      fx.roles,
      "stale pool_init",
      "stale sys/node/pool_init",
    )
    .await?;
    Ok(())
  }))
}
