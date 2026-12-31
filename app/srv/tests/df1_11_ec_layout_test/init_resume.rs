//! Regression tests for interrupted initial EC pool resume and proof validation (`DF1_11`).

use std::{
  collections::BTreeMap,
  error::Error,
  fs,
  path::{Path, PathBuf},
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
  },
};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_srv::server::{
  node::boot_node_obj,
  node_obj::{
    EcInitHook, EcInitStage, EcPoolLayout, boot_node_obj_with_init_hook, decode_ec_pool_layout,
  },
};
use crc32c_simd::crc32c;
use hio::Runtime;

use super::{Fixture, TestRes, to_err};

type TreeSnapshot = BTreeMap<PathBuf, Option<Vec<u8>>>;

const INIT_INTENT_KEY: &str = "sys/node/pool_init";
const OWNER_KEY: &str = "sys/node/vol_owner";
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";
const TOPO_GEN1_KEY: &str = "sys/pool/topo/g/0000000000000001";
const TOPO_GEN2_KEY: &str = "sys/pool/topo/g/0000000000000002";
const SNAP_KEYS: [&str; 6] = [
  INIT_INTENT_KEY,
  "sys/node/pool_layout",
  OWNER_KEY,
  TOPO_HEAD_KEY,
  TOPO_GEN1_KEY,
  TOPO_GEN2_KEY,
];

fn le_u32(bytes: &[u8]) -> Result<u32, Box<dyn Error>> {
  Ok(u32::from_le_bytes(bytes.try_into().map_err(to_err)?))
}

fn le_u64(bytes: &[u8]) -> Result<u64, Box<dyn Error>> {
  Ok(u64::from_le_bytes(bytes.try_into().map_err(to_err)?))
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

fn key_value(inspected: &anydb_obj_disk::InspectedVolKeys, key: &str) -> Option<Vec<u8>> {
  inspected
    .values
    .get(key)
    .and_then(|value| value.as_ref())
    .cloned()
}

fn count_some(item_li: &[Option<Vec<u8>>]) -> usize {
  item_li.iter().filter(|item| item.is_some()).count()
}

async fn snapshot_pool(fx: &Fixture) -> Result<PoolSnapshot, Box<dyn Error>> {
  let key_li: Vec<ObjKey> = SNAP_KEYS
    .iter()
    .map(|raw| ObjKey::parse(raw))
    .collect::<Result<_, _>>()?;
  let key_ref_li: Vec<&ObjKey> = key_li.iter().collect();
  let mut snap = PoolSnapshot {
    uuid_li: Vec::with_capacity(fx.drive_dirs.len()),
    intent: Vec::with_capacity(fx.drive_dirs.len()),
    pecl: Vec::with_capacity(fx.drive_dirs.len()),
    owner: Vec::with_capacity(fx.drive_dirs.len()),
    topo_head: Vec::with_capacity(fx.drive_dirs.len()),
    topo_gen1: Vec::with_capacity(fx.drive_dirs.len()),
    topo_gen2: Vec::with_capacity(fx.drive_dirs.len()),
  };
  for drive_dir in &fx.drive_dirs {
    let inspected = DiskObjStore::inspect_dir_keys_readonly(
      &DiskCfg::new(drive_dir.join("obj-core-0")),
      &key_ref_li,
    )
    .await?
    .ok_or("missing initialized drive directory")?;
    snap.uuid_li.push(inspected.vol_uuid);
    snap.intent.push(key_value(&inspected, INIT_INTENT_KEY));
    snap
      .pecl
      .push(key_value(&inspected, "sys/node/pool_layout"));
    snap.owner.push(key_value(&inspected, OWNER_KEY));
    snap.topo_head.push(key_value(&inspected, TOPO_HEAD_KEY));
    snap.topo_gen1.push(key_value(&inspected, TOPO_GEN1_KEY));
    snap.topo_gen2.push(key_value(&inspected, TOPO_GEN2_KEY));
  }
  Ok(snap)
}

fn snapshot_layout(snap: &PoolSnapshot) -> Result<EcPoolLayout, Box<dyn Error>> {
  let raw = snap
    .pecl
    .iter()
    .flatten()
    .next()
    .ok_or("missing sys/node/pool_layout")?;
  let layout = decode_ec_pool_layout(raw)?;
  assert_eq!((layout.ec_k, layout.ec_m), (3, 1));
  assert_eq!(layout.slots.len(), 16);
  Ok(layout)
}

fn assert_owner_stamps(snap: &PoolSnapshot, layout: &EcPoolLayout) -> TestRes {
  let cluster_id = ihash::hash128(&icode::encode(layout)).to_le_bytes();
  assert_eq!(snap.owner.len(), 16);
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
  assert_eq!(count_some(&after.owner), 16);
  assert_eq!(count_some(&after.topo_head), 1);
  assert_eq!(count_some(&after.topo_gen1), 1);
  assert_eq!(
    count_some(&after.topo_gen2),
    0,
    "topology published more than once"
  );
  let before_layout = snapshot_layout(before)?;
  let after_layout = snapshot_layout(after)?;
  assert_eq!(before_layout.slots, after_layout.slots);
  assert_owner_stamps(after, &after_layout)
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

async fn boot_pool_rw(fx: &Fixture, puts: &[(&str, &[u8])], checks: &[(&str, &[u8])]) -> TestRes {
  let stop = Shutdown::new();
  let (obj_opt, handles) = boot_node_obj(&fx.cfg, fx.roles, 0, &stop).await?;
  let obj = obj_opt.ok_or("missing NodeObjStore")?;
  for &(raw_key, data) in puts {
    let key = ObjKey::parse(raw_key)?;
    obj.put(&key, data, PutCond::if_absent()).await?;
  }
  for &(raw_key, expected) in checks {
    let key = ObjKey::parse(raw_key)?;
    assert_eq!(
      obj.get(&key).await?.data.as_slice(),
      expected,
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

async fn assert_stage_resume(stage: EcInitStage, tag: &str) -> TestRes {
  let fx = Fixture::new(tag)?;
  let bits = boot_interrupted(&fx, stage).await?;
  assert_eq!(bits, expected_bits(stage));
  let before = snapshot_pool(&fx).await?;
  assert_eq!(count_some(&before.intent), 1);
  assert_eq!(count_some(&before.pecl), 1);
  let layout = snapshot_layout(&before)?;
  assert_eq!(layout.slots, before.uuid_li);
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
  let data1: &[u8] = b"df1-11-resume-1";
  boot_pool_rw(&fx, &[(key1.as_str(), data1)], &[(key1.as_str(), data1)]).await?;
  let snap1 = snapshot_pool(&fx).await?;
  assert_completed_identity(&before, &snap1, topo_pre)?;
  let key2 = format!("{tag}/resume-2");
  let data2: &[u8] = b"df1-11-resume-2";
  boot_pool_rw(
    &fx,
    &[(key2.as_str(), data2)],
    &[(key1.as_str(), data1), (key2.as_str(), data2)],
  )
  .await?;
  let snap2 = snapshot_pool(&fx).await?;
  assert_completed_identity(&before, &snap2, topo_pre)?;
  assert_eq!(snap1, snap2);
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
  } else if meta.is_file()
    && let Ok(data) = fs::read(path)
  {
    out.insert(path.to_path_buf(), Some(data));
  }
}

fn tree_snapshot(root: &Path) -> TreeSnapshot {
  let mut out = TreeSnapshot::new();
  snapshot_tree(root, &mut out);
  out
}

async fn reject_unchanged(fx: &Fixture, label: &str, want: &str) -> TestRes {
  let before = tree_snapshot(&fx.dir);
  let stop = Shutdown::new();
  let msg = match boot_node_obj(&fx.cfg, fx.roles, 0, &stop).await {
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
  assert!(msg.contains(want), "{label}: expected `{want}` in `{msg}`");
  let after = tree_snapshot(&fx.dir);
  assert_eq!(&after, &before, "write detected for {label}");
  Ok(())
}

fn build_intent_frame(ec_k: u8, ec_m: u8, layout_gen: u64, slots: &[[u8; 16]]) -> Vec<u8> {
  let slots_vec = slots.to_vec();
  let layout = EcPoolLayout {
    ec_k,
    ec_m,
    slots: slots_vec.clone(),
  };
  let cluster_id = ihash::hash128(&icode::encode(&layout)).to_le_bytes();
  let mut out = Vec::new();
  out.extend_from_slice(b"PEII");
  out.extend_from_slice(&[1_u8, ec_k, ec_m, 0]);
  out.extend_from_slice(&1_u32.to_le_bytes());
  out.extend_from_slice(&layout_gen.to_le_bytes());
  out.extend_from_slice(&cluster_id);
  out.extend_from_slice(&icode::encode(&slots_vec));
  let crc = crc32c(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  out
}

async fn overwrite_drive_key(drive_dir: &Path, raw_key: &str, data: &[u8]) -> TestRes {
  let disk = DiskObjStore::open(DiskCfg::new(drive_dir.join("obj-core-0"))).await?;
  let key = ObjKey::parse(raw_key)?;
  disk.put(&key, data, PutCond::overwrite()).await?;
  Ok(())
}

#[test]
fn df1_11_interrupted_initial_ec_pool_resumes_after_pecl_topo_and_owner() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    assert_stage_resume(EcInitStage::AfterPecl, "resume-pecl").await?;
    assert_stage_resume(EcInitStage::AfterTopo, "resume-topo").await?;
    assert_stage_resume(EcInitStage::AfterFirstVolOwner, "resume-owner").await?;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn df1_11_interrupted_resume_rejects_corrupt_or_conflicting_proof() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    let fx = Fixture::new("neg-corrupt-intent")?;
    let bits = boot_interrupted(&fx, EcInitStage::AfterPecl).await?;
    assert_eq!(bits, expected_bits(EcInitStage::AfterPecl));
    let snap = snapshot_pool(&fx).await?;
    let intent_idx = snap
      .intent
      .iter()
      .position(Option::is_some)
      .ok_or("missing init intent")?;
    let mut raw = snap.intent[intent_idx]
      .clone()
      .ok_or("missing init intent bytes")?;
    let mid = raw.len() / 2;
    raw[mid] ^= 0x01;
    overwrite_drive_key(&fx.drive_dirs[intent_idx], INIT_INTENT_KEY, &raw).await?;
    reject_unchanged(&fx, "corrupt init intent", "corrupt sys/node/pool_init").await?;
    drop(fx);

    let fx = Fixture::new("neg-intent-slots")?;
    let _ = boot_interrupted(&fx, EcInitStage::AfterPecl).await?;
    let snap = snapshot_pool(&fx).await?;
    let layout = snapshot_layout(&snap)?;
    let mut slots = layout.slots.clone();
    slots[0] = [0xAB; 16];
    let bad = build_intent_frame(3, 1, 1, &slots);
    let intent_idx = snap
      .intent
      .iter()
      .position(Option::is_some)
      .ok_or("missing init intent")?;
    overwrite_drive_key(&fx.drive_dirs[intent_idx], INIT_INTENT_KEY, &bad).await?;
    reject_unchanged(&fx, "intent slot mismatch", "slot membership changed").await?;
    drop(fx);

    let fx = Fixture::new("neg-intent-gen")?;
    let _ = boot_interrupted(&fx, EcInitStage::AfterFirstVolOwner).await?;
    let snap = snapshot_pool(&fx).await?;
    let owner_idx = snap
      .owner
      .iter()
      .position(Option::is_some)
      .ok_or("missing vol_owner")?;
    let disk =
      DiskObjStore::open(DiskCfg::new(fx.drive_dirs[owner_idx].join("obj-core-0"))).await?;
    let owner_key = ObjKey::parse(OWNER_KEY)?;
    let mut raw = disk.get(&owner_key).await?.data;
    raw[12..20].copy_from_slice(&2_u64.to_le_bytes());
    let body_len = raw.len() - 4;
    let crc = crc32c(&raw[..body_len]);
    raw[body_len..].copy_from_slice(&crc.to_le_bytes());
    disk.put(&owner_key, &raw, PutCond::overwrite()).await?;
    drop(disk);
    reject_unchanged(
      &fx,
      "mixed owner generation",
      "vol_owner differs from init intent",
    )
    .await?;
    drop(fx);

    let fx = Fixture::new("neg-missing-owner")?;
    boot_pool_rw(
      &fx,
      &[("df1_11/in-service", b"in-service")],
      &[("df1_11/in-service", b"in-service")],
    )
    .await?;
    {
      let disk = DiskObjStore::open(DiskCfg::new(fx.drive_dirs[0].join("obj-core-0"))).await?;
      disk
        .delete(&ObjKey::parse(OWNER_KEY)?, DeleteCond::any())
        .await?;
    }
    reject_unchanged(&fx, "missing vol_owner", "missing sys/node/vol_owner").await?;
    drop(fx);

    let fx = Fixture::new("neg-stale-intent")?;
    boot_pool_rw(
      &fx,
      &[("df1_11/stale", b"stale")],
      &[("df1_11/stale", b"stale")],
    )
    .await?;
    let snap = snapshot_pool(&fx).await?;
    let layout = snapshot_layout(&snap)?;
    let stale = build_intent_frame(3, 1, 1, &layout.slots);
    let layout_idx = snap
      .pecl
      .iter()
      .position(Option::is_some)
      .ok_or("missing layout")?;
    overwrite_drive_key(&fx.drive_dirs[layout_idx], INIT_INTENT_KEY, &stale).await?;
    reject_unchanged(&fx, "stale init intent", "stale sys/node/pool_init").await?;
    drop(fx);

    let fx = Fixture::new("neg-owner-without-topo")?;
    boot_pool_rw(
      &fx,
      &[("df1_11/no-topo", b"no-topo")],
      &[("df1_11/no-topo", b"no-topo")],
    )
    .await?;
    let snap = snapshot_pool(&fx).await?;
    let layout = snapshot_layout(&snap)?;
    let intent = build_intent_frame(3, 1, 1, &layout.slots);
    let layout_idx = snap
      .pecl
      .iter()
      .position(Option::is_some)
      .ok_or("missing layout")?;
    {
      let disk =
        DiskObjStore::open(DiskCfg::new(fx.drive_dirs[layout_idx].join("obj-core-0"))).await?;
      disk
        .delete(&ObjKey::parse(TOPO_HEAD_KEY)?, DeleteCond::any())
        .await?;
      disk
        .put(
          &ObjKey::parse(INIT_INTENT_KEY)?,
          &intent,
          PutCond::overwrite(),
        )
        .await?;
    }
    reject_unchanged(
      &fx,
      "owner stamps without topology",
      "vol_owner exists without topology during pool_init resume",
    )
    .await?;
    drop(fx);

    Ok::<(), Box<dyn Error>>(())
  }))
}
