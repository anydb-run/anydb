#![cfg(feature = "role-obj")]
//! Regression tests for `DF1_11`:
//! - Compact 8-byte header + `icode` `[u8; 16]` + trailing CRC32C encoding for `sys/node/pool_layout`
//!   (`<= 272` bytes for 16 slots vs legacy ~660B JSON).
//! - Rejection of any 1-bit flip across header, `icode` body, and CRC trailer, plus legacy JSON.

use core::fmt::Debug;
use std::{
  cell::Cell,
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::node::boot_node_obj,
};
use clap_args::clap::Command;
use hio::Runtime;

type TestRes = Result<(), Box<dyn Error>>;

thread_local! {
  static DF1_11_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = DF1_11_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-df1-11-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn build_16_drive_ec_cfg(dir: &Path, drive_dirs: &[PathBuf]) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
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

#[test]
fn df1_11_16_slot_layout_compact_binary_size_and_corruption_rejection() -> TestRes {
  let dir = unique_dir("16slots")?;
  let mut drive_dirs = Vec::with_capacity(16);
  for idx in 0..16_usize {
    let d = dir.join(format!("d{idx}"));
    fs::create_dir_all(&d)?;
    drive_dirs.push(d);
  }
  let cfg = build_16_drive_ec_cfg(&dir, &drive_dirs)?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("missing NodeObjStore")?;
    let key = ObjKey::parse("df1_11/roundtrip")?;
    obj
      .put(&key, b"df1-11-ec-data", PutCond::overwrite())
      .await?;
    assert_eq!(obj.get(&key).await?.data, b"df1-11-ec-data");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }

    // Reopen cleanly to verify binary layout restores all 16 slots and data.
    let stop2 = Shutdown::new();
    let (obj_opt2, handles2) = boot_node_obj(&cfg, roles, 0, &stop2).await?;
    let obj2 = obj_opt2.ok_or("missing NodeObjStore on reopen")?;
    assert_eq!(obj2.get(&key).await?.data, b"df1-11-ec-data");
    stop2.trigger();
    for h in handles2 {
      let _ = h.await;
    }

    // Inspect raw `sys/node/pool_layout` persisted on primary drive.
    let lk = ObjKey::parse("sys/node/pool_layout")?;
    let primary_dir = drive_dirs[0].join("obj-core-0");
    let raw = {
      let disk = DiskObjStore::open(DiskCfg::new(primary_dir.clone())).await?;
      disk.get(&lk).await?.data
    };
    assert!(
      raw.len() <= 272,
      "16-slot compact binary layout must be <= 272 bytes, got {}",
      raw.len()
    );
    assert_eq!(&raw[..4], b"PECL");
    assert_eq!(raw[4], 1);
    assert_eq!(raw[5], 3);
    assert_eq!(raw[6], 1);
    assert_eq!(raw[7], 0);

    // Every 1-bit flip across magic, header metadata, icode payload, and CRC trailer must be rejected.
    let sample_offsets = [0, 4, 5, 7, 8, raw.len() / 2, raw.len() - 1];
    for offset in sample_offsets {
      let mut flipped = raw.clone();
      flipped[offset] ^= 0x01;
      {
        let disk = DiskObjStore::open(DiskCfg::new(primary_dir.clone())).await?;
        disk.put(&lk, &flipped, PutCond::overwrite()).await?;
      }
      assert!(
        boot_node_obj(&cfg, roles, 0, &Shutdown::new())
          .await
          .is_err(),
        "1-bit flip at offset {offset} must be rejected"
      );
    }

    // Legacy JSON layout payload without PECL magic must be rejected cleanly.
    let legacy_json = br#"{"ec_k":3,"ec_m":1,"slots":["vol#00000000000000000000000000000001"]}"#;
    {
      let disk = DiskObjStore::open(DiskCfg::new(primary_dir)).await?;
      disk.put(&lk, legacy_json, PutCond::overwrite()).await?;
    }
    assert!(
      boot_node_obj(&cfg, roles, 0, &Shutdown::new())
        .await
        .is_err(),
      "legacy JSON layout without PECL magic must be rejected"
    );
    Ok::<(), Box<dyn Error>>(())
  })?;

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
