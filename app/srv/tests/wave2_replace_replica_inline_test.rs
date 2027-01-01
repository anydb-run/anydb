//! Wave 2 regression tests: `replace_replica` Phase 1/2 migration integrity for
//! inline `<= 4 KiB` metadata slots (`read.guard`, 4 KiB boundary) and `> 4 KiB` external blobs.

#![cfg(feature = "role-obj")]

use core::error::Error as CoreError;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_wal_rep::{INLINE_META_MAX, ReplicaNode, ReplicaProbe, WalRepStore, probe_replica};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::NvmeDeviceCfg,
  server::{
    node_obj::{EcPoolLayout, PoolControlPlane, decode_ec_pool_layout},
    obj_adapter::LocalDiskObj,
  },
};
use clap_args::clap::Command;
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame};
use hio::Runtime;
use ihash::hash128;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";
const VOL_OWNER_KEY: &str = "sys/node/vol_owner";
const EC_LAYOUT_MAGIC: [u8; 4] = *b"PECL";
const VOL_OWNER_MAGIC: [u8; 4] = *b"PEVO";
const VOL_OWNER_LEN: usize = 56;
const EC_POOL_ID: u32 = 1;

struct CleanTempDir(PathBuf);

impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_dir(tag: &str) -> TestResult<CleanTempDir> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-w2-rep-inline-{tag}-{}-{nanos}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(CleanTempDir(dir))
}

fn parse_key(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn encode_pecl(layout: &EcPoolLayout) -> TestResult<Vec<u8>> {
  let payload = icode::encode(&layout.slots);
  let mut out = Vec::with_capacity(8 + payload.len() + TAG_TRAILER_LEN);
  out.extend_from_slice(&EC_LAYOUT_MAGIC);
  out.extend_from_slice(&[1, layout.ec_k, layout.ec_m, 0]);
  out.extend_from_slice(&payload);
  out.resize(out.len() + TAG_TRAILER_LEN, 0);
  if !seal_tagged_frame(&mut out) {
    return Err("seal PECL frame failed".into());
  }
  Ok(out)
}

fn encode_pevo(layout: &EcPoolLayout, layout_gen: u64, vol_uuid: [u8; 16]) -> TestResult<Vec<u8>> {
  let cluster_id = hash128(&icode::encode(layout)).to_le_bytes();
  let mut out = Vec::with_capacity(VOL_OWNER_LEN);
  out.extend_from_slice(&VOL_OWNER_MAGIC);
  out.extend_from_slice(&[1, layout.ec_k, layout.ec_m, 0]);
  out.extend_from_slice(&EC_POOL_ID.to_le_bytes());
  out.extend_from_slice(&layout_gen.to_le_bytes());
  out.extend_from_slice(&cluster_id);
  out.extend_from_slice(&vol_uuid);
  out.resize(VOL_OWNER_LEN, 0);
  if !seal_tagged_frame(&mut out) {
    return Err("seal PEVO frame failed".into());
  }
  Ok(out)
}

fn make_cfg(dir: &Path, drives: &[PathBuf]) -> TestResult<DaemonCfg> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-enabled",
    "false",
  ])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.node.nvme_li = drives
    .iter()
    .map(|path| NvmeDeviceCfg {
      path: path.clone(),
      io_budget_cost: 1024,
      ec_k: 2,
      ec_m: 1,
    })
    .collect();
  Ok(cfg)
}

#[test]
fn wave2_replace_replica_preserves_inline_small_meta_and_external_blobs() -> TestResult {
  let root = temp_dir("inline-sync")?;
  let d0 = root.0.join("d0");
  let d1 = root.0.join("d1");
  let d2 = root.0.join("d2");
  let d3 = root.0.join("d3");
  for p in [&d0, &d1, &d2, &d3] {
    fs::create_dir_all(p)?;
  }

  let read_guard_payload = vec![0x5A_u8; 56];
  let inline_4k_payload: Vec<u8> = (0..INLINE_META_MAX)
    .map(|i| ((i * 17 + 3) & 0xff) as u8)
    .collect();
  let ext_large_payload: Vec<u8> = (0..(INLINE_META_MAX + 1))
    .map(|i| ((i * 29 + 11) & 0xff) as u8)
    .collect();

  let (u0, u1, u2, u3) = Runtime::new()?.block_on(Box::pin(async {
    let s0 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?);
    let s1 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?);
    let s2 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d2.as_path())).await?);
    let s3 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?);
    let (u0, u1, u2, u3) = (s0.vol_uuid(), s1.vol_uuid(), s2.vol_uuid(), s3.vol_uuid());

    let old_layout = EcPoolLayout {
      ec_k: 2,
      ec_m: 1,
      slots: vec![u0, u1, u2],
    };
    let old_pecl = encode_pecl(&old_layout)?;
    let wal = WalRepStore::with_writer_id(
      vec![
        ReplicaNode::new("d0", s0.clone()),
        ReplicaNode::new("d1", s1.clone()),
        ReplicaNode::new("d2", s2.clone()),
      ],
      17,
    )?;
    wal
      .put(
        &parse_key(POOL_LAYOUT_KEY)?,
        &old_pecl,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    wal.sync_committed_all(&parse_key(POOL_LAYOUT_KEY)?).await?;
    for disk in [&s0, &s1, &s2] {
      let pevo = encode_pevo(&old_layout, 1, disk.vol_uuid())?;
      disk
        .put(
          &parse_key(VOL_OWNER_KEY)?,
          &pevo,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
    }

    // Write inline (56B read.guard, 4096B boundary) and external (>4 KiB) keys while d2 is offline.
    assert!(wal.set_online("d2", false));
    wal
      .put(
        &parse_key("meta/read.guard")?,
        &read_guard_payload,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    wal
      .put(
        &parse_key("meta/inline_4k")?,
        &inline_4k_payload,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    wal
      .put(
        &parse_key("meta/ext_large")?,
        &ext_large_payload,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;

    let s0_blobs = s0.list_page(&ListPageReq::prefix("d/", 64)).await?;
    assert!(
      !s0_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/read.guard")
          || item.key.as_str().ends_with("/meta/inline_4k")),
      "inline keys must not create d/ blobs on surviving replicas"
    );
    Ok::<_, Box<dyn CoreError>>((u0, u1, u2, u3))
  }))?;

  let cfg = make_cfg(&root.0, &[d0.clone(), d1.clone()])?;
  let summary = PoolControlPlane::replace_meta_replica_offline(&cfg, u2, &d3)?;
  assert!(summary.contains("slot=2"));
  assert!(summary.contains("blobs_synced=1"));

  let new_layout = EcPoolLayout {
    ec_k: 2,
    ec_m: 1,
    slots: vec![u0, u1, u3],
  };

  Runtime::new()?.block_on(Box::pin(async {
    let s0 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?);
    let s1 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?);
    let s3 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?);

    // Replacement drive d3 holds full committed inline payloads without creating d/ blobs for them.
    assert!(matches!(
      probe_replica(&s3, &parse_key("meta/read.guard")?).await?,
      ReplicaProbe::Committed { data, .. } if data == read_guard_payload
    ));
    assert!(matches!(
      probe_replica(&s3, &parse_key("meta/inline_4k")?).await?,
      ReplicaProbe::Committed { data, .. } if data == inline_4k_payload
    ));
    assert!(matches!(
      probe_replica(&s3, &parse_key("meta/ext_large")?).await?,
      ReplicaProbe::Committed { data, .. } if data == ext_large_payload
    ));
    let d3_blobs = s3.list_page(&ListPageReq::prefix("d/", 64)).await?;
    assert!(
      d3_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/ext_large")),
      "replacement drive must copy external >4 KiB d/ blob"
    );
    assert!(
      !d3_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/read.guard")
          || item.key.as_str().ends_with("/meta/inline_4k")),
      "replacement drive must not create d/ blobs for inline slots"
    );

    let wal = WalRepStore::with_writer_id(
      vec![
        ReplicaNode::new("d0", s0),
        ReplicaNode::new("d1", s1),
        ReplicaNode::new("d3", s3),
      ],
      21,
    )?;
    assert_eq!(
      wal.get(&parse_key("meta/read.guard")?).await?.data,
      read_guard_payload
    );
    assert_eq!(
      wal.get(&parse_key("meta/inline_4k")?).await?.data,
      inline_4k_payload
    );
    assert_eq!(
      wal.get(&parse_key("meta/ext_large")?).await?.data,
      ext_large_payload
    );
    let layout_obj = wal.get(&parse_key(POOL_LAYOUT_KEY)?).await?;
    assert_eq!(decode_ec_pool_layout(&layout_obj.data)?, new_layout);
    Ok::<_, Box<dyn CoreError>>(())
  }))
}
