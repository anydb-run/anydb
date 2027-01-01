//! `LR2_39` W2 tests: offline two-phase idempotent metadata replica disk replacement,
//! `PECL` v1 + `PEVO` v1 convergence, Phase 1/2 crash re-entrancy, and 3/3 reopen verification.

#![cfg(feature = "role-obj")]

use core::{error::Error as CoreError, slice::from_ref, str::from_utf8, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::encode_hex;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_wal_rep::{
  INLINE_META_MAX, ReplicaNode, ReplicaProbe, WalRepStore, WriteVer, probe_replica,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
  StreamClass,
};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd, parse_replace_meta_replica},
  role::NvmeDeviceCfg,
  server::{
    node_obj::{EcPoolLayout, PoolControlPlane, decode_ec_pool_layout},
    obj_adapter::LocalDiskObj,
  },
};
use byte_b64::B64_ORD;
use clap_args::clap::Command;
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use hio::{Runtime, time::sleep};
use ihash::{hash64, hash128};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";
const MPOOL_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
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
  let dir = env::temp_dir().join(format!("anydb-lr2-39-w2-{tag}-{}-{nanos}", process::id()));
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

fn cluster_id_of(layout: &EcPoolLayout) -> [u8; 16] {
  hash128(&icode::encode(layout)).to_le_bytes()
}

fn encode_pevo(layout: &EcPoolLayout, layout_gen: u64, vol_uuid: [u8; 16]) -> TestResult<Vec<u8>> {
  let mut out = Vec::with_capacity(VOL_OWNER_LEN);
  out.extend_from_slice(&VOL_OWNER_MAGIC);
  out.extend_from_slice(&[1, layout.ec_k, layout.ec_m, 0]);
  out.extend_from_slice(&EC_POOL_ID.to_le_bytes());
  out.extend_from_slice(&layout_gen.to_le_bytes());
  out.extend_from_slice(&cluster_id_of(layout));
  out.extend_from_slice(&vol_uuid);
  out.resize(VOL_OWNER_LEN, 0);
  if !seal_tagged_frame(&mut out) {
    return Err("seal PEVO frame failed".into());
  }
  Ok(out)
}

fn decode_pevo_fields(raw: &[u8]) -> TestResult<(u32, u64, [u8; 16], [u8; 16])> {
  if raw.len() != VOL_OWNER_LEN || raw[..4] != VOL_OWNER_MAGIC || raw[4] != 1 || raw[7] != 0 {
    return Err("invalid PEVO header".into());
  }
  let body = verify_tagged_frame(raw).ok_or("PEVO crc32c mismatch")?;
  let pool_id = u32::from_le_bytes(body[8..12].try_into()?);
  let layout_gen = u64::from_le_bytes(body[12..20].try_into()?);
  let cluster_id: [u8; 16] = body[20..36].try_into()?;
  let vol_uuid: [u8; 16] = body[36..52].try_into()?;
  Ok((pool_id, layout_gen, cluster_id, vol_uuid))
}

fn push_ord_u64(v: u64, dst: &mut [u8; 36], pos: &mut usize) {
  if v <= 240 {
    dst[*pos] = v as u8;
    *pos += 1;
  } else if v <= 2288 {
    let d = v - 241;
    dst[*pos] = 241 + (d >> 8) as u8;
    dst[*pos + 1] = (d & 0xFF) as u8;
    *pos += 2;
  } else if v <= 67_824 {
    let d = v - 2289;
    dst[*pos] = 249;
    dst[*pos + 1] = (d >> 8) as u8;
    dst[*pos + 2] = (d & 0xFF) as u8;
    *pos += 3;
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    dst[*pos] = 247 + len as u8;
    let be = v.to_be_bytes();
    dst[*pos + 1..*pos + 1 + len].copy_from_slice(&be[8 - len..]);
    *pos += 1 + len;
  }
}

fn blob_key_for(logical: &str, ver: WriteVer) -> TestResult<ObjKey> {
  let mut raw = [0_u8; 36];
  let mut pos = 0_usize;
  push_ord_u64(ver.epoch.0, &mut raw, &mut pos);
  push_ord_u64(ver.seq, &mut raw, &mut pos);
  push_ord_u64(ver.writer_id, &mut raw, &mut pos);
  push_ord_u64(ver.attempt_seq, &mut raw, &mut pos);

  let mut enc = [0_u8; 48];
  let (mut oi, mut ri) = (0_usize, 0_usize);
  while ri + 3 <= pos {
    let (b0, b1, b2) = (raw[ri], raw[ri + 1], raw[ri + 2]);
    enc[oi] = B64_ORD[usize::from(b0 >> 2)];
    enc[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    enc[oi + 2] = B64_ORD[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))];
    enc[oi + 3] = B64_ORD[usize::from(b2 & 0x3F)];
    ri += 3;
    oi += 4;
  }
  match pos - ri {
    1 => {
      let b0 = raw[ri];
      enc[oi] = B64_ORD[usize::from(b0 >> 2)];
      enc[oi + 1] = B64_ORD[usize::from((b0 & 0x03) << 4)];
      oi += 2;
    }
    2 => {
      let (b0, b1) = (raw[ri], raw[ri + 1]);
      enc[oi] = B64_ORD[usize::from(b0 >> 2)];
      enc[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
      enc[oi + 2] = B64_ORD[usize::from((b1 & 0x0F) << 2)];
      oi += 3;
    }
    _ => {}
  }
  let tok = from_utf8(&enc[..oi])?;
  parse_key(&format!("d/{tok}/{logical}"))
}

fn encode_committed_slot(ver: WriteVer, data: &[u8]) -> [u8; 54] {
  let csum = Checksum::compute(ChecksumAlg::default(), data);
  let etag = hash64(data) ^ ver.seq;
  let flags = (CodecKind::Raw.tag() & 0x03)
    | ((StreamClass::Fresh.tag() & 0x03) << 2)
    | ((csum.alg.tag() & 0x03) << 6);
  let mut buf = [0_u8; 54];
  buf[0] = 1; // FLAG_COMMITTED
  buf[1..9].copy_from_slice(&ver.epoch.0.to_le_bytes());
  buf[9..17].copy_from_slice(&ver.seq.to_le_bytes());
  buf[17..25].copy_from_slice(&ver.writer_id.to_le_bytes());
  buf[25..33].copy_from_slice(&ver.attempt_seq.to_le_bytes());
  buf[33..41].copy_from_slice(&(data.len() as u64).to_le_bytes());
  buf[41..49].copy_from_slice(&etag.to_le_bytes());
  buf[49..53].copy_from_slice(&csum.value.to_le_bytes());
  buf[53] = flags;
  buf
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

async fn write_layout_and_pevo(
  store: &DiskObjStore,
  layout: &EcPoolLayout,
  ver: WriteVer,
  layout_gen: u64,
) -> TestResult {
  let pecl = encode_pecl(layout)?;
  let bkey = blob_key_for(POOL_LAYOUT_KEY, ver)?;
  let mkey = parse_key(MPOOL_LAYOUT_KEY)?;
  let pkey = parse_key(VOL_OWNER_KEY)?;
  store
    .put(
      &bkey,
      &pecl,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  let slot = encode_committed_slot(ver, &pecl);
  store
    .put(
      &mkey,
      &slot,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  let pevo = encode_pevo(layout, layout_gen, store.vol_uuid())?;
  store
    .put(
      &pkey,
      &pevo,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  Ok(())
}

async fn verify_drive_layout_and_pevo(
  path: &Path,
  expected_layout: &EcPoolLayout,
  expected_gen: u64,
) -> TestResult<WriteVer> {
  let disk = DiskObjStore::open_dir(DiskCfg::new(path)).await?;
  let uuid = disk.vol_uuid();
  let lkey = parse_key(POOL_LAYOUT_KEY)?;
  let ver = match probe_replica(&disk, &lkey).await? {
    ReplicaProbe::Committed { ver, data } => {
      let decoded = decode_ec_pool_layout(&data)?;
      assert_eq!(decoded, *expected_layout);
      ver
    }
    other => return Err(format!("expected committed PECL, got {other:?}").into()),
  };
  let pkey = parse_key(VOL_OWNER_KEY)?;
  let pevo = disk.get(&pkey).await?;
  let (pool_id, layout_gen, cid, pevo_uuid) = decode_pevo_fields(&pevo.data)?;
  assert_eq!(pool_id, EC_POOL_ID);
  assert_eq!(layout_gen, expected_gen);
  assert_eq!(cid, cluster_id_of(expected_layout));
  assert_eq!(pevo_uuid, uuid);
  Ok(ver)
}

#[test]
fn cli_flags_validate_replace_meta_replica_arguments() -> TestResult {
  let empty = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  assert_eq!(parse_replace_meta_replica(&empty)?, None);

  assert!(
    configure_cmd(Command::new("anydbd"))
      .try_get_matches_from([
        "anydbd",
        "--replace-meta-replica",
        "--old-uuid",
        "00112233445566778899aabbccddeeff",
        "--new-drive",
        "/tmp/new",
      ])
      .is_err()
  );

  let zero_uuid = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--replace-meta-replica",
    "--old-uuid",
    "00000000000000000000000000000000",
    "--new-drive",
    "/tmp/new",
    "--confirm-replace-replica",
  ])?;
  assert!(parse_replace_meta_replica(&zero_uuid).is_err());

  let valid = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--replace-meta-replica",
    "--old-uuid",
    "00112233445566778899aabbccddeeff",
    "--new-drive",
    "/tmp/new",
    "--confirm-replace-replica",
  ])?;
  let parsed = parse_replace_meta_replica(&valid)?.ok_or("expected parsed request")?;
  assert_eq!(
    encode_hex(&parsed.old_uuid),
    "00112233445566778899aabbccddeeff"
  );
  assert_eq!(parsed.new_drive, PathBuf::from("/tmp/new"));
  Ok(())
}

#[test]
fn replace_meta_replica_two_phase_idempotent_and_3of3_reopen() -> TestResult {
  let root = temp_dir("replace")?;
  let d0 = root.0.join("d0");
  let d1 = root.0.join("d1");
  let d2 = root.0.join("d2");
  let d3 = root.0.join("d3");
  let d4 = root.0.join("d4");
  for p in [&d0, &d1, &d2, &d3, &d4] {
    fs::create_dir_all(p)?;
  }

  let (u0, u1, u2, u3, u4) = Runtime::new()?.block_on(Box::pin(async {
    let s0 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?);
    let s1 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?);
    let s2 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d2.as_path())).await?);
    let s3 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?);
    let s4 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d4.as_path())).await?);
    let (u0, u1, u2, u3, u4) = (
      s0.vol_uuid(),
      s1.vol_uuid(),
      s2.vol_uuid(),
      s3.vol_uuid(),
      s4.vol_uuid(),
    );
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
      7,
    )?;
    let layout_key = parse_key(POOL_LAYOUT_KEY)?;
    wal
      .put(
        &layout_key,
        &old_pecl,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    // Ensure all 3 replicas commit `m/sys/node/pool_layout` before dropping d2 offline.
    let mut all_committed = false;
    for _ in 0..200 {
      let _ = wal.get(&layout_key).await?;
      let mut committed_cnt = 0_usize;
      for disk in [&s0, &s1, &s2] {
        if matches!(
          probe_replica(disk, &layout_key).await?,
          ReplicaProbe::Committed { .. }
        ) {
          committed_cnt += 1;
        }
      }
      if committed_cnt == 3 {
        all_committed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      all_committed,
      "all 3 replicas must commit PECL before dropping d2 offline"
    );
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
    wal
      .put(
        &parse_key("meta/init_a")?,
        b"v1-initial",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    wal
      .put(
        &parse_key("meta/to_delete")?,
        b"ephemeral",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;

    let read_guard_payload = vec![0x5A_u8; 56];
    let inline_4k_payload: Vec<u8> = (0..INLINE_META_MAX)
      .map(|i| ((i * 17 + 3) & 0xff) as u8)
      .collect();
    let ext_large_payload: Vec<u8> = (0..(INLINE_META_MAX + 1))
      .map(|i| ((i * 29 + 11) & 0xff) as u8)
      .collect();

    // Drop d2 offline and continue metadata writes on 2/3 surviving quorum.
    assert!(wal.set_online("d2", false));
    wal
      .put(
        &parse_key("meta/init_a")?,
        b"v2-degraded-update",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    wal
      .put(
        &parse_key("meta/deg_1")?,
        b"degraded-payload-1",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    wal
      .put(
        &parse_key("meta/deg_2")?,
        b"degraded-payload-2",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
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
    assert!(
      wal
        .delete(&parse_key("meta/to_delete")?, DeleteCond::any())
        .await?
    );

    // Inline small keys must not materialize any d/ blob on surviving replicas.
    let s0_blobs = s0.list_page(&ListPageReq::prefix("d/", 64)).await?;
    assert!(
      !s0_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/deg_1")
          || item.key.as_str().ends_with("/meta/read.guard")
          || item.key.as_str().ends_with("/meta/inline_4k")),
      "inline metadata keys must not emit d/ blobs"
    );

    // Simulate partial Phase 1 copy on d3 (external slot + its d/ blob, plus one inline slot).
    let ext_slot_key = parse_key("m/meta/ext_large")?;
    let ext_slot = s0.get(&ext_slot_key).await?.data;
    let mut copied_ext_blob = false;
    for item in s0_blobs.item_li {
      if item.key.as_str().ends_with("/meta/ext_large") {
        let blob_data = s0.get(&item.key).await?.data;
        s3.put(
          &item.key,
          &blob_data,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
        copied_ext_blob = true;
      }
    }
    assert!(
      copied_ext_blob,
      "expected external d/ blob for >4 KiB payload"
    );
    s3.put(
      &ext_slot_key,
      &ext_slot,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
    let deg_1_slot_key = parse_key("m/meta/deg_1")?;
    let deg_1_slot = s0.get(&deg_1_slot_key).await?.data;
    s3.put(
      &deg_1_slot_key,
      &deg_1_slot,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
    Ok::<_, Box<dyn CoreError>>((u0, u1, u2, u3, u4))
  }))?;

  // Rerun after partial Phase 1: replaces d2 (slot 2) with d3.
  let cfg_01 = make_cfg(&root.0, &[d0.clone(), d1.clone()])?;
  let summary_1 = PoolControlPlane::replace_meta_replica_offline(&cfg_01, u2, &d3)?;
  assert!(summary_1.contains("slot=2"));
  assert!(summary_1.contains("layout_gen=2"));

  let layout_3 = EcPoolLayout {
    ec_k: 2,
    ec_m: 1,
    slots: vec![u0, u1, u3],
  };
  let ver_after_1 = Runtime::new()?.block_on(Box::pin(async {
    let v0 = verify_drive_layout_and_pevo(&d0, &layout_3, 2).await?;
    let v1 = verify_drive_layout_and_pevo(&d1, &layout_3, 2).await?;
    let v3 = verify_drive_layout_and_pevo(&d3, &layout_3, 2).await?;
    assert_eq!(v0, v1);
    assert_eq!(v1, v3);
    Ok::<_, Box<dyn CoreError>>(v0)
  }))?;

  // Simulate mid-Phase-2 crash replacing d3 with d4: d0 already switched, d1 still on layout_3.
  let layout_4 = EcPoolLayout {
    ec_k: 2,
    ec_m: 1,
    slots: vec![u0, u1, u4],
  };
  let switched_ver = WriteVer {
    epoch: ver_after_1.epoch,
    seq: ver_after_1.seq + 1,
    writer_id: 99,
    attempt_seq: 0,
  };
  Runtime::new()?.block_on(Box::pin(async {
    let s0 = DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?;
    write_layout_and_pevo(&s0, &layout_4, switched_ver, 3).await?;
    Ok::<_, Box<dyn CoreError>>(())
  }))?;

  let summary_2 = PoolControlPlane::replace_meta_replica_offline(&cfg_01, u3, &d4)?;
  assert!(summary_2.contains("switched=2"));
  assert!(summary_2.contains("already_switched=1"));
  assert!(summary_2.contains("layout_gen=3"));

  // Complete idempotent rerun after all replicas converged.
  let summary_3 = PoolControlPlane::replace_meta_replica_offline(&cfg_01, u3, &d4)?;
  assert!(summary_3.contains("switched=0"));
  assert!(summary_3.contains("already_switched=3"));

  // Normal 3/3 reopen reads all metadata accurately and preserves tombstones.
  Runtime::new()?.block_on(Box::pin(async {
    let v0 = verify_drive_layout_and_pevo(&d0, &layout_4, 3).await?;
    let v1 = verify_drive_layout_and_pevo(&d1, &layout_4, 3).await?;
    let v4 = verify_drive_layout_and_pevo(&d4, &layout_4, 3).await?;
    assert_eq!(v0, switched_ver);
    assert_eq!(v1, switched_ver);
    assert_eq!(v4, switched_ver);

    let s0 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?);
    let s1 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?);
    let s4 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(d4.as_path())).await?);
    let read_guard_payload = vec![0x5A_u8; 56];
    let inline_4k_payload: Vec<u8> = (0..INLINE_META_MAX)
      .map(|i| ((i * 17 + 3) & 0xff) as u8)
      .collect();
    let ext_large_payload: Vec<u8> = (0..(INLINE_META_MAX + 1))
      .map(|i| ((i * 29 + 11) & 0xff) as u8)
      .collect();

    // Verify replacement drive d4 holds exact committed inline and external state locally.
    assert!(matches!(
      probe_replica(&s4, &parse_key("meta/read.guard")?).await?,
      ReplicaProbe::Committed { data, .. } if data == read_guard_payload
    ));
    assert!(matches!(
      probe_replica(&s4, &parse_key("meta/inline_4k")?).await?,
      ReplicaProbe::Committed { data, .. } if data == inline_4k_payload
    ));
    assert!(matches!(
      probe_replica(&s4, &parse_key("meta/ext_large")?).await?,
      ReplicaProbe::Committed { data, .. } if data == ext_large_payload
    ));
    let d4_blobs = s4.list_page(&ListPageReq::prefix("d/", 64)).await?;
    assert!(
      d4_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/ext_large")),
      "replacement drive must retain external >4 KiB d/ blob"
    );
    assert!(
      !d4_blobs
        .item_li
        .iter()
        .any(|item| item.key.as_str().ends_with("/meta/read.guard")
          || item.key.as_str().ends_with("/meta/inline_4k")
          || item.key.as_str().ends_with("/meta/deg_1")),
      "replacement drive must not materialize d/ blobs for inline records"
    );

    let wal = WalRepStore::with_writer_id(
      vec![
        ReplicaNode::new("d0", s0),
        ReplicaNode::new("d1", s1),
        ReplicaNode::new("d4", s4),
      ],
      11,
    )?;
    assert_eq!(
      wal.get(&parse_key("meta/init_a")?).await?.data,
      b"v2-degraded-update"
    );
    assert_eq!(
      wal.get(&parse_key("meta/deg_1")?).await?.data,
      b"degraded-payload-1"
    );
    assert_eq!(
      wal.get(&parse_key("meta/deg_2")?).await?.data,
      b"degraded-payload-2"
    );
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
    assert!(matches!(
      wal.get(&parse_key("meta/to_delete")?).await,
      Err(ObjErr::NotFound)
    ));
    let layout_obj = wal.get(&parse_key(POOL_LAYOUT_KEY)?).await?;
    assert_eq!(decode_ec_pool_layout(&layout_obj.data)?, layout_4);
    Ok::<_, Box<dyn CoreError>>(())
  }))
}

#[test]
fn replace_meta_replica_rejects_insufficient_majority() -> TestResult {
  let root = temp_dir("no-quorum")?;
  let d0 = root.0.join("d0");
  let d1 = root.0.join("d1");
  let d2 = root.0.join("d2");
  let d3 = root.0.join("d3");
  for p in [&d0, &d1, &d2, &d3] {
    fs::create_dir_all(p)?;
  }
  let missing_uuid = Runtime::new()?.block_on(Box::pin(async {
    let s0 = DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?;
    let s1 = DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?;
    let s2 = DiskObjStore::open_dir(DiskCfg::new(d2.as_path())).await?;
    let layout = EcPoolLayout {
      ec_k: 2,
      ec_m: 1,
      slots: vec![s0.vol_uuid(), s1.vol_uuid(), s2.vol_uuid()],
    };
    let ver = WriteVer {
      epoch: anydb_spi_type::Epoch(0),
      seq: 1,
      writer_id: 1,
      attempt_seq: 0,
    };
    write_layout_and_pevo(&s0, &layout, ver, 1).await?;
    // Leave d1 without PECL so only 1/3 replica has the layout.
    Ok::<_, Box<dyn CoreError>>(s2.vol_uuid())
  }))?;
  let cfg_one = make_cfg(&root.0, from_ref(&d0))?;
  assert!(PoolControlPlane::replace_meta_replica_offline(&cfg_one, missing_uuid, &d3).is_err());

  let cfg_two = make_cfg(&root.0, &[d0, d1])?;
  assert!(PoolControlPlane::replace_meta_replica_offline(&cfg_two, missing_uuid, &d3).is_err());
  Ok(())
}

#[test]
fn replace_meta_replica_rejects_5_slot_with_2_surviving() -> TestResult {
  let root = temp_dir("five-slot-quorum")?;
  let paths: Vec<PathBuf> = (0..6).map(|i| root.0.join(format!("d{i}"))).collect();
  for p in &paths {
    fs::create_dir_all(p)?;
  }
  let missing_uuid = Runtime::new()?.block_on(Box::pin(async {
    let mut uuids = Vec::with_capacity(5);
    let mut stores = Vec::with_capacity(5);
    for path in &paths[..5] {
      let s = DiskObjStore::open_dir(DiskCfg::new(path.as_path())).await?;
      uuids.push(s.vol_uuid());
      stores.push(s);
    }
    let layout = EcPoolLayout {
      ec_k: 4,
      ec_m: 1,
      slots: uuids.clone(),
    };
    let ver = WriteVer {
      epoch: anydb_spi_type::Epoch(0),
      seq: 1,
      writer_id: 1,
      attempt_seq: 0,
    };
    for s in &stores[..2] {
      write_layout_and_pevo(s, &layout, ver, 1).await?;
    }
    Ok::<_, Box<dyn CoreError>>(uuids[4])
  }))?;
  let cfg = make_cfg(&root.0, &[paths[0].clone(), paths[1].clone()])?;
  assert!(PoolControlPlane::replace_meta_replica_offline(&cfg, missing_uuid, &paths[5]).is_err());
  Ok(())
}

#[test]
fn replace_meta_replica_rejects_stale_new_drive_and_bad_pevo() -> TestResult {
  let root = temp_dir("bad-state")?;
  let d0 = root.0.join("d0");
  let d1 = root.0.join("d1");
  let d2 = root.0.join("d2");
  let d3 = root.0.join("d3");
  for p in [&d0, &d1, &d2, &d3] {
    fs::create_dir_all(p)?;
  }
  let (u0, u1, u2, u3) = Runtime::new()?.block_on(Box::pin(async {
    let s0 = DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?;
    let s1 = DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?;
    let s2 = DiskObjStore::open_dir(DiskCfg::new(d2.as_path())).await?;
    let s3 = DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?;
    Ok::<_, Box<dyn CoreError>>((s0.vol_uuid(), s1.vol_uuid(), s2.vol_uuid(), s3.vol_uuid()))
  }))?;
  let old_layout = EcPoolLayout {
    ec_k: 2,
    ec_m: 1,
    slots: vec![u0, u1, u2],
  };
  let new_layout = EcPoolLayout {
    ec_k: 2,
    ec_m: 1,
    slots: vec![u0, u1, u3],
  };
  let old_ver = WriteVer {
    epoch: anydb_spi_type::Epoch(0),
    seq: 5,
    writer_id: 2,
    attempt_seq: 0,
  };
  let stale_ver = WriteVer {
    epoch: anydb_spi_type::Epoch(0),
    seq: 4,
    writer_id: 2,
    attempt_seq: 0,
  };
  let cfg = make_cfg(&root.0, &[d0.clone(), d1.clone()])?;

  // Reject new_drive carrying a non-advancing PECL version <= old_ver.
  Runtime::new()?.block_on(Box::pin(async {
    let s0 = DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?;
    let s1 = DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?;
    let s3 = DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?;
    write_layout_and_pevo(&s0, &old_layout, old_ver, 1).await?;
    write_layout_and_pevo(&s1, &old_layout, old_ver, 1).await?;
    write_layout_and_pevo(&s3, &new_layout, stale_ver, 2).await?;
    Ok::<_, Box<dyn CoreError>>(())
  }))?;
  assert!(PoolControlPlane::replace_meta_replica_offline(&cfg, u2, &d3).is_err());

  // Reject regressed PEVO layout_gen (switched_gen < max_existing_gen).
  let newer_ver = WriteVer {
    epoch: anydb_spi_type::Epoch(0),
    seq: 6,
    writer_id: 9,
    attempt_seq: 0,
  };
  Runtime::new()?.block_on(Box::pin(async {
    let s0 = DiskObjStore::open_dir(DiskCfg::new(d0.as_path())).await?;
    let s1 = DiskObjStore::open_dir(DiskCfg::new(d1.as_path())).await?;
    let s3 = DiskObjStore::open_dir(DiskCfg::new(d3.as_path())).await?;
    write_layout_and_pevo(&s0, &old_layout, old_ver, 4).await?;
    write_layout_and_pevo(&s1, &old_layout, old_ver, 4).await?;
    write_layout_and_pevo(&s3, &new_layout, newer_ver, 3).await?;
    Ok::<_, Box<dyn CoreError>>(())
  }))?;
  assert!(PoolControlPlane::replace_meta_replica_offline(&cfg, u2, &d3).is_err());
  Ok(())
}
