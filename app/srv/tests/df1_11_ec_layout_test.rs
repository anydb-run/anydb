#![cfg(feature = "role-obj")]
//! Regression tests for `DF1_11`:
//! - Compact 8-byte header + `icode` `[u8; 16]` + trailing CRC32C encoding for `sys/node/pool_layout`
//!   (`<= 272` bytes for 16 slots vs legacy ~660B JSON).
//! - Reopening with reversed `nvme_li` drive order preserves data reads and original layout bytes.
//! - Rejection of 1-bit flips, truncated frames/payloads, wrong versions/flags, and legacy JSON
//!   without silently rebuilding or overwriting `sys/node/pool_layout` on any drive.

use core::fmt::Debug;
use std::{
  cell::Cell,
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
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
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_obj::{decode_ec_pool_layout, sort_peer_addr_li},
  },
};
use clap_args::clap::Command;
use crc32c_simd::crc32c;
use hio::Runtime;
use icode::decode;

#[path = "df1_11_ec_layout_test/init_resume.rs"]
mod init_resume;

type TestRes = Result<(), Box<dyn Error>>;
type LayoutSnapshot = Vec<Option<Vec<u8>>>;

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
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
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

fn build_pecl_frame(version: u8, ec_k: u8, ec_m: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(8 + payload.len() + 4);
  out.extend_from_slice(b"PECL");
  out.push(version);
  out.push(ec_k);
  out.push(ec_m);
  out.push(flags);
  out.extend_from_slice(payload);
  let crc = crc32c(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  out
}

async fn snapshot_layout_and_uuids(
  drive_dirs: &[PathBuf],
  lk: &ObjKey,
) -> Result<(LayoutSnapshot, Vec<[u8; 16]>), Box<dyn Error>> {
  let mut layout_li = Vec::with_capacity(drive_dirs.len());
  let mut uuid_li = Vec::with_capacity(drive_dirs.len());
  for drive_dir in drive_dirs {
    let inspected =
      DiskObjStore::inspect_dir_keys_readonly(&DiskCfg::new(drive_dir.join("obj-core-0")), &[lk])
        .await?
        .ok_or("missing initialized drive directory")?;
    let val = inspected
      .values
      .get(lk.as_str())
      .and_then(|v| v.as_ref())
      .cloned();
    layout_li.push(val);
    uuid_li.push(inspected.vol_uuid);
  }
  Ok((layout_li, uuid_li))
}

struct Fixture {
  dir: PathBuf,
  drive_dirs: Vec<PathBuf>,
  cfg: DaemonCfg,
  rev_cfg: DaemonCfg,
  roles: ResolvedRoles,
}

impl Fixture {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let dir = unique_dir(tag)?;
    let mut drive_dirs = Vec::with_capacity(16);
    for idx in 0..16_usize {
      let d = dir.join(format!("d{idx}"));
      fs::create_dir_all(&d)?;
      drive_dirs.push(d);
    }
    let cfg = build_16_drive_ec_cfg(&dir, &drive_dirs)?;
    let rev_dirs: Vec<PathBuf> = drive_dirs.iter().rev().cloned().collect();
    let rev_cfg = build_16_drive_ec_cfg(&dir, &rev_dirs)?;
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
    Ok(Self {
      dir,
      drive_dirs,
      cfg,
      rev_cfg,
      roles,
    })
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

#[derive(Debug, PartialEq, Eq)]
struct RoundObservation {
  layout_bytes: usize,
  slot_cnt: usize,
  readback_forward: Vec<u8>,
  readback_reversed: Vec<u8>,
  primary_only: bool,
  order_preserved_on_reverse: bool,
}

async fn run_clean_and_reversed_round(
  fx: &Fixture,
  key: &ObjKey,
) -> Result<(LayoutSnapshot, Vec<[u8; 16]>, RoundObservation), Box<dyn Error>> {
  {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&fx.cfg, fx.roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("missing NodeObjStore")?;
    obj
      .put(key, b"df1-11-ec-data", PutCond::overwrite())
      .await?;
    assert_eq!(obj.get(key).await?.data, b"df1-11-ec-data");
    drop(obj);
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  }

  let lk = ObjKey::parse("sys/node/pool_layout")?;
  let (baseline_snapshot, uuid_li) = snapshot_layout_and_uuids(&fx.drive_dirs, &lk).await?;
  let raw = baseline_snapshot[0]
    .as_ref()
    .ok_or("missing sys/node/pool_layout on primary drive")?
    .clone();
  let primary_only = baseline_snapshot[1..].iter().all(Option::is_none);
  assert!(
    primary_only,
    "non-primary local drives must not carry duplicate sys/node/pool_layout"
  );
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
  let decoded = decode_ec_pool_layout(&raw)?;
  assert_eq!((decoded.ec_k, decoded.ec_m), (3, 1));
  assert_eq!(decoded.slots, uuid_li);
  let decoded_slots: Vec<[u8; 16]> = decode(&raw[8..raw.len() - 4])?;
  assert_eq!(decoded_slots, uuid_li);

  let readback_forward = {
    let stop2 = Shutdown::new();
    let (obj_opt2, handles2) = boot_node_obj(&fx.cfg, fx.roles, 0, &stop2).await?;
    let obj2 = obj_opt2.ok_or("missing NodeObjStore on reopen")?;
    let data = obj2.get(key).await?.data;
    assert_eq!(data, b"df1-11-ec-data");
    drop(obj2);
    stop2.trigger();
    for h in handles2 {
      let _ = h.await;
    }
    data
  };
  let (after_clean_reopen, _) = snapshot_layout_and_uuids(&fx.drive_dirs, &lk).await?;
  assert_eq!(after_clean_reopen, baseline_snapshot);

  let readback_reversed = {
    let stop_rev = Shutdown::new();
    let (obj_opt_rev, handles_rev) = boot_node_obj(&fx.rev_cfg, fx.roles, 0, &stop_rev).await?;
    let obj_rev = obj_opt_rev.ok_or("missing NodeObjStore on reversed reopen")?;
    let data = obj_rev.get(key).await?.data;
    assert_eq!(data, b"df1-11-ec-data");
    drop(obj_rev);
    stop_rev.trigger();
    for h in handles_rev {
      let _ = h.await;
    }
    data
  };
  let (after_rev_reopen, _) = snapshot_layout_and_uuids(&fx.drive_dirs, &lk).await?;
  let order_preserved_on_reverse = after_rev_reopen == baseline_snapshot;
  assert!(
    order_preserved_on_reverse,
    "reversed nvme_li reopen must preserve original slot order and bytes without silent rebuild"
  );

  let obs = RoundObservation {
    layout_bytes: raw.len(),
    slot_cnt: decoded.slots.len(),
    readback_forward,
    readback_reversed,
    primary_only,
    order_preserved_on_reverse,
  };
  Ok((baseline_snapshot, uuid_li, obs))
}

async fn assert_rejected_without_rebuild(
  fx: &Fixture,
  lk: &ObjKey,
  baseline_snapshot: &[Option<Vec<u8>>],
  corrupt_bytes: &[u8],
  expected_err: &str,
  label: &str,
) -> TestRes {
  let decode_err = match decode_ec_pool_layout(corrupt_bytes) {
    Err(err) => err.to_string(),
    Ok(_) => return Err(format!("{label}: decoder accepted corrupt layout").into()),
  };
  assert!(
    decode_err.contains(expected_err),
    "{label}: expected `{expected_err}` from decoder, got `{decode_err}`"
  );
  {
    let primary_dir = fx.drive_dirs[0].join("obj-core-0");
    let disk = DiskObjStore::open(DiskCfg::new(primary_dir)).await?;
    disk.put(lk, corrupt_bytes, PutCond::overwrite()).await?;
  }
  let mut expected = baseline_snapshot.to_vec();
  expected[0] = Some(corrupt_bytes.to_vec());

  for (order, cfg) in [("forward", &fx.cfg), ("reversed", &fx.rev_cfg)] {
    let err = match boot_node_obj(cfg, fx.roles, 0, &Shutdown::new()).await {
      Ok((obj, handles)) => {
        drop(obj);
        for h in handles {
          let _ = h.await;
        }
        return Err(format!("{label} ({order}) must be rejected").into());
      }
      Err(err) => err.to_string(),
    };
    assert!(
      err.contains(expected_err),
      "{label} ({order}): expected `{expected_err}` in `{err}`"
    );
    let (observed, _) = snapshot_layout_and_uuids(&fx.drive_dirs, lk).await?;
    assert_eq!(
      observed, expected,
      "{label} ({order}) must not be silently rebuilt or overwritten on any drive"
    );
  }
  Ok(())
}

#[test]
fn df1_11_16_slot_layout_compact_binary_size_and_corruption_rejection() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    let fx = Fixture::new("16slots")?;
    let key = ObjKey::parse("df1_11/roundtrip")?;
    let lk = ObjKey::parse("sys/node/pool_layout")?;
    let (baseline_snapshot, ..) = run_clean_and_reversed_round(&fx, &key).await?;
    let raw = baseline_snapshot[0]
      .as_ref()
      .ok_or("missing sys/node/pool_layout on primary drive")?
      .clone();

    // Every single-bit flip across magic, header metadata, icode payload, and CRC trailer must be rejected.
    for byte_idx in 0..raw.len() {
      let expected_err = match byte_idx {
        0..=3 => "invalid layout magic",
        4 | 7 => "unsupported layout version",
        _ => "crc32c mismatch",
      };
      for bit in 0..8_u8 {
        let mut flipped = raw.clone();
        flipped[byte_idx] ^= 1_u8 << bit;
        let msg = match decode_ec_pool_layout(&flipped) {
          Ok(_) => {
            return Err(format!("1-bit flip at byte {byte_idx} bit {bit} was accepted").into());
          }
          Err(err) => err.to_string(),
        };
        assert!(
          msg.contains(expected_err),
          "1-bit flip at byte {byte_idx} bit {bit}: expected `{expected_err}`, got `{msg}`"
        );
      }
    }

    // Every 1-bit flip across magic, header metadata, icode payload, and CRC trailer must be rejected without rebuild.
    let sample_cases = [
      (0_usize, "invalid layout magic"),
      (4, "unsupported layout version"),
      (5, "crc32c mismatch"),
      (7, "unsupported layout version"),
      (8, "crc32c mismatch"),
      (raw.len() / 2, "crc32c mismatch"),
      (raw.len() - 1, "crc32c mismatch"),
    ];
    for (offset, expected_err) in sample_cases {
      let mut flipped = raw.clone();
      flipped[offset] ^= 0x01;
      assert_rejected_without_rebuild(
        &fx,
        &lk,
        &baseline_snapshot,
        &flipped,
        expected_err,
        &format!("1-bit flip at offset {offset}"),
      )
      .await?;
    }

    // Truncated frames (< 12-byte header+CRC minimum) and truncated icode payloads must be rejected without rebuild.
    for len in [0_usize, 4, 8, 11] {
      assert_rejected_without_rebuild(
        &fx,
        &lk,
        &baseline_snapshot,
        &raw[..len],
        "truncated layout frame",
        &format!("truncated {len}-byte frame"),
      )
      .await?;
    }
    let icode_body = &raw[8..raw.len() - 4];
    let crc_valid_head_cut = build_pecl_frame(1, 3, 1, 0, &icode_body[..8]);
    let crc_valid_tail_cut = build_pecl_frame(1, 3, 1, 0, &icode_body[..icode_body.len() - 1]);
    let mut trailing_payload = icode_body.to_vec();
    trailing_payload.extend_from_slice(&[0xAA, 0xBB]);
    let crc_valid_trailing = build_pecl_frame(1, 3, 1, 0, &trailing_payload);
    for (label, payload, expected_err) in [
      (
        "raw mid-icode truncated frame",
        &raw[..raw.len() - 5],
        "crc32c mismatch",
      ),
      (
        "crc-valid truncated icode head",
        crc_valid_head_cut.as_slice(),
        "icode decode failed",
      ),
      (
        "crc-valid truncated icode tail",
        crc_valid_tail_cut.as_slice(),
        "icode decode failed",
      ),
      (
        "crc-valid trailing bytes",
        crc_valid_trailing.as_slice(),
        "icode decode failed",
      ),
    ] {
      assert_rejected_without_rebuild(&fx, &lk, &baseline_snapshot, payload, expected_err, label)
        .await?;
    }

    // Unsupported layout versions and non-zero flags with valid CRC32C must be rejected without rebuild.
    for (label, payload) in [
      (
        "version 0 with valid crc",
        build_pecl_frame(0, 3, 1, 0, icode_body),
      ),
      (
        "version 2 with valid crc",
        build_pecl_frame(2, 3, 1, 0, icode_body),
      ),
      (
        "flags 1 with valid crc",
        build_pecl_frame(1, 3, 1, 1, icode_body),
      ),
    ] {
      assert_rejected_without_rebuild(
        &fx,
        &lk,
        &baseline_snapshot,
        &payload,
        "unsupported layout version",
        label,
      )
      .await?;
    }

    // Legacy JSON layout payload without PECL magic must be rejected cleanly without rebuild.
    let legacy_json = br#"{"ec_k":3,"ec_m":1,"slots":["vol#00000000000000000000000000000001"]}"#;
    assert_rejected_without_rebuild(
      &fx,
      &lk,
      &baseline_snapshot,
      legacy_json,
      "invalid layout magic",
      "legacy JSON layout without PECL magic",
    )
    .await?;

    // Valid CRC frame whose (ec_k, ec_m) conflicts with config must reject in both orders without rebuild.
    let wrong_profile = build_pecl_frame(1, 2, 2, 0, icode_body);
    let parsed_wrong = decode_ec_pool_layout(&wrong_profile)?;
    assert_eq!((parsed_wrong.ec_k, parsed_wrong.ec_m), (2, 2));
    {
      let primary_dir = fx.drive_dirs[0].join("obj-core-0");
      let disk = DiskObjStore::open(DiskCfg::new(primary_dir)).await?;
      disk.put(&lk, &wrong_profile, PutCond::overwrite()).await?;
    }
    let mut expected_wrong = baseline_snapshot.clone();
    expected_wrong[0] = Some(wrong_profile);
    for (order, cfg) in [("forward", &fx.cfg), ("reversed", &fx.rev_cfg)] {
      let err = match boot_node_obj(cfg, fx.roles, 0, &Shutdown::new()).await {
        Ok((obj, handles)) => {
          drop(obj);
          for h in handles {
            let _ = h.await;
          }
          return Err(format!("wrong ec profile ({order}) must be rejected").into());
        }
        Err(err) => err.to_string(),
      };
      assert!(
        err.contains("layout profile differs"),
        "wrong ec profile ({order}): {err}"
      );
      let (observed, _) = snapshot_layout_and_uuids(&fx.drive_dirs, &lk).await?;
      assert_eq!(observed, expected_wrong);
    }

    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn df1_11_three_consecutive_fresh_rounds_are_deterministic() -> TestRes {
  let rt = Runtime::new().map_err(to_err)?;
  rt.block_on(Box::pin(async {
    let key = ObjKey::parse("df1_11/roundtrip")?;
    let mut first_obs: Option<RoundObservation> = None;
    for round in 0..3_usize {
      let fx = Fixture::new(&format!("det-r{round}"))?;
      let (_, uuid_li, obs) = run_clean_and_reversed_round(&fx, &key).await?;
      assert_eq!(obs.slot_cnt, 16);
      assert_eq!(uuid_li.len(), 16);
      if let Some(ref prev) = first_obs {
        assert_eq!(&obs, prev, "round {round} diverged from initial baseline");
      } else {
        first_obs = Some(obs);
      }
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn df1_11_peer_addr_sort_uses_binary_ip_and_port_order() {
  let v4_a = |a: u8, b: u8, c: u8, d: u8, port: u16| {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(a, b, c, d)), port)
  };
  let v6_loopback = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 80);
  let mut addr_li = vec![
    v6_loopback,
    v4_a(10, 0, 0, 2, 9000),
    v4_a(2, 0, 0, 1, 9001),
    v4_a(10, 0, 0, 2, 80),
    v4_a(2, 0, 0, 1, 80),
    v4_a(2, 0, 0, 1, 80),
  ];
  sort_peer_addr_li(&mut addr_li);
  assert_eq!(
    addr_li,
    vec![
      v4_a(2, 0, 0, 1, 80),
      v4_a(2, 0, 0, 1, 9001),
      v4_a(10, 0, 0, 2, 80),
      v4_a(10, 0, 0, 2, 9000),
      v6_loopback,
    ]
  );
}
