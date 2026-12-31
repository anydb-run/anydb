//! HI1_46 regression tests: catalog tagged frames keep the legacy
//! `[magic:4][ver:u16 LE][body][crc32c:u32 LE]` wire format and reject corrupted CRCs.

use std::{error::Error as StdError, fmt::Debug, io::Error as IoError};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;

fn wrap<T, E: Debug>(res: Result<T, E>, ctx: &str) -> Result<T, Box<dyn StdError>> {
  match res {
    Ok(v) => Ok(v),
    Err(err) => Err(Box::new(IoError::other(format!("{ctx}: {err:?}")))),
  }
}

fn check(cond: bool, msg: impl Into<String>) -> Result<(), Box<dyn StdError>> {
  if cond {
    Ok(())
  } else {
    Err(Box::new(IoError::other(msg.into())))
  }
}

fn parse_key(raw: &str) -> Result<ObjKey, Box<dyn StdError>> {
  match ObjKey::parse(raw) {
    Ok(key) => Ok(key),
    Err(err) => Err(Box::new(IoError::other(format!("key {raw}: {err:?}")))),
  }
}

fn check_frame(raw: &[u8], magic: &[u8; 4], version: u16) -> Result<(), Box<dyn StdError>> {
  if raw.len() < 10 {
    return Err(Box::new(IoError::other(format!(
      "frame too short: {} bytes",
      raw.len()
    ))));
  }
  check(&raw[..4] == magic, "frame magic mismatch")?;
  check(
    u16::from_le_bytes([raw[4], raw[5]]) == version,
    format!("frame version mismatch at {}", raw.len()),
  )?;
  let body_end = raw.len() - 4;
  let stored = u32::from_le_bytes([
    raw[body_end],
    raw[body_end + 1],
    raw[body_end + 2],
    raw[body_end + 3],
  ]);
  let computed = crc32c(&raw[..body_end]);
  check(
    stored == computed,
    format!("frame CRC mismatch: stored={stored:#x} computed={computed:#x}"),
  )?;
  let mut rebuilt = raw[..body_end].to_vec();
  rebuilt.extend_from_slice(&computed.to_le_bytes());
  check(
    rebuilt == raw,
    "frame bytes are not exactly header + body + CRC32C",
  )?;
  Ok(())
}

#[hio::test]
async fn hi1_46_catalog_frames_keep_legacy_wire_format() -> Result<(), Box<dyn StdError>> {
  let meta = MemObjStore::new();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let profile = wrap(EcProfile::new(2, 1, 512), "ec profile")?;
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drive)| DriveSpec::new(format!("hi1-46-d{i}"), drive.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = wrap(
    PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await,
    "open cluster",
  )?;

  let obj_key = parse_key("hi1_46/frame.bin")?;
  let payload = vec![0x5a_u8; 4096];
  wrap(
    cluster
      .put_ec(
        &obj_key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await,
    "put_ec",
  )?;

  let head_key = parse_key("sys/pool/topo/head")?;
  let topo = wrap(meta.get(&head_key).await, "get topo head")?;
  check_frame(&topo.data, b"PTOP", 4)?;

  let entry_key = parse_key("sys/pool/obj/hi1_46/frame.bin")?;
  let entry = wrap(meta.get(&entry_key).await, "get obj entry")?;
  check_frame(&entry.data, b"POBJ", 4)?;

  let entry_body_end = entry.data.len() - 4;
  let entry_crc = crc32c(&entry.data[..entry_body_end]);
  let mut bad_entry = entry.data.clone();
  bad_entry[entry_body_end] ^= 0xff;
  let bad_entry_stored = u32::from_le_bytes([
    bad_entry[entry_body_end],
    bad_entry[entry_body_end + 1],
    bad_entry[entry_body_end + 2],
    bad_entry[entry_body_end + 3],
  ]);
  wrap(
    meta
      .put(
        &entry_key,
        &bad_entry,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad POBJ CRC",
  )?;
  let entry_err = match cluster.get_ec(&obj_key).await {
    Ok(_) => {
      return Err(Box::new(IoError::other(
        "corrupt POBJ CRC must fail get_ec",
      )));
    }
    Err(err) => err,
  };
  match entry_err {
    PoolErr::Obj(ObjErr::Corrupt { expected, actual }) => check(
      expected == bad_entry_stored && actual == entry_crc,
      format!(
        "POBJ corrupt CRC mismatch: expected={expected:#x} actual={actual:#x} want=({bad_entry_stored:#x},{entry_crc:#x})"
      ),
    )?,
    other => {
      return Err(Box::new(IoError::other(format!(
        "expected POBJ Corrupt, got {other:?}"
      ))));
    }
  }
  wrap(
    meta
      .put(
        &entry_key,
        &entry.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "restore POBJ entry",
  )?;

  let topo_body_end = topo.data.len() - 4;
  let topo_crc = crc32c(&topo.data[..topo_body_end]);
  let mut bad_topo = topo.data.clone();
  bad_topo[topo_body_end] ^= 0xff;
  let bad_topo_stored = u32::from_le_bytes([
    bad_topo[topo_body_end],
    bad_topo[topo_body_end + 1],
    bad_topo[topo_body_end + 2],
    bad_topo[topo_body_end + 3],
  ]);
  wrap(
    meta
      .put(
        &head_key,
        &bad_topo,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad PTOP CRC",
  )?;
  let open_err = match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await {
    Ok(_) => return Err(Box::new(IoError::other("corrupt PTOP CRC must fail open"))),
    Err(err) => err,
  };
  match open_err {
    PoolErr::Obj(ObjErr::Corrupt { expected, actual }) => check(
      expected == bad_topo_stored && actual == topo_crc,
      format!(
        "PTOP corrupt CRC mismatch: expected={expected:#x} actual={actual:#x} want=({bad_topo_stored:#x},{topo_crc:#x})"
      ),
    )?,
    other => {
      return Err(Box::new(IoError::other(format!(
        "expected PTOP Corrupt, got {other:?}"
      ))));
    }
  }
  Ok(())
}
