//! HI1_46 regression tests: catalog tagged frames keep the legacy
//! `[magic:4][ver:u16 LE][body][crc32c:u32 LE]` wire format and reject corrupted CRCs.

use std::{error::Error as StdError, fmt::Debug, io::Error as IoError};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use anyframe::decode_frame;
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

fn check_anyframe(raw: &[u8], magic: [u8; 4], version: u16) -> Result<(), Box<dyn StdError>> {
  let frame = wrap(
    decode_frame(raw, Some(magic), 0, 1024 * 1024),
    "decode AnyFrame",
  )?;
  check(
    frame.hdr.format_ver == version,
    format!("frame version mismatch: {}", frame.hdr.format_ver),
  )?;
  Ok(())
}

fn check_pobj_v5(raw: &[u8]) -> Result<(), Box<dyn StdError>> {
  check(raw.len() >= 112, "POBJ v5 too short")?;
  check(&raw[..4] == b"POBJ", "POBJ magic mismatch")?;
  check(
    u16::from_le_bytes([raw[4], raw[5]]) == 5,
    "POBJ version mismatch",
  )?;
  let body_len = u32::from_le_bytes([raw[88], raw[89], raw[90], raw[91]]) as usize;
  let body_crc = u32::from_le_bytes([raw[92], raw[93], raw[94], raw[95]]);
  let head_crc = u32::from_le_bytes([raw[108], raw[109], raw[110], raw[111]]);
  check(raw.len() == 112 + body_len, "POBJ exact length mismatch")?;
  check(head_crc == crc32c(&raw[..108]), "POBJ head CRC mismatch")?;
  check(body_crc == crc32c(&raw[112..]), "POBJ body CRC mismatch")?;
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
  check_anyframe(&topo.data, *b"PTOP", 5)?;

  let entry_key = parse_key("sys/pool/obj/hi1_46/frame.bin")?;
  let entry = wrap(meta.get(&entry_key).await, "get obj entry")?;
  check_pobj_v5(&entry.data)?;

  let entry_crc = crc32c(&entry.data[..108]);
  let mut bad_entry = entry.data.clone();
  bad_entry[108] ^= 0xff;
  let bad_entry_stored = u32::from_le_bytes([
    bad_entry[108],
    bad_entry[109],
    bad_entry[110],
    bad_entry[111],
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

  let mut bad_topo = topo.data.clone();
  let topo_crc = u32::from_le_bytes([bad_topo[16], bad_topo[17], bad_topo[18], bad_topo[19]]);
  bad_topo[24] ^= 0xff;
  let actual_topo_crc = crc32c(&bad_topo[24..]);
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
      expected == topo_crc && actual == actual_topo_crc,
      format!(
        "PTOP corrupt CRC mismatch: expected={expected:#x} actual={actual:#x} want=({topo_crc:#x},{actual_topo_crc:#x})"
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
