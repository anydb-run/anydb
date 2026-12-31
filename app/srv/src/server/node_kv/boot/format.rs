//! Authoritative persisted KV shard format (`sys/kv/shard_format`) resolution (`FD1_06`).

use core::time::Duration;
use std::{fs, io::ErrorKind, net::SocketAddr, path::Path};

use anydb_net::Shutdown;
use anydb_spi_obj::{ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use hio_ctrl::ExpBackoff;
use hio_exec::sleep;

use super::super::super::{
  node_topo::{
    DEFAULT_VIRTUAL_SHARD_CNT, ROUTE_ALG_MEMENTO_V1,
    format::{InitFormatArgs, init_format_with_mtls},
    validate_shard_format,
  },
  obj_adapter::NodeObjStore,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

const SHARD_FORMAT_KEY: &str = "sys/kv/shard_format";
const DATASET_GEN_KEY: &str = "sys/kv/dataset_gen";
const SHARD_FORMAT_MAGIC: [u8; 4] = *b"ADSF";
const SHARD_FORMAT_VER: u16 = 1;
// Header (12) + reserved zeros (12) + CRC32C trailer (4).
const SHARD_FORMAT_LEN: usize = 28;
const SHARD_FORMAT_MAX_ATTEMPTS: usize = 8;
const SHARD_FORMAT_RETRY_INIT: Duration = Duration::from_millis(2);
const SHARD_FORMAT_RETRY_MAX: Duration = Duration::from_millis(50);

/// Durable cluster-wide virtual shard format that keys hash against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShardFormat {
  pub shard_count: u32,
  pub route_alg_ver: u16,
}

fn encode_shard_format(fmt: ShardFormat) -> [u8; SHARD_FORMAT_LEN] {
  let mut out = [0_u8; SHARD_FORMAT_LEN];
  out[0..4].copy_from_slice(&SHARD_FORMAT_MAGIC);
  out[4..6].copy_from_slice(&SHARD_FORMAT_VER.to_le_bytes());
  out[6..8].copy_from_slice(&fmt.route_alg_ver.to_le_bytes());
  out[8..12].copy_from_slice(&fmt.shard_count.to_le_bytes());
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

fn decode_shard_format(raw: &[u8]) -> Result<ShardFormat> {
  let corrupt = |why: &str| Error::Invalid(format!("corrupt {SHARD_FORMAT_KEY}: {why}"));
  if raw.len() != SHARD_FORMAT_LEN {
    return Err(corrupt(&format!("invalid byte length {}", raw.len())));
  }
  if raw[0..4] != SHARD_FORMAT_MAGIC {
    return Err(corrupt("invalid magic"));
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != SHARD_FORMAT_VER {
    return Err(corrupt(&format!("unsupported version {ver}")));
  }
  if raw[12..24].iter().any(|&byte| byte != 0) {
    return Err(corrupt("non-zero reserved bytes"));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(corrupt("checksum tag mismatch"));
  };
  let fmt = ShardFormat {
    route_alg_ver: u16::from_le_bytes([body[6], body[7]]),
    shard_count: u32::from_le_bytes([body[8], body[9], body[10], body[11]]),
  };
  validate_shard_format(fmt.shard_count, fmt.route_alg_ver)?;
  Ok(fmt)
}

fn shard_format_key() -> Result<ObjKey> {
  ObjKey::parse(SHARD_FORMAT_KEY)
    .map_err(|err| Error::Server(format!("invalid shard format key: {err}")))
}

async fn read_shard_format(obj_store: &NodeObjStore) -> Result<Option<ShardFormat>> {
  let key = shard_format_key()?;
  match obj_store.get(&key).await {
    Ok(obj) => decode_shard_format(&obj.data).map(Some),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(Error::Server(format!(
      "failed to read {SHARD_FORMAT_KEY}: {err}"
    ))),
  }
}

async fn persist_shard_format(obj_store: &NodeObjStore, fmt: ShardFormat) -> Result<()> {
  let key = shard_format_key()?;
  let payload = encode_shard_format(fmt);
  let mut backoff =
    ExpBackoff::from_duration(SHARD_FORMAT_RETRY_INIT, SHARD_FORMAT_RETRY_MAX).state();
  for attempt in 0..SHARD_FORMAT_MAX_ATTEMPTS {
    let put_res = obj_store.put(&key, &payload, PutCond::if_absent()).await;
    match put_res {
      Ok(_) => return Ok(()),
      Err(ref err) if err.is_transient_conflict() => {
        if let Some(existing) = read_shard_format(obj_store).await? {
          if existing == fmt {
            return Ok(());
          }
          return Err(Error::Invalid(format!(
            "shard format conflict: persisted shard_count {} route_alg_ver {} differs from resolved shard_count {} route_alg_ver {}",
            existing.shard_count, existing.route_alg_ver, fmt.shard_count, fmt.route_alg_ver
          )));
        }
      }
      Err(err) => {
        return Err(Error::Server(format!(
          "failed to persist {SHARD_FORMAT_KEY}: {err}"
        )));
      }
    }
    if attempt + 1 < SHARD_FORMAT_MAX_ATTEMPTS {
      sleep(backoff.next_equal_jitter()).await;
    }
  }
  Err(Error::Server(format!(
    "failed to persist {SHARD_FORMAT_KEY} after concurrent retries"
  )))
}

/// Returns whether this node directory already holds KV data or cache state.
async fn has_existing_kv_data(obj_store: &NodeObjStore, base_dir: &Path) -> Result<bool> {
  let page = obj_store
    .list_page(&ListPageReq::prefix("shard/", 1))
    .await
    .map_err(|err| Error::Server(format!("failed to list shard objects: {err}")))?;
  if !page.item_li.is_empty() {
    return Ok(true);
  }
  let gen_key = ObjKey::parse(DATASET_GEN_KEY)
    .map_err(|err| Error::Server(format!("invalid dataset generation key: {err}")))?;
  match obj_store.get(&gen_key).await {
    Ok(_) => return Ok(true),
    Err(ObjErr::NotFound) => {}
    Err(err) => {
      return Err(Error::Server(format!(
        "failed to read {DATASET_GEN_KEY}: {err}"
      )));
    }
  }
  let entries = match fs::read_dir(base_dir) {
    Ok(entries) => entries,
    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
    Err(err) => {
      return Err(Error::Server(format!(
        "failed to list data_dir {}: {err}",
        base_dir.display()
      )));
    }
  };
  for entry in entries {
    let entry = entry.map_err(|err| {
      Error::Server(format!(
        "failed to walk data_dir {}: {err}",
        base_dir.display()
      ))
    })?;
    if entry
      .file_name()
      .as_encoded_bytes()
      .starts_with(b"cache-core-")
    {
      return Ok(true);
    }
  }
  Ok(false)
}

async fn confirm_persisted_format(
  fmt: ShardFormat,
  cfg: &DaemonCfg,
  topo_seed_li: &[SocketAddr],
  core_idx: usize,
  stop: &Shutdown,
) -> Result<ShardFormat> {
  let cfg_shard_count = cfg.node.shard_count;
  if let Some(configured) = cfg_shard_count
    && configured != fmt.shard_count
  {
    return Err(Error::Invalid(format!(
      "shard format conflict: configured shard_count {configured} differs from persisted shard_count {}",
      fmt.shard_count
    )));
  }
  if !topo_seed_li.is_empty() {
    let (shard_count, route_alg_ver) = init_format_with_mtls(
      InitFormatArgs {
        seed_addr_li: topo_seed_li,
        core_idx,
        requested_shard_count: Some(fmt.shard_count),
        route_alg_ver: fmt.route_alg_ver,
        peer_mtls: cfg.dir_services.peer_mtls.as_ref(),
        endpoints: cfg.dir_services.advertise_endpoint_li.as_ref(),
      },
      stop,
    )
    .await?;
    if shard_count != fmt.shard_count || route_alg_ver != fmt.route_alg_ver {
      return Err(Error::Invalid(format!(
        "shard format conflict: witness shard_count {shard_count} route_alg_ver {route_alg_ver} differs from persisted shard_count {} route_alg_ver {}",
        fmt.shard_count, fmt.route_alg_ver
      )));
    }
  }
  Ok(fmt)
}

/// Resolves, validates, and persists the cluster shard format before any KV state is touched.
pub(super) async fn resolve_shard_format(
  cfg: &DaemonCfg,
  core_idx: usize,
  topo_seed_li: &[SocketAddr],
  obj_store: &NodeObjStore,
  base_dir: &Path,
  stop: &Shutdown,
) -> Result<ShardFormat> {
  let cfg_shard_count = cfg.node.shard_count;
  if cfg_shard_count == Some(0) {
    return Err(Error::Invalid(String::from(
      "shard_count must be greater than zero",
    )));
  }
  if let Some(fmt) = read_shard_format(obj_store).await? {
    return confirm_persisted_format(fmt, cfg, topo_seed_li, core_idx, stop).await;
  }
  if has_existing_kv_data(obj_store, base_dir).await? {
    // A concurrent cold boot may publish the record between the two probes.
    if let Some(fmt) = read_shard_format(obj_store).await? {
      return confirm_persisted_format(fmt, cfg, topo_seed_li, core_idx, stop).await;
    }
    return Err(Error::Invalid(String::from(
      "existing KV data directory is missing authoritative shard format metadata",
    )));
  }
  let fmt = if !topo_seed_li.is_empty() {
    let (shard_count, route_alg_ver) = init_format_with_mtls(
      InitFormatArgs {
        seed_addr_li: topo_seed_li,
        core_idx,
        requested_shard_count: cfg_shard_count,
        route_alg_ver: ROUTE_ALG_MEMENTO_V1,
        peer_mtls: cfg.dir_services.peer_mtls.as_ref(),
        endpoints: cfg.dir_services.advertise_endpoint_li.as_ref(),
      },
      stop,
    )
    .await?;
    ShardFormat {
      shard_count,
      route_alg_ver,
    }
  } else {
    let shard_count = cfg_shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT);
    validate_shard_format(shard_count, ROUTE_ALG_MEMENTO_V1)?;
    ShardFormat {
      shard_count,
      route_alg_ver: ROUTE_ALG_MEMENTO_V1,
    }
  };
  persist_shard_format(obj_store, fmt).await?;
  Ok(fmt)
}
