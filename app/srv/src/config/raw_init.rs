//! First-use approvals are never inferred from device paths or config files.

use std::path::{Path, PathBuf};

use clap_args::clap::ArgMatches;
use ihash::{HashSet, HashSetExt};

use super::DaemonCfg;
use crate::{
  error::{Error, Result},
  role::{NodeRole, NvmeDeviceCfg, ResolvedRoles},
};

/// An ordered set of device identities bound to the original catalog and paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawInit {
  pub(crate) cluster_uuid: [u8; 16],
  data_dir: PathBuf,
  pub(crate) device_li: Vec<(PathBuf, u64, u64)>,
}

impl RawInit {
  pub(super) fn from_cli(
    matches: &ArgMatches,
    data_dir: Option<&Path>,
    nvme_li: &[NvmeDeviceCfg],
  ) -> Result<Option<Self>> {
    let cluster = matches.get_one::<String>("init-raw-cluster");
    let device = matches.get_many::<String>("init-raw-device");
    let (cluster, device) = match (cluster, device) {
      (None, None) => return Ok(None),
      (Some(cluster), Some(device)) => (cluster, device),
      _ => {
        return Err(Error::Invalid(String::from(
          "--init-raw-cluster and --init-raw-device must be supplied together",
        )));
      }
    };
    if matches.get_one::<String>("roles").is_none() {
      return Err(role_error());
    }
    let cluster_uuid = u128::from_str_radix(cluster, 16)
      .ok()
      .filter(|id| {
        *id != 0 && cluster.len() == 32 && cluster.bytes().all(|c| c.is_ascii_hexdigit())
      })
      .ok_or_else(|| {
        Error::Invalid(String::from(
          "--init-raw-cluster requires a nonzero 32-digit hexadecimal identity",
        ))
      })?
      .to_be_bytes();
    let data_dir = data_dir
      .filter(|p| !p.as_os_str().is_empty())
      .ok_or_else(|| {
        Error::Invalid(String::from(
          "raw initialization requires a catalog data_dir",
        ))
      })?;
    if nvme_li.is_empty() || device.len() != nvme_li.len() {
      return Err(Error::Invalid(String::from(
        "raw initialization requires one --init-raw-device per explicit nvme_li entry",
      )));
    }
    let mut seen_path = HashSet::new();
    let mut seen_dev = HashSet::new();
    let mut device_li = Vec::with_capacity(nvme_li.len());
    for (disk, raw) in nvme_li.iter().zip(device) {
      let (dev, byte) = parse_device(raw)?;
      if !disk.path.is_absolute() || !seen_path.insert(&disk.path) || !seen_dev.insert(dev) {
        return Err(Error::Invalid(String::from(
          "raw initialization requires distinct absolute paths and distinct device numbers",
        )));
      }
      device_li.push((disk.path.clone(), dev, byte));
    }
    Ok(Some(Self {
      cluster_uuid,
      data_dir: data_dir.to_owned(),
      device_li,
    }))
  }

  pub(crate) fn validate(&self, cfg: &DaemonCfg) -> Result<()> {
    if !cfg!(feature = "role-obj")
      || cfg.node.enabled_role_li != [NodeRole::Obj]
      || cfg.node.s3_enabled
      || cfg.node.dns_enabled == Some(true)
      || cfg.node.mail_enabled == Some(true)
      // Even an explicit object-only role would otherwise start a remote KV client.
      || !cfg.node.kv_peer_li.is_empty()
      || cfg.engine_li.iter().any(|engine| engine.enabled)
    {
      return Err(role_error());
    }
    // Siblings connect after core zero starts. Reject a missing endpoint
    // before core zero can initialize any volume.
    if cfg.engine.shared.worker_core_cnt > 1
      && cfg.node.peer_listen.is_none_or(|addr| addr.port() == 0)
    {
      return Err(Error::Invalid(String::from(
        "multi-core raw initialization requires a nonzero peer_listen port",
      )));
    }
    if cfg.engine.shared.data_dir.as_ref() != Some(&self.data_dir)
      || !cfg
        .node
        .nvme_li
        .iter()
        .map(|disk| &disk.path)
        .eq(self.device_li.iter().map(|(path, ..)| path))
    {
      return Err(Error::Invalid(String::from(
        "raw initialization catalog or ordered device paths changed",
      )));
    }
    Ok(())
  }

  pub(crate) fn validate_boot(&self, cfg: &DaemonCfg, roles: ResolvedRoles) -> Result<()> {
    let obj_only = ResolvedRoles {
      obj: true,
      ..Default::default()
    };
    if roles != obj_only {
      return Err(role_error());
    }
    self.validate(cfg)
  }
}

fn role_error() -> Error {
  Error::Invalid(String::from(
    "raw initialization requires explicit --roles obj with no other services",
  ))
}

fn parse_device(raw: &str) -> Result<(u64, u64)> {
  let invalid = || {
    Error::Invalid(String::from(
      "--init-raw-device requires a Linux block device major:minor:bytes with positive capacity",
    ))
  };
  let mut field = raw.split(':');
  let mut number = || {
    field
      .next()
      .filter(|part| part.bytes().all(|c| c.is_ascii_digit()))
      .and_then(|part| part.parse::<u64>().ok())
  };
  // Linux block device numbers have a 12-bit major and a 20-bit minor.
  let major = number()
    .filter(|n| (1..1 << 12).contains(n))
    .ok_or_else(invalid)?;
  let minor = number().filter(|n| *n < 1 << 20).ok_or_else(invalid)?;
  let byte = number().filter(|n| *n != 0).ok_or_else(invalid)?;
  if field.next().is_some() {
    return Err(invalid());
  }
  #[cfg(target_os = "linux")]
  {
    Ok((libc::makedev(major as u32, minor as u32), byte))
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = (major, minor, byte);
    Err(Error::Invalid(String::from(
      "raw initialization requires Linux block devices",
    )))
  }
}
