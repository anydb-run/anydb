//! File readers and section/TLS resolvers for multi-file directory configs (`P07`).

use std::{
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use clap_args::clap::ArgMatches;
use hio_conn::TlsMode;
use serde::de::DeserializeOwned;

use super::super::{
  EngineFileCfg,
  cli::{parse_addr, parse_bool, text},
  dir_types::{
    CompactDirCfg, CompactModuleCfg, CronDirCfg, CronModuleCfg, NodeDirCfg, ResolvedTlsCfg,
    S3DirCfg, S3ModuleCfg, TlsSectionCfg, ValkeyDirCfg, WorkerDirCfg, WorkerModuleCfg,
  },
  listener::probe_section_enabled,
  rt_to_invalid,
};
use crate::{
  config::cli::parse_tls_mode,
  error::{Error, Result},
  role::{
    DEFAULT_CRON_MAX_CONCURRENT, DEFAULT_CRON_REFRESH_MS, DEFAULT_CRON_TICK_MS,
    DEFAULT_WORKER_MAX_WORKERS, DEFAULT_WORKER_MEM_LIMIT_MB, DEFAULT_WORKER_REFRESH_MS,
    DEFAULT_WORKER_TIMEOUT_MS, S3UnsupportedFields, reject_unsupported_s3_fields,
  },
};

pub(super) fn invalid(msg: impl Into<String>) -> Error {
  Error::Invalid(msg.into())
}

/// Reads an optional NestedText file, treating only a missing file as absent.
///
/// # Errors
///
/// Returns [`Error::Invalid`] for every read failure other than `NotFound`,
/// including dangling symlinks, invalid UTF-8, and directory paths.
pub fn read_optional_nt_text(path: &Path, label: &str) -> Result<Option<String>> {
  match fs::read_to_string(path) {
    Ok(text) => Ok(Some(text)),
    Err(err) if err.kind() == ErrorKind::NotFound => match fs::symlink_metadata(path) {
      Ok(_) => Err(Error::Invalid(format!(
        "{label}: failed to read `{}`: dangling symlink",
        path.display()
      ))),
      Err(sym_err) if sym_err.kind() == ErrorKind::NotFound => Ok(None),
      Err(sym_err) => Err(Error::Invalid(format!(
        "{label}: failed to inspect `{}`: {sym_err}",
        path.display()
      ))),
    },
    Err(err) => Err(Error::Invalid(format!(
      "{label}: failed to read `{}`: {err}",
      path.display()
    ))),
  }
}

pub(super) fn parse_nt_text<T: DeserializeOwned>(text: &str, label: &str) -> Result<T> {
  serde_nt::from_str(text)
    .map_err(|err| Error::Invalid(format!("{label}: invalid NestedText config: {err}")))
}

pub(super) fn read_optional_nt<T: DeserializeOwned>(path: &Path, label: &str) -> Result<Option<T>> {
  let Some(text) = read_optional_nt_text(path, label)? else {
    return Ok(None);
  };
  parse_nt_text(&text, label).map(Some)
}

pub(super) fn check_dns_nt_text(text: &str) -> Result<bool> {
  let (enabled, has_fields, stripped) = probe_section_enabled(text, "dns.nt")?;
  #[cfg(feature = "dns")]
  let _ = anydb_dns_server::parse_dns_config(&stripped)
    .map_err(|err| invalid(format!("dns.nt: {err}")))?;
  #[cfg(not(feature = "dns"))]
  let _ = stripped;
  Ok(is_configured_section_enabled(enabled, has_fields))
}

pub(super) fn check_mail_nt_text(text: &str) -> Result<bool> {
  let (enabled, has_fields, stripped) = probe_section_enabled(text, "mail.nt")?;
  #[cfg(feature = "mail_send")]
  let _ = anydb_mail_server::parse_server_config(&stripped)
    .map_err(|err| invalid(format!("mail.nt: {err}")))?;
  #[cfg(not(feature = "mail_send"))]
  let _ = stripped;
  Ok(is_configured_section_enabled(enabled, has_fields))
}

pub(in crate::config) fn check_optional_section_text(text: &str, label: &str) -> Result<bool> {
  match label {
    "dns.nt" => check_dns_nt_text(text),
    "mail.nt" => check_mail_nt_text(text),
    _ => {
      let (enabled, has_fields, _) = probe_section_enabled(text, label)?;
      Ok(is_configured_section_enabled(enabled, has_fields))
    }
  }
}

pub(super) fn read_required_nt_file<T: DeserializeOwned>(
  path: &Path,
  conf_dir: &Path,
  label: &str,
) -> Result<T> {
  let text = match fs::read_to_string(path) {
    Ok(text) => text,
    Err(err) if err.kind() == ErrorKind::NotFound => match fs::symlink_metadata(path) {
      Ok(_) => {
        return Err(Error::Invalid(format!(
          "{label}: failed to read `{}`: dangling symlink",
          path.display()
        )));
      }
      Err(sym_err) if sym_err.kind() == ErrorKind::NotFound => {
        return Err(Error::Invalid(format!(
          "missing required `{label}` in configuration directory `{}`",
          conf_dir.display()
        )));
      }
      Err(sym_err) => {
        return Err(Error::Invalid(format!(
          "{label}: failed to inspect `{}`: {sym_err}",
          path.display()
        )));
      }
    },
    Err(err) => {
      return Err(Error::Invalid(format!(
        "{label}: failed to read `{}`: {err}",
        path.display()
      )));
    }
  };
  parse_nt_text(&text, label)
}

pub(super) const fn is_configured_section_enabled(enabled: Option<bool>, has_fields: bool) -> bool {
  match enabled {
    Some(flag) => flag,
    None => has_fields,
  }
}

pub(super) fn is_section_enabled(enabled: Option<bool>) -> bool {
  enabled.is_none_or(|flag| flag)
}

pub(super) fn cli_bool(matches: &ArgMatches, name: &str) -> Result<Option<bool>> {
  text(matches, name)
    .map(|raw| parse_bool(&raw, name))
    .transpose()
}

pub(super) fn resolve_node_tls(matches: &ArgMatches, node: &NodeDirCfg) -> Result<ResolvedTlsCfg> {
  let nested = node.tls.as_ref();
  if let (Some(a), Some(b)) = (
    node.tls_mode.as_deref(),
    nested.and_then(|tls| tls.mode.as_deref()),
  ) && !a.eq_ignore_ascii_case(b)
  {
    return Err(Error::Invalid(format!(
      "node.nt specifies conflicting tls_mode `{a}` and tls.mode `{b}`"
    )));
  }
  let pick = |cli: &str, ov: Option<&String>, base: Option<&String>| {
    text(matches, cli)
      .or_else(|| ov.cloned())
      .or_else(|| base.cloned())
  };
  let mode_str = pick(
    "tls-mode",
    nested.and_then(|t| t.mode.as_ref()),
    node.tls_mode.as_ref(),
  );
  let mode = mode_str
    .as_deref()
    .map(parse_tls_mode)
    .transpose()?
    .unwrap_or(TlsMode::Disabled);
  let cert = pick(
    "tls-cert",
    nested.and_then(|t| t.cert.as_ref()),
    node.tls_cert.as_ref(),
  )
  .map(PathBuf::from);
  let key = pick(
    "tls-key",
    nested.and_then(|t| t.key.as_ref()),
    node.tls_key.as_ref(),
  )
  .map(PathBuf::from);

  let merged = ResolvedTlsCfg { mode, cert, key };
  ResolvedTlsCfg::resolve_with(&merged, None, false, "node.nt").map_err(rt_to_invalid)
}

pub(super) fn resolve_section_tls(
  matches: &ArgMatches,
  tls: Option<&TlsSectionCfg>,
  tls_listen: Option<&str>,
  enabled: bool,
  node_tls: &ResolvedTlsCfg,
  prefix: &str,
) -> Result<Option<ResolvedTlsCfg>> {
  if !enabled {
    return Ok(None);
  }
  let has_tls_listen =
    text(matches, &format!("{prefix}-tls-listen")).is_some() || tls_listen.is_some();
  ResolvedTlsCfg::resolve_with(node_tls, tls, has_tls_listen, &format!("{prefix}.nt"))
    .map(Some)
    .map_err(rt_to_invalid)
}

pub(super) fn resolve_s3_section(
  matches: &ArgMatches,
  s3_opt: Option<&S3DirCfg>,
  node_tls: &ResolvedTlsCfg,
) -> Result<S3ModuleCfg> {
  let s3 = s3_opt.cloned().unwrap_or_default();
  if let (Some(a), Some(b)) = (s3.listen.as_deref(), s3.plain_listen.as_deref())
    && a.trim() != b.trim()
  {
    return Err(invalid(format!(
      "s3.nt specifies conflicting listen `{a}` and plain_listen `{b}`"
    )));
  }
  reject_unsupported_s3_fields(S3UnsupportedFields {
    tls_listen: s3.tls_listen.is_some(),
    tls_override: s3.tls.is_some(),
    region: s3.region.is_some(),
    inline_max_byte: s3.inline_max_byte.is_some(),
    pack_volume_byte: s3.pack_volume_byte.is_some(),
    storage_class_li: s3
      .storage_class_li
      .as_ref()
      .is_some_and(|li| !li.is_empty()),
  })?;
  let listen_src = if s3_opt.is_some() {
    "s3.nt listen"
  } else {
    "s3-listen"
  };
  let listen = text(matches, "s3-listen")
    .or(s3.listen)
    .or(s3.plain_listen)
    .map(|raw| parse_addr(raw, listen_src))
    .transpose()?;
  let domain_li = s3.virtual_host_domain_li.unwrap_or_default();
  if domain_li.len() > 1 {
    return Err(invalid(
      "s3.nt supports at most one virtual_host_domain_li entry",
    ));
  }
  if domain_li.iter().any(|domain| domain.trim().is_empty()) {
    return Err(invalid(
      "s3.nt virtual_host_domain_li entries must not be empty",
    ));
  }
  Ok(S3ModuleCfg {
    listen,
    tls_listen: None,
    tls: node_tls.clone(),
    region: None,
    virtual_host_domain_li: domain_li,
    inline_max_byte: None,
    pack_volume_byte: None,
    storage_class_li: Vec::new(),
  })
}

pub(super) fn resolve_compact_section(
  compact_opt: Option<&CompactDirCfg>,
) -> Result<CompactModuleCfg> {
  compact_opt
    .cloned()
    .unwrap_or_default()
    .resolve()
    .map_err(rt_to_invalid)
}

pub(super) fn resolve_worker_section(worker_opt: Option<&WorkerDirCfg>) -> Result<WorkerModuleCfg> {
  let raw = worker_opt.cloned().unwrap_or_default();
  let listen = raw
    .listen
    .map(|addr| parse_addr(addr, "worker.nt listen"))
    .transpose()?;
  let max_workers = raw.max_workers.unwrap_or(DEFAULT_WORKER_MAX_WORKERS);
  let mem_limit_mb = raw.mem_limit_mb.unwrap_or(DEFAULT_WORKER_MEM_LIMIT_MB);
  let timeout_ms = raw.timeout_ms.unwrap_or(DEFAULT_WORKER_TIMEOUT_MS);
  let refresh_ms = raw.refresh_ms.unwrap_or(DEFAULT_WORKER_REFRESH_MS);
  if max_workers == 0 || mem_limit_mb == 0 || timeout_ms == 0 || refresh_ms == 0 {
    return Err(invalid(
      "worker.nt max_workers, mem_limit_mb, timeout_ms, and refresh_ms must be > 0",
    ));
  }
  if mem_limit_mb.checked_mul(1024 * 1024).is_none() {
    return Err(invalid("worker.nt mem_limit_mb overflows byte limit"));
  }
  Ok(WorkerModuleCfg {
    listen,
    max_workers,
    mem_limit_mb,
    timeout_ms,
    refresh_ms,
  })
}

pub(super) fn resolve_cron_section(cron_opt: Option<&CronDirCfg>) -> Result<CronModuleCfg> {
  let cfg = cron_opt.cloned().unwrap_or_default();
  let tick_ms = cfg.tick_ms.unwrap_or(DEFAULT_CRON_TICK_MS);
  let max_concurrent = cfg.max_concurrent.unwrap_or(DEFAULT_CRON_MAX_CONCURRENT);
  let refresh_ms = cfg.refresh_ms.unwrap_or(DEFAULT_CRON_REFRESH_MS);
  if tick_ms == 0 || max_concurrent == 0 || refresh_ms == 0 {
    return Err(invalid(
      "cron.nt tick_ms, max_concurrent, and refresh_ms must be > 0",
    ));
  }
  Ok(CronModuleCfg {
    tick_ms,
    max_concurrent,
    refresh_ms,
  })
}

pub(super) fn valkey_dir_to_file(valkey: Option<&ValkeyDirCfg>, enabled: bool) -> EngineFileCfg {
  let Some(v) = valkey else {
    return EngineFileCfg {
      enabled: Some(enabled),
      ..EngineFileCfg::default()
    };
  };
  EngineFileCfg {
    enabled: Some(enabled),
    plain_listen: v.plain_listen.clone(),
    tls_listen: v.tls_listen.clone(),
  }
}
