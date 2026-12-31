//! `anydb backup` operations: backup root export, restore preflight, and
//! chained upgrade re-export.
//!
//! Every subcommand validates before committing: nothing is created, copied, or
//! replaced until the manifest, the parent chain, and the restore environment
//! have all been accepted, so a rejected request leaves the destination
//! directory and the output path untouched.

mod cmd;
pub mod manifest;

use std::{
  fs,
  io::{self, Write},
  path::{Component, Path, PathBuf},
};

use anydb_spi_type::SqlType;
use clap_args::clap::ArgMatches;
pub(crate) use cmd::backup_cmd;

use super::{flag, number, required_text, subcommand, text, text_li, write_set};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

fn invalid(message: impl Into<String>) -> Error {
  Error::Invalid(message.into())
}

/// Restore environment inputs shared by the preflight and upgrade commands.
#[derive(Debug, Clone, Default)]
pub struct EnvOpt {
  /// Restore environment file path.
  pub env: Option<PathBuf>,
  /// Directory of SST objects already present in the restore target.
  pub obj_dir: Option<PathBuf>,
  /// Reader version override.
  pub reader_ver: Option<u16>,
  /// Highest supported manifest format version override.
  pub max_ver: Option<u16>,
  /// Supported capability mask override.
  pub caps: Option<u64>,
  /// Additional available dictionary versions.
  pub dict_ver_li: Vec<u64>,
  /// Additional available key references.
  pub key_ref_li: Vec<String>,
}

/// Arguments of one backup root export.
#[derive(Debug, Clone, Default)]
pub struct ExportOpt {
  /// Manifest spec to export.
  pub spec: PathBuf,
  /// Output manifest path.
  pub out: PathBuf,
  /// Parent manifest of an incremental export.
  pub parent: Option<PathBuf>,
  /// Directory holding the immutable SST objects to publish.
  pub source_dir: Option<PathBuf>,
  /// Directory that receives only objects missing from it.
  pub dest_dir: Option<PathBuf>,
  /// Whether to write JSON instead of the binary layout.
  pub json_out: bool,
}

/// Arguments of one restore preflight.
#[derive(Debug, Clone, Default)]
pub struct PreflightOpt {
  /// Manifest to validate.
  pub root: PathBuf,
  /// Restore environment inputs.
  pub env: EnvOpt,
  /// Restore plan output path, written only after every check passes.
  pub plan_out: Option<PathBuf>,
}

/// Arguments of one upgrade re-export.
#[derive(Debug, Clone, Default)]
pub struct UpgradeOpt {
  /// Prior manifest to upgrade.
  pub prev: PathBuf,
  /// Output path of the upgraded manifest.
  pub out: PathBuf,
  /// Restore environment inputs.
  pub env: EnvOpt,
  /// Format version of the upgraded manifest.
  pub next_format_ver: u16,
  /// Capability mask of the upgraded manifest, defaulting to the prior mask.
  pub next_caps: Option<u64>,
  /// Root epoch of the upgraded manifest.
  pub next_epoch: u64,
  /// Consistent read timestamp of the upgraded manifest.
  pub next_ts: u64,
  /// New immutable SST objects appended to known shards.
  pub added_objs: Vec<(u64, Vec<String>)>,
  /// Directory holding the newly added SST objects.
  pub source_dir: Option<PathBuf>,
  /// Directory that receives only objects missing from it.
  pub dest_dir: Option<PathBuf>,
  /// Whether to write JSON instead of the binary layout.
  pub json_out: bool,
}

/// Outcome of one manifest export or upgrade re-export.
#[derive(Debug, Clone)]
pub struct ExportSummary {
  /// Manifest that was committed to the output path.
  pub root: manifest::BackupRootManifest,
  /// Immutable SST objects this export publishes.
  pub export_obj_li: Vec<String>,
  /// Objects actually copied into the destination directory.
  pub copied_obj_li: Vec<String>,
}

/// Runs one `anydb backup` subcommand.
pub fn run<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, args) = subcommand(matches)?;
  match name {
    "export" => run_export(args, cfg, out),
    "preflight-restore" => run_preflight(args, cfg, out),
    "upgrade-reexport" => run_upgrade(args, cfg, out),
    other => Err(invalid(format!("unknown backup subcommand `{other}`"))),
  }
}

fn run_export<W: Write>(args: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let opt = ExportOpt {
    spec: PathBuf::from(required_text(args, "spec")?),
    out: PathBuf::from(required_text(args, "out")?),
    parent: text(args, "parent").map(PathBuf::from),
    source_dir: text(args, "source-dir").map(PathBuf::from),
    dest_dir: text(args, "dest-dir").map(PathBuf::from),
    json_out: flag(args, "json-out"),
  };
  let out_text = opt.out.display().to_string();
  let summary = export_backup_root_to_path(&opt)?;
  let set = ResultSet::from_typed(
    &[
      ("root_epoch", SqlType::Int8),
      ("export_obj_cnt", SqlType::Int4),
      ("copied_obj_cnt", SqlType::Int4),
      ("out", SqlType::Text),
      ("status", SqlType::Text),
    ],
    vec![vec![
      Some(summary.root.root_epoch.to_string()),
      Some(summary.export_obj_li.len().to_string()),
      Some(summary.copied_obj_li.len().to_string()),
      Some(out_text),
      Some(String::from("ok")),
    ]],
  );
  write_set(out, cfg.format, &set)
}

fn run_preflight<W: Write>(args: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let opt = PreflightOpt {
    root: PathBuf::from(required_text(args, "root")?),
    env: env_opt(args)?,
    plan_out: text(args, "apply-plan-out").map(PathBuf::from),
  };
  let plan = preflight_restore_file(&opt)?;
  let set = ResultSet::from_typed(
    &[
      ("format_ver", SqlType::Int2),
      ("cap_mask", SqlType::Int8),
      ("root_epoch", SqlType::Int8),
      ("consistent_read_ts", SqlType::Int8),
      ("shard_cnt", SqlType::Int4),
      ("obj_cnt", SqlType::Int4),
      ("status", SqlType::Text),
    ],
    vec![vec![
      Some(plan.format_ver.to_string()),
      Some(plan.cap_mask.to_string()),
      Some(plan.root_epoch.to_string()),
      Some(plan.consistent_read_ts.to_string()),
      Some(plan.shard_li.len().to_string()),
      Some(plan.obj_li.len().to_string()),
      Some(String::from("ok")),
    ]],
  );
  write_set(out, cfg.format, &set)
}

fn run_upgrade<W: Write>(args: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let out_text = required_text(args, "out")?.to_owned();
  let opt = UpgradeOpt {
    prev: PathBuf::from(required_text(args, "prev")?),
    out: PathBuf::from(out_text.as_str()),
    env: env_opt(args)?,
    next_format_ver: u16_arg(args, "next-format-ver")?
      .ok_or_else(|| invalid("missing `--next-format-ver`"))?,
    next_caps: mask_arg(args, "next-caps")?,
    next_epoch: number(args, "next-epoch")?.ok_or_else(|| invalid("missing `--next-epoch`"))?,
    next_ts: number(args, "next-ts")?.ok_or_else(|| invalid("missing `--next-ts`"))?,
    added_objs: add_obj_li(args)?,
    source_dir: text(args, "source-dir").map(PathBuf::from),
    dest_dir: text(args, "dest-dir").map(PathBuf::from),
    json_out: flag(args, "json-out"),
  };
  let summary = upgrade_and_reexport_file(&opt)?;
  let set = ResultSet::from_typed(
    &[
      ("format_ver", SqlType::Int2),
      ("root_epoch", SqlType::Int8),
      ("parent_root_epoch", SqlType::Int8),
      ("export_obj_cnt", SqlType::Int4),
      ("copied_obj_cnt", SqlType::Int4),
      ("out", SqlType::Text),
      ("status", SqlType::Text),
    ],
    vec![vec![
      Some(summary.root.format_ver.to_string()),
      Some(summary.root.root_epoch.to_string()),
      summary
        .root
        .parent_root_epoch
        .map(|epoch| epoch.to_string()),
      Some(summary.export_obj_li.len().to_string()),
      Some(summary.copied_obj_li.len().to_string()),
      Some(out_text),
      Some(String::from("ok")),
    ]],
  );
  write_set(out, cfg.format, &set)
}

fn env_opt(args: &ArgMatches) -> Result<EnvOpt> {
  let mut dict_ver_li = Vec::new();
  for value in text_li(args, "dict-ver") {
    let ver = value
      .parse::<u64>()
      .map_err(|_| invalid(format!("invalid `--dict-ver` value `{value}`")))?;
    dict_ver_li.push(ver);
  }
  Ok(EnvOpt {
    env: text(args, "env").map(PathBuf::from),
    obj_dir: text(args, "obj-dir").map(PathBuf::from),
    reader_ver: u16_arg(args, "reader-ver")?,
    max_ver: u16_arg(args, "max-ver")?,
    caps: mask_arg(args, "caps")?,
    dict_ver_li,
    key_ref_li: text_li(args, "key-ref"),
  })
}

fn u16_arg(args: &ArgMatches, id: &str) -> Result<Option<u16>> {
  let Some(value) = args.get_one::<String>(id) else {
    return Ok(None);
  };
  let parsed = value
    .parse::<u16>()
    .map_err(|_| invalid(format!("invalid `{id}` value `{value}`")))?;
  Ok(Some(parsed))
}

fn mask_arg(args: &ArgMatches, id: &str) -> Result<Option<u64>> {
  let Some(value) = args.get_one::<String>(id) else {
    return Ok(None);
  };
  Ok(Some(parse_mask(value)?))
}

fn parse_mask(raw: &str) -> Result<u64> {
  let text = raw.trim();
  let parsed = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
    Some(hex) => u64::from_str_radix(hex, 16),
    None => text.parse::<u64>(),
  };
  parsed.map_err(|_| invalid(format!("invalid capability mask `{raw}`")))
}

fn add_obj_li(args: &ArgMatches) -> Result<Vec<(u64, Vec<String>)>> {
  let mut grouped: Vec<(u64, Vec<String>)> = Vec::new();
  for raw in text_li(args, "add-obj") {
    let Some((shard, obj)) = raw.split_once(':') else {
      return Err(invalid(format!(
        "`--add-obj` value `{raw}` must be SHARD_ID:OBJ_KEY"
      )));
    };
    let shard_id = shard
      .trim()
      .parse::<u64>()
      .map_err(|_| invalid(format!("invalid shard id in `--add-obj` `{raw}`")))?;
    if obj.is_empty() {
      return Err(invalid(format!(
        "missing object key in `--add-obj` `{raw}`"
      )));
    }
    match grouped.iter_mut().find(|(saved, _)| *saved == shard_id) {
      Some((_, obj_li)) => obj_li.push(obj.to_owned()),
      None => grouped.push((shard_id, vec![obj.to_owned()])),
    }
  }
  Ok(grouped)
}

/// Validates one exported manifest and its optional parent chain.
fn validate_export(
  root: &manifest::BackupRootManifest,
  prev: Option<&manifest::BackupRootManifest>,
) -> Result<()> {
  if root.format_ver == 0 {
    return Err(invalid("backup root format version is zero"));
  }
  if root.min_reader_ver == 0 || root.min_reader_ver > root.format_ver {
    return Err(invalid("backup root min_reader_ver is out of range"));
  }
  if root.consistent_read_ts == 0 {
    return Err(invalid("backup root consistent_read_ts is zero"));
  }
  if root.consistent_read_ts > manifest::TSO_ORDER_MASK {
    return Err(invalid(
      "backup root consistent_read_ts exceeds the 63-bit LSN window",
    ));
  }
  if root.shard_li.is_empty() {
    return Err(invalid("backup root shard list is empty"));
  }
  for (index, span) in root.shard_li.iter().enumerate() {
    if root.shard_li[..index]
      .iter()
      .any(|earlier| earlier.shard_id == span.shard_id)
    {
      return Err(invalid(format!(
        "backup root lists shard {} twice",
        span.shard_id
      )));
    }
    let replay_ceiling = span
      .wal_flushed_seq
      .checked_add(1)
      .ok_or_else(|| invalid("shard backup wal log gap"))?;
    if span.wal_retained_min_seq > span.wal_replay_start_seq
      || span.wal_replay_start_seq > replay_ceiling
    {
      return Err(invalid(format!(
        "shard {} backup wal log gap: retained {} replay {} flushed {}",
        span.shard_id, span.wal_retained_min_seq, span.wal_replay_start_seq, span.wal_flushed_seq
      )));
    }
    for obj in &span.sst_obj_li {
      let _ = object_rel_path(obj)?;
    }
  }
  if root.catalog.key_ref.trim().is_empty() {
    return Err(invalid("backup root key reference is empty"));
  }
  let phys_ceiling = root
    .catalog
    .next_phys_table_id
    .max(root.catalog.next_phys_index_id);
  for id in &root.catalog.preserved_phys_id_li {
    if *id <= 0 || *id >= phys_ceiling {
      return Err(invalid(format!(
        "backup root preserved physical id {id} is out of range"
      )));
    }
  }
  if let Some(prev) = prev {
    if root.parent_root_epoch != Some(prev.root_epoch) {
      return Err(invalid(format!(
        "backup root parent_root_epoch must equal the parent epoch {}",
        prev.root_epoch
      )));
    }
    if root.root_epoch <= prev.root_epoch {
      return Err(invalid(format!(
        "backup root root_epoch must be greater than the parent epoch {}",
        prev.root_epoch
      )));
    }
    if root.cluster_id != prev.cluster_id || root.keyspace_id != prev.keyspace_id {
      return Err(invalid(
        "backup root cluster and keyspace must match the parent root",
      ));
    }
  }
  Ok(())
}

/// Builds the restore environment from a file plus explicit overrides.
fn build_env(opt: &EnvOpt) -> Result<manifest::RestoreEnv> {
  let mut env = manifest::load_env(opt.env.as_deref())?;
  if let Some(reader_ver) = opt.reader_ver {
    env.reader_ver = reader_ver;
  }
  if let Some(max_ver) = opt.max_ver {
    env.max_supported_ver = max_ver;
  }
  if let Some(caps) = opt.caps {
    env.supported_caps = caps;
  }
  for ver in &opt.dict_ver_li {
    if !env.available_dicts.contains(ver) {
      env.available_dicts.push(*ver);
    }
  }
  for key in &opt.key_ref_li {
    if !env.available_keys.iter().any(|saved| saved == key) {
      env.available_keys.push(key.clone());
    }
  }
  if let Some(dir) = opt.obj_dir.as_deref() {
    for obj in scan_obj_dir(dir)? {
      if !env.available_objs.iter().any(|saved| saved == &obj) {
        env.available_objs.push(obj);
      }
    }
  }
  Ok(env)
}

/// Lists every object file below `dir` by its slash-separated relative path.
fn scan_obj_dir(dir: &Path) -> Result<Vec<String>> {
  let meta = fs::metadata(dir).map_err(|err| {
    invalid(format!(
      "object directory `{}` is unavailable: {err}",
      dir.display()
    ))
  })?;
  if !meta.is_dir() {
    return Err(invalid(format!(
      "object path `{}` is not a directory",
      dir.display()
    )));
  }
  let mut out = Vec::new();
  walk_obj_dir(dir, dir, &mut out)?;
  out.sort();
  Ok(out)
}

fn walk_obj_dir(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<()> {
  for entry in fs::read_dir(dir)? {
    let entry = entry?;
    let path = entry.path();
    let file_type = entry.file_type()?;
    if file_type.is_dir() {
      walk_obj_dir(root, &path, out)?;
    } else if file_type.is_file() {
      let rel = path.strip_prefix(root).map_err(|_| {
        invalid(format!(
          "object path `{}` is outside the root",
          path.display()
        ))
      })?;
      out.push(rel.to_string_lossy().replace('\\', "/"));
    }
  }
  Ok(())
}

/// Resolves one object key into a relative path that stays inside a directory.
fn object_rel_path(key: &str) -> Result<PathBuf> {
  if key.is_empty() {
    return Err(invalid("object key is empty"));
  }
  let path = Path::new(key);
  if path.is_absolute() {
    return Err(invalid(format!(
      "object key `{key}` must be a relative path"
    )));
  }
  for component in path.components() {
    match component {
      Component::Normal(_) | Component::CurDir => {}
      _ => {
        return Err(invalid(format!(
          "object key `{key}` escapes the object directory"
        )));
      }
    }
  }
  Ok(path.to_path_buf())
}

/// Buffer size used when streaming object files.
const COPY_BUF_LEN: usize = 64 * 1024;

/// Copies the objects missing from `dest_dir`, never overwriting an existing one.
///
/// Every source object is verified before the first copy, so a missing object
/// leaves the destination directory untouched. An existing destination object
/// is only accepted when it is a regular file whose length and streamed
/// content match the source; a truncated or corrupted leftover fails the copy
/// instead of being silently skipped.
fn copy_objects(source_dir: &Path, dest_dir: &Path, obj_li: &[String]) -> Result<Vec<String>> {
  let mut pending = Vec::new();
  for key in obj_li {
    let rel = object_rel_path(key)?;
    let source = source_dir.join(&rel);
    if !source.is_file() {
      return Err(invalid(format!(
        "source object `{key}` is missing in `{}`",
        source_dir.display()
      )));
    }
    let dest = dest_dir.join(&rel);
    match fs::symlink_metadata(&dest) {
      Ok(_) => verify_existing_object(key, &source, &dest)?,
      Err(err) if err.kind() == io::ErrorKind::NotFound => {
        pending.push((key.clone(), source, dest));
      }
      Err(err) => return Err(Error::Io(err)),
    }
  }
  let mut copied = Vec::new();
  for (key, source, dest) in pending {
    manifest::write_atomic_file(&dest, &source)?;
    copied.push(key);
  }
  Ok(copied)
}

/// Verifies that an existing destination object matches its source exactly.
fn verify_existing_object(key: &str, source: &Path, dest: &Path) -> Result<()> {
  let meta = fs::symlink_metadata(dest).map_err(|err| {
    invalid(format!(
      "existing object `{key}` at `{}` is unavailable: {err}",
      dest.display()
    ))
  })?;
  if !meta.is_file() {
    return Err(invalid(format!(
      "existing object `{key}` at `{}` is not a regular file",
      dest.display()
    )));
  }
  let source_meta = fs::metadata(source)?;
  if meta.len() != source_meta.len() {
    return Err(invalid(format!(
      "existing object `{key}` at `{}` has length {} but the source has length {}",
      dest.display(),
      meta.len(),
      source_meta.len()
    )));
  }
  let mut source_file = io::BufReader::with_capacity(COPY_BUF_LEN, fs::File::open(source)?);
  let mut dest_file = io::BufReader::with_capacity(COPY_BUF_LEN, fs::File::open(dest)?);
  let mut source_buf = [0u8; COPY_BUF_LEN];
  let mut dest_buf = [0u8; COPY_BUF_LEN];
  loop {
    let source_len = read_chunk(&mut source_file, &mut source_buf)?;
    let dest_len = read_chunk(&mut dest_file, &mut dest_buf)?;
    if source_len != dest_len || source_buf[..source_len] != dest_buf[..dest_len] {
      return Err(invalid(format!(
        "existing object `{key}` at `{}` does not match its source content",
        dest.display()
      )));
    }
    if source_len == 0 {
      break;
    }
  }
  Ok(())
}

/// Fills `buf` with up to its length until the reader ends or the buffer is full.
fn read_chunk(reader: &mut impl io::Read, buf: &mut [u8]) -> Result<usize> {
  let mut filled = 0;
  while filled < buf.len() {
    let read_len = reader.read(&mut buf[filled..])?;
    if read_len == 0 {
      break;
    }
    filled += read_len;
  }
  Ok(filled)
}

/// Verifies that every object exists in `source_dir` without copying anything.
fn verify_source_objs(source_dir: &Path, obj_li: &[String]) -> Result<()> {
  for key in obj_li {
    let rel = object_rel_path(key)?;
    let source = source_dir.join(&rel);
    if !source.is_file() {
      return Err(invalid(format!(
        "source object `{key}` is missing in `{}`",
        source_dir.display()
      )));
    }
  }
  Ok(())
}

/// Returns the objects an export or upgrade has to publish and the ones copied.
fn publish_objects(
  source_dir: Option<&Path>,
  dest_dir: Option<&Path>,
  obj_li: &[String],
) -> Result<Vec<String>> {
  match (source_dir, dest_dir) {
    (Some(source_dir), Some(dest_dir)) => copy_objects(source_dir, dest_dir, obj_li),
    (Some(source_dir), None) => {
      verify_source_objs(source_dir, obj_li)?;
      Ok(Vec::new())
    }
    (None, Some(_)) => Err(invalid(
      "`--source-dir` is required together with `--dest-dir`",
    )),
    (None, None) => Ok(Vec::new()),
  }
}

/// Exports one manifest, publishes only its new objects, then writes `--out`.
pub fn export_backup_root_to_path(opt: &ExportOpt) -> Result<ExportSummary> {
  let root = manifest::load_manifest(&opt.spec)?;
  let prev = match opt.parent.as_deref() {
    Some(path) => Some(manifest::load_manifest(path)?),
    None => None,
  };
  validate_export(&root, prev.as_ref())?;
  let encoded = if opt.json_out {
    manifest::encode_manifest_json(&root)?
  } else {
    root.encode()?
  };
  let export_obj_li = root.incremental_export_objs(prev.as_ref());
  let copied_obj_li = publish_objects(
    opt.source_dir.as_deref(),
    opt.dest_dir.as_deref(),
    &export_obj_li,
  )?;
  manifest::write_atomic_bytes(&opt.out, &encoded)?;
  Ok(ExportSummary {
    root,
    export_obj_li,
    copied_obj_li,
  })
}

/// Validates one manifest and optionally writes the restore plan.
///
/// The plan file is created only after every check passed, so a rejected
/// restore leaves no file and no directory behind.
pub fn preflight_restore_file(opt: &PreflightOpt) -> Result<manifest::RestorePlan> {
  let root = manifest::load_manifest(&opt.root)?;
  let env = build_env(&opt.env)?;
  let plan = manifest::preflight_restore(&root, &env)?;
  if let Some(path) = opt.plan_out.as_deref() {
    let mut text = sonic_rs::to_string_pretty(&plan)?;
    text.push('\n');
    manifest::write_atomic_bytes(path, text.as_bytes())?;
  }
  Ok(plan)
}

/// Upgrades one restorable manifest, publishes only new objects, then writes `--out`.
pub fn upgrade_and_reexport_file(opt: &UpgradeOpt) -> Result<ExportSummary> {
  let prev = manifest::load_manifest(&opt.prev)?;
  let env = build_env(&opt.env)?;
  let next_caps = opt.next_caps.unwrap_or(prev.cap_mask);
  let next = manifest::upgrade_and_reexport(
    &prev,
    &env,
    manifest::BackupRootUpgrade {
      format_ver: opt.next_format_ver,
      cap_mask: next_caps,
      root_epoch: opt.next_epoch,
      consistent_read_ts: opt.next_ts,
      added_objs: &opt.added_objs,
    },
  )?;
  let encoded = if opt.json_out {
    manifest::encode_manifest_json(&next)?
  } else {
    next.encode()?
  };
  let export_obj_li = next.incremental_export_objs(Some(&prev));
  let copied_obj_li = publish_objects(
    opt.source_dir.as_deref(),
    opt.dest_dir.as_deref(),
    &export_obj_li,
  )?;
  manifest::write_atomic_bytes(&opt.out, &encoded)?;
  Ok(ExportSummary {
    root: next,
    export_obj_li,
    copied_obj_li,
  })
}
