//! `clap` grammar of the `anydb backup` subcommands.

use clap_args::clap::{Arg, ArgAction, Command};

/// Builds the `backup` subcommand tree.
#[must_use]
pub(crate) fn backup_cmd() -> Command {
  Command::new("backup")
    .about("Export backup roots, preflight a restore, and re-export upgraded roots")
    .subcommand_required(true)
    .subcommand(export_cmd())
    .subcommand(preflight_cmd())
    .subcommand(upgrade_cmd())
}

fn export_cmd() -> Command {
  Command::new("export")
    .about("Export one backup root manifest and its new immutable SST objects")
    .arg(
      path_arg(
        "spec",
        "PATH",
        "JSON or NestedText backup root manifest spec",
      )
      .required(true),
    )
    .arg(path_arg("out", "PATH", "Output manifest path").required(true))
    .arg(path_arg(
      "parent",
      "PATH",
      "Parent manifest of an incremental export",
    ))
    .arg(path_arg(
      "source-dir",
      "DIR",
      "Directory holding the immutable SST objects to publish",
    ))
    .arg(path_arg(
      "dest-dir",
      "DIR",
      "Directory that receives only objects missing from it",
    ))
    .arg(flag_arg(
      "json-out",
      "Write the manifest as JSON instead of the binary layout",
    ))
}

fn preflight_cmd() -> Command {
  Command::new("preflight-restore")
    .about("Validate one manifest against a restore target without writing state")
    .arg(path_arg("root", "PATH", "Binary, JSON, or NestedText manifest path").required(true))
    .args(env_arg_li())
    .arg(path_arg(
      "apply-plan-out",
      "PATH",
      "Write the validated restore plan as JSON",
    ))
}

fn upgrade_cmd() -> Command {
  Command::new("upgrade-reexport")
    .about("Upgrade one restorable manifest and re-export only new objects")
    .arg(path_arg("prev", "PATH", "Prior manifest path").required(true))
    .arg(path_arg("out", "PATH", "Output path of the upgraded manifest").required(true))
    .args(env_arg_li())
    .arg(
      number_arg(
        "next-format-ver",
        "N",
        "Format version of the upgraded manifest",
      )
      .required(true),
    )
    .arg(number_arg(
      "next-caps",
      "MASK",
      "Capability mask of the upgraded manifest, defaulting to the prior mask",
    ))
    .arg(number_arg("next-epoch", "N", "Root epoch of the upgraded manifest").required(true))
    .arg(
      number_arg(
        "next-ts",
        "N",
        "Consistent read timestamp of the upgraded manifest",
      )
      .required(true),
    )
    .arg(append_arg(
      "add-obj",
      "SHARD_ID:OBJ_KEY",
      "New immutable SST object to append to one shard; repeatable",
    ))
    .arg(path_arg(
      "source-dir",
      "DIR",
      "Directory holding the newly added SST objects",
    ))
    .arg(path_arg(
      "dest-dir",
      "DIR",
      "Directory that receives only objects missing from it",
    ))
    .arg(flag_arg(
      "json-out",
      "Write the manifest as JSON instead of the binary layout",
    ))
}

/// Arguments describing the restore environment of a preflight or upgrade.
fn env_arg_li() -> Vec<Arg> {
  vec![
    path_arg("env", "PATH", "JSON or NestedText restore environment file"),
    path_arg(
      "obj-dir",
      "DIR",
      "Directory whose existing object files satisfy the manifest",
    ),
    number_arg("reader-ver", "N", "Reader version performing the restore"),
    number_arg(
      "max-ver",
      "N",
      "Highest manifest format version the reader understands",
    ),
    number_arg(
      "caps",
      "MASK",
      "Supported capability mask, decimal or 0x hex",
    ),
    append_arg("dict-ver", "N", "Available dictionary version; repeatable"),
    append_arg("key-ref", "REF", "Available key reference; repeatable"),
  ]
}

fn path_arg(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id).long(id).value_name(value_name).help(help)
}

fn number_arg(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id).long(id).value_name(value_name).help(help)
}

fn append_arg(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id)
    .long(id)
    .value_name(value_name)
    .action(ArgAction::Append)
    .help(help)
}

fn flag_arg(id: &'static str, help: &'static str) -> Arg {
  Arg::new(id).long(id).action(ArgAction::SetTrue).help(help)
}
