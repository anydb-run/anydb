//! Command-line grammar and global configuration resolution.

use std::{
  env::{self, VarError},
  ffi::OsString,
  fs,
  io::{self, Write},
  path::Path,
};

use clap_args::{
  ArgAction,
  clap::{Arg, ArgMatches, Command, parser::ValueSource},
};

use crate::{
  cfg::{
    CliFileCfg, DEFAULT_HOST, DEFAULT_KEYSPACE_PREFIX, DEFAULT_PORT, DEFAULT_USER, GlobalCfg,
    OutputFormat, SslMode, parse_duration_ms,
  },
  command::{
    backup::backup_cmd, cache_cmd::cache_cmd, pool_cmd::pool_cmd, token_cmd::token_cmd,
    witness_cmd::witness_cmd, worker_cmd::worker_cmd,
  },
  error::{Error, Result},
};

/// Program name passed to `clap`.
pub const PROJECT: &str = "anydb";
/// Version reported by `-v`.
pub const VERSION: [u64; 3] = [0, 1, 2];
/// Environment variable read for the login password.
pub const PASSWORD_ENV: &str = "PGPASSWORD";

/// Parses the process arguments, returning `None` after help or version.
pub fn parse_arg() -> Option<ArgMatches> {
  parse_arg_checked().ok().flatten()
}

/// Parses the process arguments and propagates stdout write/flush errors from
/// early `--help`, `--version`, or `--vv` handling.
pub fn parse_arg_checked() -> Result<Option<ArgMatches>> {
  let stdout = io::stdout();
  let mut out = stdout.lock();
  parse_arg_from(env::args_os(), &mut out)
}

/// Parses `arg_li` and writes early `--help`, `--version`, or `--vv` output to
/// `out`, propagating stdout write and flush errors.
pub fn parse_arg_from<W: Write>(
  arg_li: impl IntoIterator<Item = OsString>,
  out: &mut W,
) -> Result<Option<ArgMatches>> {
  let arg_li = rewrite_usage_user_args(arg_li);
  let cmd = configure_cmd(
    Command::new(PROJECT)
      .disable_version_flag(true)
      .disable_help_flag(true)
      .arg(
        Arg::new("version")
          .short('v')
          .long("version")
          .action(ArgAction::SetTrue),
      )
      .arg(Arg::new("vv").long("vv").action(ArgAction::SetTrue))
      .arg(
        Arg::new("help")
          .short('h')
          .long("help")
          .action(ArgAction::SetTrue),
      ),
  );
  if let Ok(matches) = cmd
    .clone()
    .ignore_errors(true)
    .try_get_matches_from(arg_li.clone())
  {
    if matches.get_flag("help") {
      cmd.clone().write_help(out)?;
      return Ok(None);
    }
    if matches.get_flag("version") {
      write_version_line(
        out,
        &format!("{}.{}.{}", VERSION[0], VERSION[1], VERSION[2]),
      )?;
      return Ok(None);
    }
    if matches.get_flag("vv") {
      write_version_line(
        out,
        &format!("ver:{}.{}.{}", VERSION[0], VERSION[1], VERSION[2]),
      )?;
      return Ok(None);
    }
  }
  let matches = cmd.get_matches_from(arg_li);
  Ok(Some(matches))
}

fn write_version_line<W: Write>(out: &mut W, line: &str) -> io::Result<()> {
  out.write_all(line.as_bytes())?;
  out.write_all(b"\n")?;
  out.flush()
}

/// Rewrites `--user <id>` after `usage`/`billing` into the local filter flag.
fn rewrite_usage_user_args(arg_li: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
  let mut out = Vec::new();
  let mut in_usage = false;
  let mut iter = arg_li.into_iter().peekable();
  while let Some(arg) = iter.next() {
    let text = arg.to_string_lossy();
    if matches!(text.as_ref(), "usage" | "billing") {
      in_usage = true;
      out.push(arg);
      continue;
    }
    if in_usage && text == "--user" {
      let numeric = iter
        .peek()
        .and_then(|next| next.to_str())
        .is_some_and(|next| next.parse::<u64>().is_ok());
      if numeric {
        out.push(OsString::from("--user-id"));
        continue;
      }
    }
    if in_usage
      && let Some(value) = text.strip_prefix("--user=")
      && value.parse::<u64>().is_ok()
    {
      out.push(OsString::from(format!("--user-id={value}")));
      continue;
    }
    out.push(arg);
  }
  out
}

/// Builds the complete command tree.
pub fn configure_cmd(cmd: Command) -> Command {
  let mut cmd = cmd
    .about("anydb interactive shell and multi-org operations CLI")
    .args(global_arg_li())
    .subcommand(shell_cmd())
    .subcommand(org_cmd())
    .subcommand(database_cmd())
    .subcommand(role_cmd())
    .subcommand(repl_cmd())
    .subcommand(usage_cmd())
    .subcommand(billing_cmd())
    .subcommand(doctor_cmd())
    .subcommand(worker_cmd())
    .subcommand(pool_cmd())
    .subcommand(cache_cmd())
    .subcommand(witness_cmd())
    .subcommand(token_cmd())
    .subcommand(backup_cmd())
    .subcommand(init_cmd())
    .subcommand(recover_root_cmd());
  install_sub_help(&mut cmd);
  cmd
}

/// Adds an explicit `--help` action to every subcommand.
///
/// `clap_args` disables the automatic help flag on the root command, and that
/// setting reaches the child commands, so each nested command gets its own
/// help action here.
fn install_sub_help(cmd: &mut Command) {
  for sub in cmd.get_subcommands_mut() {
    *sub = sub.clone().disable_help_flag(true).arg(
      Arg::new("sub-help")
        .short('h')
        .long("help")
        .action(ArgAction::Help)
        .help("Print help"),
    );
    install_sub_help(sub);
  }
}

/// Loads a `.nt` configuration file, or the empty default.
pub fn load_file_cfg(path: Option<&Path>) -> Result<CliFileCfg> {
  let Some(path) = path else {
    return Ok(CliFileCfg::default());
  };
  let text = fs::read_to_string(path)?;
  Ok(serde_nt::from_str(&text)?)
}

/// Resolves every global value using CLI > environment > file > default.
pub fn build_cfg(matches: &ArgMatches, file: CliFileCfg) -> Result<GlobalCfg> {
  let host = cli_text(matches, "host")
    .or(file.host)
    .unwrap_or_else(|| String::from(DEFAULT_HOST));
  let port = match cli_text(matches, "port") {
    Some(value) => value
      .parse::<u16>()
      .map_err(|_| Error::Invalid(format!("invalid port `{value}`")))?,
    None => file.port.unwrap_or(DEFAULT_PORT),
  };
  let user = cli_text(matches, "user")
    .or(file.user)
    .unwrap_or_else(|| String::from(DEFAULT_USER));
  let password = match cli_text(matches, "password") {
    Some(value) => value,
    None => match env_password()? {
      Some(value) => value,
      None => file.password.unwrap_or_default(),
    },
  };
  let database = cli_text(matches, "database").or(file.database);
  let org = cli_text(matches, "org").or(file.org);
  let keyspace_value = cli_text(matches, "keyspace-prefix").or(file.keyspace_prefix);
  let keyspace_prefix_explicit = keyspace_value.is_some();
  let keyspace_prefix = keyspace_value.unwrap_or_else(|| String::from(DEFAULT_KEYSPACE_PREFIX));
  // CLI switches win over the file, and `--no-tls` wins over `--sslmode`.
  let sslmode = if matches.get_flag("no-tls") {
    SslMode::Disable
  } else if let Some(value) = cli_text(matches, "sslmode") {
    value.parse()?
  } else if file.no_tls.unwrap_or(false) {
    SslMode::Disable
  } else {
    file.sslmode.unwrap_or_default()
  };
  let format = match cli_text(matches, "format") {
    Some(value) => value.parse()?,
    None => file.format.unwrap_or(OutputFormat::Table),
  };
  let default_org_timeout = match file.default_org_timeout {
    Some(value) => Some(parse_duration_ms(&value).map_err(|err| Error::Invalid(err.to_string()))?),
    None => None,
  };
  Ok(GlobalCfg {
    host,
    port,
    user,
    password,
    database,
    org,
    keyspace_prefix,
    keyspace_prefix_explicit,
    sslmode,
    format,
    default_org_timeout,
  })
}

fn env_password() -> Result<Option<String>> {
  match env::var(PASSWORD_ENV) {
    Ok(value) if value.is_empty() => Ok(None),
    Ok(value) => Ok(Some(value)),
    Err(VarError::NotPresent) => Ok(None),
    // Never include the invalid bytes in the error message.
    Err(VarError::NotUnicode(_)) => Err(Error::Invalid(format!(
      "{PASSWORD_ENV} contains invalid UTF-8"
    ))),
  }
}

fn cli_text(matches: &ArgMatches, id: &str) -> Option<String> {
  if matches.value_source(id) != Some(ValueSource::CommandLine) {
    return None;
  }
  matches
    .get_one::<String>(id)
    .filter(|value| !value.is_empty())
    .cloned()
}

fn global_arg_li() -> Vec<Arg> {
  vec![
    text_arg("host", "HOST", "PostgreSQL host name or address"),
    text_arg("port", "PORT", "PostgreSQL port"),
    text_arg("user", "USER", "Login role, optionally role@org"),
    text_arg(
      "password",
      "PASSWORD",
      "Login password (falls back to PGPASSWORD)",
    ),
    text_arg("database", "DATABASE", "Requested database"),
    text_arg("org", "ORG", "Org selected for the session"),
    Arg::new("keyspace-prefix")
      .long("keyspace-prefix")
      .value_name("PREFIX")
      .global(true)
      .help("Keyspace prefix sent in PostgreSQL startup messages"),
    Arg::new("sslmode")
      .long("sslmode")
      .value_name("MODE")
      .global(true)
      .value_parser([
        "disable",
        "allow",
        "prefer",
        "require",
        "verify-ca",
        "verify-full",
      ])
      .help("Transport security mode"),
    Arg::new("no-tls")
      .long("no-tls")
      .global(true)
      .action(ArgAction::SetTrue)
      .help("Force a plaintext connection"),
    Arg::new("format")
      .long("format")
      .value_name("FORMAT")
      .global(true)
      .value_parser(["table", "json", "csv"])
      .help("Result layout"),
    text_arg("config", "PATH", "NestedText configuration file"),
  ]
}

fn text_arg(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id)
    .long(id)
    .value_name(value_name)
    .global(true)
    .help(help)
}

fn name_arg() -> Arg {
  Arg::new("name")
    .value_name("NAME")
    .required(true)
    .help("Object name")
}

fn shell_cmd() -> Command {
  Command::new("shell")
    .about("Connect to anydbd or PostgreSQL and run SQL")
    .arg(
      Arg::new("command")
        .short('c')
        .long("command")
        .value_name("SQL")
        .action(ArgAction::Append)
        .help("Execute one statement and exit"),
    )
}

fn org_cmd() -> Command {
  Command::new("org")
    .about("Manage orgs")
    .subcommand_required(true)
    .subcommand(
      Command::new("create")
        .about("Create one org")
        .arg(name_arg())
        .arg(if_not_exists_arg())
        .arg(max_conn_arg())
        .arg(require_tls_arg())
        .args(timeout_arg_li()),
    )
    .subcommand(Command::new("list").about("List orgs known to the usage view"))
    .subcommand(
      Command::new("drop")
        .about("Drop one org")
        .arg(name_arg())
        .arg(cascade_arg()),
    )
    .subcommand(
      Command::new("set-timeout")
        .about("Update org timeout caps")
        .arg(name_arg())
        .args(timeout_arg_li()),
    )
    .subcommand(
      Command::new("set-tls")
        .about("Require or release TLS for one org")
        .arg(name_arg())
        .arg(
          Arg::new("tls")
            .value_name("MODE")
            .required(true)
            .value_parser(["require", "disable"])
            .help("Org TLS policy"),
        ),
    )
}

fn database_cmd() -> Command {
  Command::new("database")
    .about("Manage databases inside the current org")
    .subcommand_required(true)
    .subcommand(
      Command::new("create")
        .about("Create one database")
        .arg(name_arg())
        .arg(max_conn_arg())
        .args(timeout_arg_li()),
    )
    .subcommand(
      Command::new("alter")
        .about("Update database timeout caps or connection limit")
        .arg(name_arg())
        .arg(max_conn_arg())
        .args(reset_arg_li())
        .args(timeout_arg_li()),
    )
    .subcommand(Command::new("list").about("List databases"))
}

fn role_cmd() -> Command {
  Command::new("role")
    .about("Manage org-scoped roles")
    .subcommand_required(true)
    .subcommand(
      Command::new("create")
        .about("Create one role")
        .arg(name_arg())
        .arg(login_arg())
        .arg(superuser_arg())
        .arg(replication_arg())
        .arg(password_arg())
        .arg(conn_limit_arg())
        .args(timeout_arg_li()),
    )
    .subcommand(
      Command::new("alter")
        .about("Update role timeout caps or connection limit")
        .arg(name_arg())
        .arg(conn_limit_arg())
        .args(reset_arg_li())
        .args(timeout_arg_li()),
    )
    .subcommand(Command::new("list").about("List roles"))
    .subcommand(Command::new("drop").about("Drop one role").arg(name_arg()))
}

fn repl_cmd() -> Command {
  Command::new("repl")
    .about("Inspect logical replication and verify table sync")
    .subcommand_required(true)
    .subcommand(Command::new("pub-list").about("List publications"))
    .subcommand(Command::new("sub-list").about("List subscriptions"))
    .subcommand(Command::new("slot-status").about("List replication slots"))
    .subcommand(
      Command::new("verify-sync")
        .about("Compare chunked table hashes between a source and a target")
        .arg(
          Arg::new("table")
            .long("table")
            .value_name("RELATION")
            .action(ArgAction::Append)
            .help("Relation to compare"),
        )
        .arg(
          Arg::new("pk")
            .long("pk")
            .value_name("COLUMN")
            .action(ArgAction::Append)
            .help("Primary key column, repeatable or comma separated"),
        )
        .arg(
          Arg::new("chunk")
            .long("chunk")
            .value_name("ROWS")
            .help("Rows per comparison chunk"),
        )
        .args(target_arg_li()),
    )
}

fn usage_cmd() -> Command {
  Command::new("usage")
    .about("Show metered usage")
    .subcommand_required(true)
    .subcommand(
      Command::new("org")
        .about("Show org usage")
        .arg(org_id_arg()),
    )
    .subcommand(
      Command::new("database")
        .about("Show database usage")
        .arg(org_id_arg()),
    )
    .subcommand(
      Command::new("user")
        .about("Show per-user usage")
        .arg(org_id_arg())
        .arg(usage_user_arg()),
    )
}

fn billing_cmd() -> Command {
  Command::new("billing")
    .about("Show billing views")
    .subcommand_required(true)
    .subcommand(
      Command::new("current")
        .about("Show the current billing period")
        .arg(limit_arg())
        .arg(org_id_arg()),
    )
    .subcommand(
      Command::new("user")
        .about("Show per-user usage")
        .arg(limit_arg())
        .arg(org_id_arg())
        .arg(usage_user_arg()),
    )
    .subcommand(
      Command::new("hourly")
        .about("Show hourly billing buckets")
        .arg(limit_arg())
        .arg(org_id_arg()),
    )
    .subcommand(
      Command::new("daily")
        .about("Show daily billing buckets")
        .arg(limit_arg())
        .arg(org_id_arg()),
    )
    .subcommand(
      Command::new("export")
        .about("Export one billing view to CSV or JSON")
        .arg(
          Arg::new("kind")
            .long("kind")
            .value_name("KIND")
            .value_parser(["current", "hourly", "daily"])
            .help("Billing view to export"),
        )
        .arg(
          Arg::new("out")
            .long("out")
            .value_name("PATH")
            .help("Write the export to a file"),
        )
        .arg(limit_arg())
        .arg(org_id_arg()),
    )
}

fn doctor_cmd() -> Command {
  Command::new("doctor")
    .about("Probe PostgreSQL and engine reachability")
    .arg(
      Arg::new("engine")
        .long("engine")
        .value_name("ENGINE")
        .action(ArgAction::Append)
        .help("Engine to verify: pg, valkey, mariadb or oracle; repeatable or comma separated"),
    )
}

fn init_cmd() -> Command {
  Command::new("init")
    .about("Idempotently initialize root tenant and admin credential via local 0600 UDS socket")
    .arg(text_arg_local(
      "socket",
      "PATH",
      "Local 0600 admin Unix domain socket path",
    ))
    .arg(text_arg_local(
      "admin-user",
      "NAME",
      "Initial root admin principal name (default: root)",
    ))
    .arg(text_arg_local(
      "admin-password",
      "PASSWORD",
      "Initial root admin password (defaults to --password or PGPASSWORD)",
    ))
}

fn recover_root_cmd() -> Command {
  Command::new("recover-root")
    .about(
      "Reset root admin credential using a 0600 local UDS socket and node private key signature",
    )
    .arg(text_arg_local(
      "socket",
      "PATH",
      "Local 0600 admin Unix domain socket path",
    ))
    .arg(
      text_arg_local(
        "node-key",
        "PATH",
        "Node private key file path (must not be group/world accessible)",
      )
      .required(true),
    )
    .arg(text_arg_local(
      "admin-user",
      "NAME",
      "Root admin principal name (default: root)",
    ))
    .arg(text_arg_local(
      "new-password",
      "PASSWORD",
      "Replacement password (defaults to --password or PGPASSWORD)",
    ))
}

fn timeout_arg_li() -> Vec<Arg> {
  vec![
    duration_arg(
      "statement-timeout",
      "STATEMENT_TIMEOUT",
      "statement_timeout cap",
    ),
    duration_arg("lock-timeout", "LOCK_TIMEOUT", "lock_timeout cap"),
    duration_arg(
      "transaction-timeout",
      "TRANSACTION_TIMEOUT",
      "transaction_timeout cap",
    ),
    duration_arg(
      "idle-in-transaction-timeout",
      "IDLE_TXN_TIMEOUT",
      "idle_in_transaction_session_timeout cap",
    ),
    duration_arg(
      "idle-session-timeout",
      "IDLE_SESSION_TIMEOUT",
      "idle_session_timeout cap",
    ),
    duration_arg("lock-ttl-cap", "LOCK_TTL_CAP", "lock_ttl_cap"),
  ]
}

fn duration_arg(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id).long(id).value_name(value_name).help(help)
}

fn reset_arg_li() -> Vec<Arg> {
  vec![
    Arg::new("reset")
      .long("reset")
      .value_name("TIMEOUT")
      .action(ArgAction::Append)
      .value_parser([
        "statement",
        "lock",
        "transaction",
        "idle-in-transaction",
        "idle-session",
        "lock-ttl-cap",
        "max-conn",
        "all",
      ])
      .help("Reset one timeout to the org ceiling"),
  ]
}

fn target_arg_li() -> Vec<Arg> {
  vec![
    text_arg_local("target-host", "HOST", "Target host, defaults to --host"),
    text_arg_local("target-port", "PORT", "Target port, defaults to --port"),
    text_arg_local("target-user", "USER", "Target role"),
    text_arg_local("target-password", "PASSWORD", "Target password"),
    text_arg_local("target-database", "DATABASE", "Target database"),
    text_arg_local("target-org", "ORG", "Target org"),
  ]
}

fn text_arg_local(id: &'static str, value_name: &'static str, help: &'static str) -> Arg {
  Arg::new(id).long(id).value_name(value_name).help(help)
}

fn max_conn_arg() -> Arg {
  Arg::new("max-conn")
    .long("max-conn")
    .value_name("N")
    .help("Connection limit")
}

fn conn_limit_arg() -> Arg {
  Arg::new("conn-limit")
    .long("conn-limit")
    .value_name("N")
    .allow_hyphen_values(true)
    .help("Role connection limit; -1 inherits the upper layers")
}

fn if_not_exists_arg() -> Arg {
  Arg::new("if-not-exists")
    .long("if-not-exists")
    .action(ArgAction::SetTrue)
    .help("Skip an existing object")
}

fn cascade_arg() -> Arg {
  Arg::new("cascade")
    .long("cascade")
    .action(ArgAction::SetTrue)
    .help("Drop dependent objects")
}

fn require_tls_arg() -> Arg {
  Arg::new("require-tls")
    .long("require-tls")
    .action(ArgAction::SetTrue)
    .help("Require TLS for every org session")
}

fn login_arg() -> Arg {
  Arg::new("login")
    .long("login")
    .action(ArgAction::SetTrue)
    .help("Allow the role to log in")
}

fn superuser_arg() -> Arg {
  Arg::new("superuser")
    .long("superuser")
    .action(ArgAction::SetTrue)
    .help("Grant cluster superuser scope")
}

fn replication_arg() -> Arg {
  Arg::new("replication")
    .long("replication")
    .action(ArgAction::SetTrue)
    .help("Allow logical replication")
}

fn password_arg() -> Arg {
  Arg::new("role-password")
    .long("role-password")
    .value_name("PASSWORD")
    .help("Role password")
}

fn limit_arg() -> Arg {
  Arg::new("limit")
    .long("limit")
    .value_name("ROWS")
    .help("Maximum rows to return")
}

fn org_id_arg() -> Arg {
  Arg::new("org-id")
    .long("org-id")
    .value_name("ID")
    .help("Filter by org identifier")
}

fn usage_user_arg() -> Arg {
  Arg::new("user-id")
    .long("user-id")
    .value_name("ID")
    .help("Filter by user identifier")
}
