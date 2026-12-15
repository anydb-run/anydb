mod error;

use std::{
  env, fs,
  io::{Write, stderr, stdout},
  process::ExitCode,
  rc::Rc,
};

use anydb_admin::{
  Admin, Tenant,
  usage::{Database, Publisher, Reader, Scope},
};
use clap_args::{
  ArgAction, arg,
  clap::{ArgMatches, Command, value_parser},
};
use hio::{buf::BufPool, tls::TlsConnector};
use hivk::Conf;
use rustls::{ClientConfig, RootCertStore};
use rustls_graviola::default_provider;
use webpki_roots::TLS_SERVER_ROOTS;

use crate::error::{Error, Result};

const TENANT_PASS: &str = "ANYDB_TENANT_PASSWORD";
const PUBLISHER_PASS: &str = "ANYDB_PUBLISHER_PASSWORD";
const READER_PASS: &str = "ANYDB_READER_PASSWORD";
const POLICY_PASS: &str = "ANYDB_POLICY_PASSWORD";
const ADMIN_PASS: &str = "ANYDB_ADMIN_PASSWORD";

fn command(cmd: Command) -> Command {
  let tenant = arg!(<tenant> "Tenant ID").value_parser(value_parser!(u64));
  let user = arg!(<user> "Tenant user ID").value_parser(value_parser!(u64));
  let group = arg!(<group> "CPU group");
  let month = arg!(<month> "UTC YYYYMM").value_parser(value_parser!(u32));
  let db = arg!(<db> "Stable database ID").value_parser(value_parser!(u64));
  cmd.about("Manage CPU groups and read usage from a metadata Valkey")
    .after_help("Set ANYDB_ADMIN_PASSWORD for platform commands, ANYDB_TENANT_PASSWORD for group membership, ANYDB_READER_PASSWORD for reports or ANYDB_PUBLISHER_PASSWORD for trusted projection updates. Password rotation needs both platform and target passwords. Use ANYDB_POLICY_PASSWORD for the read-only daemon account.")
    .subcommand_required(true)
    .arg(arg!(--host <HOST>).default_value("127.0.0.1"))
    .arg(arg!(--port <PORT>).value_parser(value_parser!(u16)).default_value("6379"))
    .arg(arg!(--tls "Require TLS").conflicts_with("socket"))
    .arg(arg!(--socket <PATH> "Local Valkey socket").conflicts_with_all(["host","port"]))
    .arg(arg!(--admin <NAME> "Provisioning account").default_value("platform"))
    .subcommand(Command::new("init").about("Seed missing free and paid CPU groups"))
    .subcommand(Command::new("set-group").about("Set CPU time per query").arg(group.clone())
      .arg(arg!(<ms>).value_parser(value_parser!(u32).range(1..))))
    .subcommand(Command::new("grant").about("Enable a group for a tenant").arg(tenant.clone()).arg(group.clone()))
    .subcommand(Command::new("revoke").about("Suspend a group for a tenant").arg(tenant.clone()).arg(group.clone()))
    .subcommand(Command::new("policy-password").about("Create or rotate the read-only daemon account"))
    .subcommand(Command::new("tenant-password").about("Create or rotate the tenant group account").arg(tenant.clone()))
    .subcommand(Command::new("reader-password").about("Create or rotate the read-only billing account").arg(tenant.clone()))
    .subcommand(Command::new("groups").about("List tenant grants or effective user groups").arg(tenant.clone()).arg(user.clone().required(false)))
    .subcommand(Command::new("add").about("Assign a group to a user").arg(tenant.clone()).arg(user.clone()).arg(group.clone()))
    .subcommand(Command::new("remove").about("Remove a group from a user").arg(tenant.clone()).arg(user.clone()).arg(group))
    .subcommand(Command::new("cpu").about("Resolve the user CPU budget in milliseconds").arg(tenant.clone()).arg(user))
    .subcommand(Command::new("publish").about("Publish one cumulative database snapshot from a trusted ledger (JSON)")
      .arg(tenant.clone()).arg(month.clone()).arg(arg!(<engine>)).arg(db).arg(arg!(<file>))
      .arg(arg!(--user <ID>).value_parser(value_parser!(u64))))
    .subcommand(Command::new("usage").about("Read monthly usage by database")
      .arg(tenant).arg(month)
      .arg(arg!(--user <ID> "Filter by tenant user").value_parser(value_parser!(u64)))
      .arg(arg!(--engine <NAME>).requires("db"))
      .arg(arg!(--db <ID>).requires("engine").value_parser(value_parser!(u64))))
    .mut_subcommands(|cmd| cmd.arg(arg!(-h --help "Print help").action(ArgAction::Help)))
}

fn password(name: &'static str) -> Result<String> {
  env::var(name)
    .ok()
    .filter(|s| !s.is_empty())
    .ok_or(Error::Password(name))
}

fn get<'a, T: Clone + Send + Sync + 'static>(m: &'a ArgMatches, key: &str) -> Result<&'a T> {
  m.get_one(key).ok_or(Error::Argument)
}

async fn publish(conf: Conf, id: u64, m: &ArgMatches) -> Result<()> {
  let publisher =
    Publisher::connect(conf, "publisher", password(PUBLISHER_PASS)?.as_bytes()).await?;
  let engine = get::<String>(m, "engine")?;
  let db = *get(m, "db")?;
  let scope = Scope {
    month: *get(m, "month")?,
    user: m.get_one("user").copied(),
  };
  let snapshot: Database = sonic_rs::from_slice(&fs::read(get::<String>(m, "file")?)?)?;
  let changed = publisher.publish(id, scope, engine, db, &snapshot).await?;
  writeln!(stdout(), "{changed}")?;
  Ok(())
}

async fn usage(reader: Reader, m: &ArgMatches) -> Result<()> {
  let scope = Scope {
    month: *get(m, "month")?,
    user: m.get_one("user").copied(),
  };
  if let Some(engine) = m.get_one::<String>("engine") {
    let row = reader.usage(scope, engine, *get(m, "db")?).await?;
    writeln!(stdout(), "{}", sonic_rs::to_string(&row)?)?;
    return Ok(());
  }
  let mut cursor = 0;
  loop {
    let (next, page) = reader.usage_page(scope, cursor).await?;
    for row in page {
      writeln!(stdout(), "{}", sonic_rs::to_string(&row)?)?;
    }
    if next == 0 {
      return Ok(());
    }
    cursor = next;
  }
}

async fn run(root: ArgMatches) -> Result<()> {
  let mut conf = Conf::new();
  if let Some(path) = root.get_one::<String>("socket") {
    conf.unix(path);
  } else {
    conf.addr(get::<String>(&root, "host")?.as_str(), *get(&root, "port")?);
    if root.get_flag("tls") {
      let roots = RootCertStore::from_iter(TLS_SERVER_ROOTS.iter().cloned());
      let cfg = ClientConfig::builder_with_provider(default_provider().into())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
      conf.tls(TlsConnector::new(cfg.into(), Rc::new(BufPool::new())));
    }
  }
  let (op, m) = root.subcommand().ok_or(Error::Argument)?;
  let id = || get::<u64>(m, "tenant").copied();
  let user = || get::<u64>(m, "user").copied();
  let group = || get::<String>(m, "group").map(String::as_str);
  match op {
    "publish" => return publish(conf, id()?, m).await,
    "usage" => {
      let reader = Reader::connect(conf, id()?, password(READER_PASS)?.as_bytes()).await?;
      return usage(reader, m).await;
    }
    "add" | "remove" | "groups" | "cpu" => {
      let tenant = Tenant::connect(conf, id()?, password(TENANT_PASS)?.as_bytes()).await?;
      match op {
        "add" => writeln!(
          stdout(),
          "{}",
          tenant.add_user_group(user()?, group()?).await?
        )?,
        "remove" => writeln!(
          stdout(),
          "{}",
          tenant.remove_user_group(user()?, group()?).await?
        )?,
        "cpu" => writeln!(stdout(), "{}", tenant.user_cpu_ms(user()?).await?)?,
        _ => {
          let mut group_li = match m.get_one::<u64>("user") {
            Some(&user) => tenant.user_group_li(user).await?,
            None => tenant.group_li().await?,
          };
          group_li.sort_unstable();
          writeln!(stdout(), "{}", sonic_rs::to_string(&group_li)?)?;
        }
      }
    }
    _ => {
      let admin = Admin::connect(
        conf,
        get::<String>(&root, "admin")?,
        password(ADMIN_PASS)?.as_bytes(),
      )
      .await?;
      match op {
        "init" => admin.init().await?,
        "policy-password" => {
          admin
            .set_policy_password(password(POLICY_PASS)?.as_bytes())
            .await?
        }
        "set-group" => admin.set_group(group()?, *get(m, "ms")?).await?,
        "grant" => writeln!(stdout(), "{}", admin.grant_group(id()?, group()?).await?)?,
        "revoke" => writeln!(stdout(), "{}", admin.revoke_group(id()?, group()?).await?)?,
        "tenant-password" => {
          admin
            .set_tenant_password(id()?, password(TENANT_PASS)?.as_bytes())
            .await?
        }
        "reader-password" => {
          admin
            .set_reader_password(id()?, password(READER_PASS)?.as_bytes())
            .await?
        }
        _ => return Err(Error::Argument),
      }
    }
  }
  Ok(())
}

#[hio::main]
async fn main() -> ExitCode {
  if let Some(m) = clap_args::parse!(command)
    && let Err(err) = run(m).await
  {
    let _ = writeln!(stderr(), "{err}");
    return ExitCode::FAILURE;
  }
  ExitCode::SUCCESS
}
