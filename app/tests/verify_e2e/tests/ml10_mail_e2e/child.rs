//! Configuration fixtures and child-process boot for the ML10 mail E2E suite.

use core::fmt::Display;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  os::{
    fd::{AsRawFd, BorrowedFd, OwnedFd},
    unix::fs::DirBuilderExt,
  },
  path::{Path, PathBuf},
  process::{self, Child, Command, Stdio},
};

use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  DaemonCfg,
  app::ServerApp,
  config::EngineCfg,
  role::{NodeRole, NodeRoleCfg},
};

/// Environment variable carrying one node child spec.
pub(crate) const CHILD_ENV: &str = "ANYDB_ML10_MAIL_CHILD";
/// Test name every node child process executes.
pub(crate) const CHILD_TEST_NAME: &str = "ml10_mail_node_child";

/// Self-signed fixture certificate of the submission listener (`127.0.0.1`, `anydb.local`).
pub(crate) const FIXTURE_TLS_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBwzCCAWmgAwIBAgIUJWE7Cxqnd4+dgwKpqetf3r0pDlUwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNQW55REIgVGVzdCBDQTAeFw0yNjEyMDkyMTM4MzNaFw0zNjEy
MDYyMTM4MzNaMBQxEjAQBgNVBAMMCTEyNy4wLjAuMTBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABESCgRV12q8dgz9lc8wzV1Ikl+foig+Pm+UHOpoeEiPIL27epi5K
xyt6+LqoqtQG2icsw5+79jhblFq83N4CEfOjgZQwgZEwHAYDVR0RBBUwE4cEfwAA
AYILYW55ZGIubG9jYWwwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYD
VR0lBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFLzY8Lvo2MG6UTcH9kasv6VSrULh
MB8GA1UdIwQYMBaAFHq/1PXe1EiGSBoL0E8zSnpZ/XXOMAoGCCqGSM49BAMCA0gA
MEUCIQCqwxc9rJn4NRrATao+oroagHvFdw4hczHMjPUWnJ3IHAIgDJ5HTmdQleqs
L8gEJMDiTCWFB5UV4QB2IHKF4GbZN6M=
-----END CERTIFICATE-----
";

/// Matching private key of [`FIXTURE_TLS_CERT_PEM`].
pub(crate) const FIXTURE_TLS_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgPOtITsyB+Gmei709
wFqfzPvI5FaXKipOy3TDaPWxdoShRANCAAREgoEVddqvHYM/ZXPMM1dSJJfn6IoP
j5vlBzqaHhIjyC9u3qYuSscrevi6qKrUBtonLMOfu/Y4W5RavNzeAhHz
-----END PRIVATE KEY-----
";

/// DKIM master keyring written to `dkim.nt`.
const DKIM_MASTER_KEY_HEX: &str =
  "1111111111111111111111111111111111111111111111111111111111111111";

/// Listener addresses and ports baked into one fixture configuration directory.
pub(crate) struct ConfSeed {
  pub(crate) node_id: u32,
  pub(crate) data_dir: PathBuf,
  pub(crate) admin_listen: SocketAddr,
  pub(crate) admin_uds: PathBuf,
  pub(crate) peer_listen: SocketAddr,
  pub(crate) pg_plain_listen: Option<SocketAddr>,
  pub(crate) dns_port: Option<u16>,
  pub(crate) mail_port_li: Vec<u16>,
}

fn err_str(err: impl Display) -> String {
  err.to_string()
}

/// Writes the real `node.nt`, `pg.nt`, `obj.nt`, `dns.nt`, `dns-verify.nt`, `mail.nt`,
/// `dkim.nt` and `mail/ip.nt` files of one `0o700` fixture configuration directory.
pub(crate) fn write_conf_dir(conf_dir: &Path, seed: &ConfSeed) -> Result<(), String> {
  write_conf_dir_with_mail_ip(conf_dir, seed, true)
}

/// Writes one `0o700` fixture configuration directory, optionally skipping `mail/ip.nt`
/// so a storage node does not spawn the background outbound loop and race with manual
/// `send_direct` fixtures.
pub(crate) fn write_conf_dir_with_mail_ip(
  conf_dir: &Path,
  seed: &ConfSeed,
  write_mail_ip: bool,
) -> Result<(), String> {
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(conf_dir)
    .map_err(|err| format!("create conf dir {}: {err}", conf_dir.display()))?;
  fs::create_dir_all(conf_dir.join("mail")).map_err(err_str)?;

  write_file(
    &conf_dir.join("node.nt"),
    &format!(
      "node_id: {}\nworker_core_cnt: 1\nkeyspace_prefix: anydb\ndata_dir: {}\n\
       admin_listen: {}\nadmin_uds: {}\npeer_listen: {}\nshutdown_grace_ms: 1500\n",
      seed.node_id,
      seed.data_dir.display(),
      seed.admin_listen,
      seed.admin_uds.display(),
      seed.peer_listen
    ),
  )?;
  if let Some(pg_addr) = seed.pg_plain_listen {
    write_file(
      &conf_dir.join("pg.nt"),
      &format!("enabled: true\nplain_listen: {pg_addr}\n"),
    )?;
  }
  write_file(&conf_dir.join("obj.nt"), "enabled: true\n")?;
  if let Some(port) = seed.dns_port {
    write_file(
      &conf_dir.join("dns.nt"),
      &format!(
        "listen_addr: 127.0.0.1:{port}\nlisten_port: {port}\nroot_base: ml10-base.example\n"
      ),
    )?;
    write_file(
      &conf_dir.join("dns-verify.nt"),
      "max_fail_cnt: 4\ngrace_ms: 120000\n",
    )?;
  }
  if !seed.mail_port_li.is_empty() {
    let tls_dir = conf_dir.join("tls");
    fs::create_dir_all(&tls_dir).map_err(err_str)?;
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");
    write_file(&cert_path, FIXTURE_TLS_CERT_PEM)?;
    write_file(&key_path, FIXTURE_TLS_KEY_PEM)?;
    let mut ports = String::new();
    for port in &seed.mail_port_li {
      ports.push_str(&format!("  - {port}\n"));
    }
    write_file(
      &conf_dir.join("mail.nt"),
      &format!(
        "hostname: mx1.ml10.example\nports:\n{ports}tls_cert_path: {}\n\
         tls_key_path: {}\nbucket_resource_id: 7\nmax_msg_byte: 1048576\n",
        cert_path.display(),
        key_path.display()
      ),
    )?;
    if write_mail_ip {
      write_file(&conf_dir.join("mail").join("ip.nt"), "prefer_v6: true\n")?;
    }
  }
  if seed.dns_port.is_some() || !seed.mail_port_li.is_empty() {
    write_file(
      &conf_dir.join("dkim.nt"),
      &format!("v1: {DKIM_MASTER_KEY_HEX}\n"),
    )?;
  }
  Ok(())
}

fn write_file(path: &Path, body: &str) -> Result<(), String> {
  fs::write(path, body).map_err(|err| format!("write {}: {err}", path.display()))
}

/// Role shape of one fixture node.
///
/// `0` keeps the auto-detected daemon roles, `1` runs only the single-node mail
/// roles, and `2` runs only the storage roles used by the admin UDS retry suite.
pub(crate) const ROLE_MODE_AUTO: u8 = 0;
/// Single-node KV, object and mail roles without SQL.
pub(crate) const ROLE_MODE_MAIL: u8 = 1;
/// Single-node KV, object and consensus storage roles without SQL or services.
pub(crate) const ROLE_MODE_STORAGE: u8 = 2;

/// One node child process description encoded into [`CHILD_ENV`].
#[derive(Clone)]
pub(crate) struct NodeChildSpec {
  pub(crate) node_id: u32,
  pub(crate) data_dir: PathBuf,
  pub(crate) conf_dir: PathBuf,
  pub(crate) admin_listen: SocketAddr,
  pub(crate) admin_uds: Option<PathBuf>,
  pub(crate) peer_listen: SocketAddr,
  pub(crate) pg_listen: Option<SocketAddr>,
  /// Role shape of the fixture node.
  pub(crate) role_mode: u8,
  /// Adopts the inherited systemd `LISTEN_FDS` socket handed over on `fd 0`.
  pub(crate) adopt_fd3: bool,
}

impl NodeChildSpec {
  fn encode(&self) -> String {
    let opt_addr = |addr: Option<SocketAddr>| addr.map_or_else(String::new, |a| a.to_string());
    [
      self.node_id.to_string(),
      self.data_dir.display().to_string(),
      self.conf_dir.display().to_string(),
      self.admin_listen.to_string(),
      self
        .admin_uds
        .as_ref()
        .map_or_else(String::new, |p| p.display().to_string()),
      self.peer_listen.to_string(),
      opt_addr(self.pg_listen),
      self.role_mode.to_string(),
      u8::from(self.adopt_fd3).to_string(),
    ]
    .join("|")
  }

  fn parse(raw: &str) -> Self {
    let field_li: Vec<&str> = raw.split('|').collect();
    if field_li.len() != 9 {
      panic!("malformed ml10 node child spec: {raw}");
    }
    let addr = |text: &str| -> SocketAddr {
      text
        .parse()
        .unwrap_or_else(|err| panic!("child addr `{text}`: {err}"))
    };
    let opt_path = |text: &str| -> Option<PathBuf> {
      if text.is_empty() {
        None
      } else {
        Some(PathBuf::from(text))
      }
    };
    Self {
      node_id: field_li[0].parse().expect("child node id"),
      data_dir: PathBuf::from(field_li[1]),
      conf_dir: PathBuf::from(field_li[2]),
      admin_listen: addr(field_li[3]),
      admin_uds: opt_path(field_li[4]),
      peer_listen: addr(field_li[5]),
      pg_listen: (!field_li[6].is_empty()).then(|| addr(field_li[6])),
      role_mode: field_li[7].parse().expect("child role mode"),
      adopt_fd3: field_li[8] == "1",
    }
  }

  /// Builds the daemon configuration of this child node.
  pub(crate) fn daemon_cfg(&self) -> DaemonCfg {
    let (role_li, dns_enabled, mail_enabled) = match self.role_mode {
      ROLE_MODE_MAIL => (
        vec![
          NodeRole::Obj,
          NodeRole::Kv,
          NodeRole::Consensus,
          NodeRole::Mail,
        ],
        Some(false),
        Some(true),
      ),
      ROLE_MODE_STORAGE => (
        vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
        Some(false),
        Some(false),
      ),
      _ => {
        // Derive the enabled service roles from the fixture files and listeners.
        let mut role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
        if self.pg_listen.is_some() {
          role_li.push(NodeRole::Sql);
        }
        let has_dns = self.conf_dir.join("dns.nt").exists();
        if has_dns {
          role_li.push(NodeRole::Dns);
        }
        let has_mail = self.conf_dir.join("mail.nt").exists();
        if has_mail {
          role_li.push(NodeRole::Mail);
        }
        (role_li, Some(has_dns), Some(has_mail))
      }
    };
    let pg_enabled = self.pg_listen.is_some();
    let plain_listen = self
      .pg_listen
      .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    DaemonCfg {
      engine: AnyDbConfig {
        shared: SharedEngineCfg {
          data_dir: Some(self.data_dir.clone()),
          node_id: Some(self.node_id),
          worker_core_cnt: 1,
          usage_flush_interval_ms: 60_000,
          ..SharedEngineCfg::default()
        },
        ..AnyDbConfig::default()
      },
      engine_li: vec![EngineCfg {
        kind: EngineId::PG,
        enabled: pg_enabled,
        plain_listen,
        tls_listen: None,
      }],
      admin_listen: self.admin_listen,
      uds_dir: None,
      admin_uds: self.admin_uds.clone(),
      node_key: None,
      conf_dir: self.conf_dir.clone(),
      shutdown_grace_ms: 1_500,
      node: NodeRoleCfg {
        enabled_role_li: role_li,
        peer_listen: Some(self.peer_listen),
        dns_enabled,
        mail_enabled,
        cluster_id: Some(1),
        shard_count: Some(1),
        init_shard_li: Some(vec![0]),
        ..NodeRoleCfg::default()
      },
      dir_services: Default::default(),
    }
  }
}

/// Spawns one node child process, optionally handing it a pre-bound listening socket on `fd 0`.
pub(crate) fn spawn_node_child(
  spec: &NodeChildSpec,
  inherited: Option<OwnedFd>,
) -> Result<Child, String> {
  let exe = env::current_exe().map_err(err_str)?;
  let mut cmd = Command::new(exe);
  cmd
    .args(["--exact", CHILD_TEST_NAME])
    .env(CHILD_ENV, spec.encode());
  let cmd = match inherited {
    Some(fd) => cmd.stdin(Stdio::from(fd)),
    None => cmd.stdin(Stdio::null()),
  };
  cmd
    .spawn()
    .map_err(|err| format!("spawn node child: {err}"))
}

/// Adopts the inherited socket into the `LISTEN_FDS` range and points activation at it.
///
/// The parent hands the pre-bound listening socket over on `fd 0`, because `std`
/// only supports stdio descriptors in `Command::stdin`. Duplicating `fd 0` lands on
/// the lowest free descriptor, which is at least `fd 3` while the test runner keeps
/// its stdio open. `sd_reload::listen_fd_li()` spans `fd 3` up to the reported count,
/// and the mail listener skips descriptors whose port differs, so reporting every
/// inherited descriptor is safe without `dup2` onto `fd 3`.
pub(crate) fn adopt_inherited_stdin_as_fd3() -> Result<OwnedFd, String> {
  // SAFETY: `fd 0` is the inherited listening socket that the parent keeps open for
  // the whole child lifetime, so `BorrowedFd` only borrows it for the clone below.
  let inherited = unsafe { BorrowedFd::borrow_raw(0) };
  let dup = inherited.try_clone_to_owned().map_err(err_str)?;
  let raw = dup.as_raw_fd();
  if raw < 3 {
    return Err(format!(
      "inherited socket must land at fd 3 or above for LISTEN_FDS, got fd {raw}"
    ));
  }
  let fd_cnt = raw - 2;
  // SAFETY: the child runs this before its runtime, executor or any other thread
  // starts, so no concurrent environment reader can observe a partial pair.
  unsafe {
    env::set_var("LISTEN_FDS", fd_cnt.to_string());
    env::set_var("LISTEN_PID", process::id().to_string());
  }
  Ok(dup)
}

/// Boots one node child process and returns only after a clean shutdown.
pub(crate) fn run_node_child(raw: &str) {
  let spec = NodeChildSpec::parse(raw);
  let keep_fd = if spec.adopt_fd3 {
    Some(adopt_inherited_stdin_as_fd3().unwrap_or_else(|err| panic!("{err}")))
  } else {
    None
  };
  let cfg = spec.daemon_cfg();
  let res = ServerApp::default().with_config(cfg).run();
  drop(keep_fd);
  res.unwrap_or_else(|err| panic!("ml10 node child exited with error: {err}"));
}
