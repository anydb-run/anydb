//! VK1_11 Valkey TLS listener configuration and startup validation.

#![cfg(feature = "role-sql")]

mod support;

#[path = "support/socket_dir.rs"]
mod socket_dir;

use std::{
  error, fs,
  net::{SocketAddr, TcpListener as StdTcpListener},
  path::{Path, PathBuf},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_spi_type::{EngineId, EngineMask};
use anydb_srv::{
  DaemonCfg,
  config::{self, FileCfg, ResolvedTlsCfg},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::serve_instance,
};
use clap_args::clap::{ArgMatches, Command};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  cert::{
    SharedCfg,
    client::{ClientVerifyMode, client_config},
  },
  current_net_core, select, spawn_local,
  tcp::{TcpStream, connect},
  tls::{TlsConnector, TlsStream},
};
use hio_conn::TlsMode;
use hio_exec::sleep;

type TestResult = Result<(), Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    Self(socket_dir::unique_dir(tag))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn matches(arg_li: &[&str]) -> ArgMatches {
  config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid arguments")
}

fn data_path(name: &str) -> String {
  format!("{}/../cli/tests/data/{name}", env!("CARGO_MANIFEST_DIR"))
}

fn free_port() -> Result<u16, Box<dyn error::Error>> {
  let listener = StdTcpListener::bind(("127.0.0.1", 0))?;
  Ok(listener.local_addr()?.port())
}

fn write_nt(dir: &Path, name: &str, body: &str) -> TestResult {
  fs::write(dir.join(name), body)?;
  Ok(())
}

fn startup_cfg(
  tls_listen: &str,
  cert: &str,
  key: &str,
) -> Result<DaemonCfg, Box<dyn error::Error>> {
  let cfg = config::build_cfg(
    &matches(&[
      "anydbd",
      "--pg-enabled",
      "false",
      "--admin-listen",
      "127.0.0.1:0",
      "--worker-core-cnt",
      "1",
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:0",
      "--valkey-tls-listen",
      tls_listen,
      "--tls-mode",
      "allow",
      "--tls-cert",
      cert,
      "--tls-key",
      key,
    ]),
    FileCfg::default(),
  )?;
  Ok(cfg)
}

fn tls_connector() -> Result<TlsConnector, Box<dyn error::Error>> {
  let cfg = client_config(ClientVerifyMode::NoVerify)?;
  Ok(TlsConnector::new(
    SharedCfg::new(cfg),
    current_net_core().shared_pool(),
  ))
}

async fn connect_tls(
  addr: SocketAddr,
  connector: &TlsConnector,
) -> Result<TlsStream<TcpStream>, Box<dyn error::Error>> {
  let tcp = connect(addr).await?;
  let stream = connector
    .connect("localhost", tcp)
    .await
    .map_err(|err| err.to_string())?;
  Ok(stream)
}

#[test]
fn valkey_tls_listener_requires_material_and_enabled_mode() -> TestResult {
  let missing = config::build_cfg(
    &matches(&[
      "anydbd",
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:0",
      "--valkey-tls-listen",
      "127.0.0.1:16380",
    ]),
    FileCfg::default(),
  )
  .expect_err("Valkey TLS listener without material must be rejected");
  assert!(
    matches!(&missing, SrvError::Invalid(msg) if msg.contains("tls_cert and tls_key")),
    "{missing}"
  );

  let cert = data_path("tls_cert.pem");
  let key = data_path("tls_key.pem");
  let disabled = config::build_cfg(
    &matches(&[
      "anydbd",
      "--tls-mode",
      "disabled",
      "--tls-cert",
      cert.as_str(),
      "--tls-key",
      key.as_str(),
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:0",
      "--valkey-tls-listen",
      "127.0.0.1:16380",
    ]),
    FileCfg::default(),
  )
  .expect_err("Valkey TLS listener with disabled mode must be rejected");
  assert!(
    matches!(&disabled, SrvError::Invalid(msg) if msg.contains("tls_mode allow or require")),
    "{disabled}"
  );

  let cfg = config::build_cfg(
    &matches(&[
      "anydbd",
      "--tls-mode",
      "allow",
      "--tls-cert",
      cert.as_str(),
      "--tls-key",
      key.as_str(),
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:0",
      "--valkey-tls-listen",
      "127.0.0.1:0",
    ]),
    FileCfg::default(),
  )
  .expect("valid Valkey TLS listener config");
  let valkey = cfg
    .engine_cfg(EngineId::VALKEY)
    .ok_or("missing valkey engine cfg")?;
  assert!(valkey.enabled);
  assert_eq!(valkey.tls_listen.map(|addr| addr.port()), Some(0));
  Ok(())
}

#[test]
fn valkey_dir_tls_override_is_validated_and_resolved() -> TestResult {
  let tmp = TempDir::new("vk111");
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 1\nadmin_listen: 127.0.0.1:0\n")?;
  write_nt(
    dir,
    "valkey.nt",
    "enabled: true\nplain_listen: 127.0.0.1:0\n\
     tls_listen: 127.0.0.1:0\ntls:\n  mode: allow\n  cert: /tmp/valkey.crt\n",
  )?;
  let missing_key = config::build_cfg_from_dir(&matches(&["anydbd"]), dir)
    .expect_err("valkey.nt TLS override without key must be rejected");
  assert!(
    matches!(&missing_key, SrvError::Invalid(msg) if msg.contains("valkey.nt")
      && msg.contains("cert and key")),
    "{missing_key}"
  );

  let cert = data_path("tls_cert.pem");
  let key = data_path("tls_key.pem");
  write_nt(
    dir,
    "valkey.nt",
    &format!(
      concat!(
        "enabled: true\n",
        "plain_listen: 127.0.0.1:0\n",
        "tls_listen: 127.0.0.1:0\n",
        "tls:\n",
        "  mode: disabled\n",
        "  cert: {}\n",
        "  key: {}\n",
      ),
      cert, key
    ),
  )?;
  let disabled = config::build_cfg_from_dir(&matches(&["anydbd"]), dir)
    .expect_err("valkey.nt disabled TLS with tls_listen must be rejected");
  assert!(
    matches!(&disabled, SrvError::Invalid(msg) if msg.contains("valkey.nt")
      && msg.contains("tls_listen")),
    "{disabled}"
  );

  write_nt(
    dir,
    "valkey.nt",
    &format!(
      concat!(
        "enabled: true\n",
        "plain_listen: 127.0.0.1:0\n",
        "tls_listen: 127.0.0.1:0\n",
        "tls:\n",
        "  mode: allow\n",
        "  cert: {}\n",
        "  key: {}\n",
      ),
      cert, key
    ),
  )?;
  let cfg = config::build_cfg_from_dir(&matches(&["anydbd"]), dir)
    .expect("valid Valkey TLS directory override");
  let tls = cfg
    .dir_services
    .valkey_tls
    .as_ref()
    .ok_or("missing resolved valkey_tls")?;
  assert_eq!(tls.mode, TlsMode::Allow);
  assert!(tls.cert.is_some() && tls.key.is_some());
  assert_eq!(
    cfg
      .engine_cfg(EngineId::VALKEY)
      .ok_or("missing valkey cfg")?
      .tls_listen
      .map(|addr| addr.port()),
    Some(0)
  );
  Ok(())
}

#[test]
fn bypassed_disabled_valkey_tls_listener_fails_startup() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cert = data_path("tls_cert.pem");
    let key = data_path("tls_key.pem");
    let mut cfg = startup_cfg("127.0.0.1:0", &cert, &key)?;
    let valkey = cfg
      .engine_li
      .iter_mut()
      .find(|engine| engine.kind == EngineId::VALKEY)
      .ok_or("missing valkey engine cfg")?;
    // Bypass `DaemonCfg::validate` by mutating the resolved configuration.
    valkey.tls_listen = Some("127.0.0.1:0".parse()?);
    cfg.dir_services.valkey_tls = Some(ResolvedTlsCfg {
      mode: TlsMode::Disabled,
      cert: None,
      key: None,
    });
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    drop(engine);
    let stop = Shutdown::new();
    let serve = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    match select(serve, sleep(Duration::from_secs(10))).await {
      Either::Left(joined) => {
        let result = joined.map_err(|err| err.to_string())?;
        let err = match result {
          Ok(()) => return Err("bypassed Valkey TLS configuration must fail startup".into()),
          Err(err) => err,
        };
        assert!(
          err.to_string().contains("Valkey TLS"),
          "unexpected startup error: {err}"
        );
      }
      Either::Right(()) => return Err("bypassed Valkey TLS startup check timed out".into()),
    }
    Ok(())
  }))
}

#[test]
fn missing_real_certificate_fails_valkey_tls_startup() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cert = data_path("missing-tls-cert.pem");
    let key = data_path("tls_key.pem");
    let tls_port = free_port()?;
    let cfg = startup_cfg(&format!("127.0.0.1:{tls_port}"), &cert, &key)?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    drop(engine);
    let stop = Shutdown::new();
    let serve = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    match select(serve, sleep(Duration::from_secs(10))).await {
      Either::Left(joined) => {
        let result = joined.map_err(|err| err.to_string())?;
        let err = match result {
          Ok(()) => return Err("missing Valkey TLS certificate must fail startup".into()),
          Err(err) => err.to_string(),
        };
        let lower = err.to_ascii_lowercase();
        assert!(
          lower.contains("cert")
            || lower.contains("no such file")
            || lower.contains("missing")
            || lower.contains("not found"),
          "unexpected startup error: {err}"
        );
      }
      Either::Right(()) => return Err("missing Valkey TLS certificate test timed out".into()),
    }
    Ok(())
  }))
}

#[test]
fn real_tls_listener_serves_encrypted_resp() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cert = data_path("tls_cert.pem");
    let key = data_path("tls_key.pem");
    let tls_port = free_port()?;
    let cfg = startup_cfg(&format!("127.0.0.1:{tls_port}"), &cert, &key)?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    drop(engine);
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        serve_stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    let addr: SocketAddr = ([127, 0, 0, 1], tls_port).into();
    let connector = tls_connector()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
      match connect_tls(addr, &connector).await {
        Ok(stream) => break stream,
        Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
        Err(err) => return Err(err),
      }
    };
    let (written, _) = stream.write_all(b"PING\r\n".to_vec()).await;
    written?;
    let (read, reply) = stream.read(vec![0; 64]).await;
    let read = read?;
    assert_eq!(&reply[..read], b"-NOAUTH Authentication required.\r\n");
    drop(stream);
    stop.trigger();
    match select(serve, sleep(Duration::from_secs(10))).await {
      Either::Left(joined) => {
        let result = joined.map_err(|err| err.to_string())?;
        result.map_err(|err| err.to_string())?;
      }
      Either::Right(()) => return Err("Valkey TLS daemon shutdown timed out".into()),
    }
    Ok(())
  }))
}

#[test]
fn valkey_only_directory_starts_without_pg_listener() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let tmp = TempDir::new("vk111only");
    let dir = tmp.path();
    let valkey_port = free_port()?;
    let pg_port = free_port()?;
    write_nt(
      dir,
      "node.nt",
      "node_id: 1\nadmin_listen: 127.0.0.1:0\nkv_enabled: false\n\
       kv_peer_li:\n  - 127.0.0.1:16400\n",
    )?;
    write_nt(
      dir,
      "pg.nt",
      &format!("enabled: false\nplain_listen: 127.0.0.1:{pg_port}\n"),
    )?;
    write_nt(
      dir,
      "valkey.nt",
      &format!("enabled: true\nplain_listen: 127.0.0.1:{valkey_port}\n"),
    )?;
    let cfg = config::build_cfg_from_dir(&matches(&["anydbd"]), dir)?;
    assert!(cfg.node.enabled_role_li.contains(&NodeRole::Sql));
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
    assert!(
      roles.sql,
      "Valkey-only directory must derive the sql worker role"
    );
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    drop(engine);
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        serve_stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    let addr: SocketAddr = ([127, 0, 0, 1], valkey_port).into();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
      match connect(addr).await {
        Ok(stream) => break stream,
        Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
        Err(err) => return Err(err.into()),
      }
    };
    let (written, _) = stream.write_all(b"PING\r\n".to_vec()).await;
    written?;
    let (read, reply) = stream.read(vec![0; 64]).await;
    let read = read?;
    assert_eq!(&reply[..read], b"-NOAUTH Authentication required.\r\n");
    drop(stream);
    let pg_addr: SocketAddr = ([127, 0, 0, 1], pg_port).into();
    assert!(
      connect(pg_addr).await.is_err(),
      "pg listener must stay closed when pg.nt is disabled"
    );
    stop.trigger();
    match select(serve, sleep(Duration::from_secs(10))).await {
      Either::Left(joined) => {
        let result = joined.map_err(|err| err.to_string())?;
        result.map_err(|err| err.to_string())?;
      }
      Either::Right(()) => return Err("Valkey-only daemon shutdown timed out".into()),
    }
    Ok(())
  }))
}
