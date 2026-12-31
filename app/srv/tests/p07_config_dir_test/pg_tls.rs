//! End-to-end proof that a `pg.nt` TLS override drives the running listeners.

use std::{
  error,
  net::{SocketAddr, TcpListener as StdTcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::Shutdown;
use anydb_pg_proto::ServerSecret;
use anydb_srv::{config, server::serve_instance};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use super::{TempDir, TestResult, support, write_nt};

/// Pause between admin readiness probes.
const READY_RETRY_DELAY: Duration = Duration::from_millis(5);
/// Total time allowed for the topology to publish its admin endpoint.
const READY_DEADLINE: Duration = Duration::from_secs(15);
/// Deadline of one raw admin probe socket operation.
const PROBE_TIMEOUT: Duration = Duration::from_millis(300);
/// Shared PEM certificate of the `pg.nt` override.
const CERT_FILE: &str = "tls_cert.pem";
/// Shared PEM private key of the `pg.nt` override.
const KEY_FILE: &str = "tls_key.pem";
/// Password assigned to the seeded `anydb` login role.
const ROLE_PASSWORD: &str = "secret";

/// Resolves one shared TLS fixture path relative to the crate manifest.
fn data_path(name: &str) -> String {
  format!("{}/../cli/tests/data/{name}", env!("CARGO_MANIFEST_DIR"))
}

/// Reserves `cnt` distinct released loopback ports.
fn free_port_li(cnt: usize) -> Result<Vec<u16>, Box<dyn error::Error>> {
  let listener_li = (0..cnt)
    .map(|_| StdTcpListener::bind("127.0.0.1:0"))
    .collect::<Result<Vec<_>, _>>()?;
  let port_li = listener_li
    .iter()
    .map(|listener| listener.local_addr().map(|addr| addr.port()))
    .collect::<Result<Vec<_>, _>>()?;
  Ok(port_li)
}

/// Builds one loopback address for `port`.
fn loopback(port: u16) -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], port))
}

/// Connects one raw probe socket to `addr`.
async fn connect(addr: SocketAddr) -> Result<TcpStream, Box<dyn error::Error>> {
  timeout(PROBE_TIMEOUT, TcpStream::connect(current_net_core(), addr))
    .await
    .map_err(|_| String::from("connect timed out"))?
    .map_err(Into::into)
}

/// Reads one chunk, returning an empty vector on EOF.
async fn read_chunk(stream: &mut TcpStream) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let (res, buf) = timeout(PROBE_TIMEOUT, stream.read(vec![0_u8; 4096]))
    .await
    .map_err(|_| String::from("read timed out"))?;
  let n = res?;
  Ok(buf[..n].to_vec())
}

/// Issues one raw HTTP GET and returns the raw response.
async fn http_get(addr: SocketAddr, path: &str) -> Result<String, Box<dyn error::Error>> {
  let mut stream = connect(addr).await?;
  let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  let (res, _) = stream.write_all(request.into_bytes()).await;
  res?;
  stream.flush().await?;
  let mut body = Vec::new();
  loop {
    let chunk = read_chunk(&mut stream).await?;
    if chunk.is_empty() {
      break;
    }
    body.extend_from_slice(&chunk);
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

/// Builds the client configuration of one protocol probe.
fn client_cfg(port: u16, ssl: SslMode) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("anydb"),
    password: String::from(ROLE_PASSWORD),
    database: Some(String::from("anydb")),
    org: None,
    keyspace: None,
    application_name: String::from("anydbd-p07-pg-tls-test"),
    ssl,
  }
}

#[test]
fn pg_nt_tls_override_drives_both_pg_listeners() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime
    .block_on(Box::pin(async {
      let tmp = TempDir::new();
      let dir = tmp.path().to_path_buf();
      let port_li = free_port_li(3)?;
      let (plain_port, tls_port, admin_port) = (port_li[0], port_li[1], port_li[2]);
      // `node.nt` disables TLS node-wide while `pg.nt` requires it, so only the
      // `pg.nt` override can make the TLS listener usable and the plain
      // listener reject plaintext.
      write_nt(
        &dir,
        "node.nt",
        &format!(
          concat!(
            "node_id: 1\n",
            "worker_core_cnt: 1\n",
            "data_dir: {}\n",
            "admin_listen: 127.0.0.1:{}\n",
            "tls:\n",
            "  mode: disabled\n",
          ),
          dir.join("data").display(),
          admin_port,
        ),
      )?;
      write_nt(
        &dir,
        "pg.nt",
        &format!(
          concat!(
            "plain_listen: 127.0.0.1:{}\n",
            "tls_listen: 127.0.0.1:{}\n",
            "tls:\n",
            "  mode: require\n",
            "  cert: {}\n",
            "  key: {}\n",
          ),
          plain_port,
          tls_port,
          data_path(CERT_FILE),
          data_path(KEY_FILE),
        ),
      )?;

      let conf_dir = dir.to_string_lossy().into_owned();
      let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
        "anydbd",
        "--conf-dir",
        conf_dir.as_str(),
      ])?;
      let cfg = config::load_conf_dir(&matches)?;

      let (instance, cluster) = support::new_instance(cfg.engine.clone())
        .await
        .map_err(|err| err.to_string())?;
      let engine = instance.engine_handle();
      let org = engine
        .create_org("default", TimeoutCeiling::default())
        .await?;
      let org_id = OrgId::new(org.tenant_id);
      let mut role = engine
        .get_role_by_name(org_id, "anydb", TimeoutBudget::empty())
        .await?
        .ok_or("default role missing")?;
      let secret = ServerSecret::from_password(ROLE_PASSWORD.as_bytes(), b"anydb-salt", 4096)?;
      role.scram_verifier = Some(secret.encode().into_bytes());
      engine.alter_role(&role).await?;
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

      let admin_addr = loopback(admin_port);
      let deadline = Instant::now() + READY_DEADLINE;
      let mut healthy = false;
      while Instant::now() < deadline {
        if let Ok(resp) = http_get(admin_addr, "/healthz").await
          && resp.starts_with("HTTP/1.1 200 OK\r\n")
        {
          healthy = true;
          break;
        }
        sleep(READY_RETRY_DELAY).await;
      }
      assert!(healthy, "admin /healthz never reported ready");

      let mut tls_client = PgClient::connect(&client_cfg(tls_port, SslMode::Require))
        .await
        .map_err(|err| err.to_string())?;
      let result = tls_client
        .execute("SELECT 1 AS one")
        .await
        .map_err(|err| err.to_string())?;
      assert_eq!(result.as_deref(), Some("SELECT 1"));
      tls_client.close().await;

      let plain = PgClient::connect(&client_cfg(plain_port, SslMode::Disable)).await;
      assert!(
        plain.is_err(),
        "plain_listen must reject plaintext once pg.nt requires TLS"
      );

      stop.trigger();
      serve.await.map_err(|err| err.to_string())??;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
  Ok(())
}
