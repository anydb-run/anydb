#![cfg(feature = "role-sql")]

//! Production `admin_uds + .with_seed(false)` bootstrap regression test:
//! verifies `anydb init` + startup readiness ensures `DEFAULT_PG_DATABASE` (`"postgres"`)
//! under `TenantId::ROOT` so PG clients can log in, create tables, query, and restart
//! idempotently without manual `ensure_database` calls.

#[path = "support/socket_dir.rs"]
mod socket_dir;
mod support;

use core::{cell::RefCell, time::Duration};
use std::{
  error, fs, io,
  net::{SocketAddr, TcpListener},
  os::unix::fs::{FileTypeExt, PermissionsExt},
  path::Path,
  rc::Rc,
  time::Instant,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_base::Tso;
use anydb_catalog::MeshLockWake;
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbBuilder, EngineCtx};
use anydb_srv::{
  config,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    serve_instance,
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream, uds::UnixStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use socket_dir::unique_dir;
use support::IntoPgCfg;

type TestResult = Result<(), Box<dyn error::Error>>;

const READY_DEADLINE: Duration = Duration::from_secs(15);
const NODE_KEY_BYTES: &[u8] = b"u04-prod-default-postgres-db-node-key";

fn free_addr() -> Result<SocketAddr, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn is_0600_unix_socket(path: &Path) -> bool {
  let Ok(meta) = fs::symlink_metadata(path) else {
    return false;
  };
  meta.file_type().is_socket() && (meta.permissions().mode() & 0o777) == 0o600
}

async fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let (res, hdr_buf) = stream
    .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
    .await;
  res.map_err(|err| err.to_string())?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
    .try_into()
    .map_err(|_| "admin uds header length mismatch")?;
  let len = decode_uds_frame_len(hdr)?;
  let (res, payload) = stream.read_exact(vec![0u8; len]).await;
  res.map_err(|err| err.to_string())?;
  Ok(payload)
}

async fn send_uds_req(
  sock: &Path,
  build: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest, Box<dyn error::Error>>,
) -> Result<AdminUdsResponse, Box<dyn error::Error>> {
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let challenge_buf = read_uds_frame(&mut stream).await?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&challenge_buf)?;
  let req = build(challenge)?;
  let frame = encode_uds_frame(&req)?;
  let (res, _) = stream.write_all(frame).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let resp_buf = read_uds_frame(&mut stream).await?;
  Ok(decode_uds_payload(&resp_buf)?)
}

async fn get_health(port: u16) -> io::Result<String> {
  let mut stream = TcpStream::connect(current_net_core(), format!("127.0.0.1:{port}")).await?;
  let req = b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
  let (res, _) = stream.write_all(req.to_vec()).await;
  res?;
  stream.flush().await?;
  let mut body = Vec::new();
  let mut buf = vec![0u8; 1024];
  loop {
    let (res, returned) = stream.read(buf).await;
    buf = returned;
    let n = res?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&buf[..n]);
  }
  String::from_utf8(body).map_err(io::Error::other)
}

async fn assert_health(port: u16, status: u16, body: &str) -> TestResult {
  timeout(READY_DEADLINE, async {
    loop {
      match get_health(port).await {
        Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {}
        Err(err) => return Err(err.into()),
        Ok(response) => {
          let (headers, payload) = response
            .split_once("\r\n\r\n")
            .ok_or("malformed HTTP response")?;
          let code = headers
            .split_ascii_whitespace()
            .nth(1)
            .ok_or("missing HTTP status code")?
            .parse::<u16>()?;
          let actual = (code, payload.trim_end());
          if status != 200 || actual != (503, "uninitialized") {
            assert_eq!(actual, (status, body), "{response}");
            return Ok(());
          }
        }
      }
      sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .map_err(|_| -> Box<dyn error::Error> { "health check timed out".into() })?
}

async fn connect_pg_ready(
  port: u16,
  user: &str,
  password: &str,
  db: &str,
) -> Result<PgClient, Box<dyn error::Error>> {
  let cfg = ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: user.to_owned(),
    password: password.to_owned(),
    database: Some(db.to_owned()),
    org: None,
    keyspace: None,
    application_name: String::from("u04-prod-default-postgres-db-test"),
    ssl: SslMode::Disable,
  };
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    match PgClient::connect(&cfg).await {
      Ok(client) => return Ok(client),
      Err(err) if Instant::now() < deadline => {
        let _ = err;
        sleep(Duration::from_millis(15)).await;
      }
      Err(err) => return Err(err.into()),
    }
  }
}

fn build_prod_cfg(
  pg_addr: SocketAddr,
  admin_addr: SocketAddr,
  uds_path: &Path,
  key_path: &Path,
) -> Result<anydb_srv::DaemonCfg, Box<dyn error::Error>> {
  let pg_str = pg_addr.to_string();
  let admin_str = admin_addr.to_string();
  let uds_str = uds_path.to_str().ok_or("non-utf8 admin uds path")?;
  let key_str = key_path.to_str().ok_or("non-utf8 node key path")?;
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    &pg_str,
    "--admin-listen",
    &admin_str,
    "--admin-uds",
    uds_str,
    "--node-key",
    key_str,
    "--worker-core-cnt",
    "1",
  ])?;
  Ok(config::build_cfg(&matches, config::FileCfg::default())?)
}

async fn wait_admin_uds_bound(
  uds_path: &Path,
  serve_finished: impl Fn() -> bool,
  serve_err: &Rc<RefCell<Option<String>>>,
) -> TestResult {
  let deadline = Instant::now() + READY_DEADLINE;
  while Instant::now() < deadline {
    if is_0600_unix_socket(uds_path) {
      return Ok(());
    }
    if serve_finished() {
      let msg = serve_err
        .borrow()
        .clone()
        .unwrap_or_else(|| String::from("exited Ok(()) unexpectedly"));
      return Err(format!("serve_instance exited before binding admin uds: {msg}").into());
    }
    sleep(Duration::from_millis(10)).await;
  }
  Err("admin UDS did not bind before deadline".into())
}

#[test]
fn prod_admin_uds_init_and_restart_ensure_default_postgres_db() -> TestResult {
  let dir = unique_dir("u04-prod-pg-db");
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  fs::write(&key_path, NODE_KEY_BYTES)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let result = Runtime::new()?.block_on(Box::pin(async {
    // Boot 1: production shape with `admin_uds` and `.with_seed(false)`.
    let pg_addr1 = free_addr()?;
    let admin_addr1 = free_addr()?;
    let cfg1 = build_prod_cfg(pg_addr1, admin_addr1, &uds_path, &key_path)?;
    let pg_cfg1 = cfg1.engine.clone().into_pg_cfg();
    let (engine1, cluster1) = support::engine_parts(pg_cfg1.clone())?;
    let backend2 = engine1.backend.clone();
    let instance1 = AnyDbBuilder::new(pg_cfg1)
      .with_seed(false)
      .build_with_engine(engine1, Tso::ZERO)
      .await?;

    let stop1 = Shutdown::new();
    let trigger1 = stop1.clone();
    let serve_err1 = Rc::new(RefCell::new(None::<String>));
    let serve_err1_slot = Rc::clone(&serve_err1);
    let cluster1_clone = cluster1.clone();
    let serve1 = spawn_local(async move {
      let res = serve_instance(
        cfg1,
        instance1,
        trigger1,
        move |eng: Rc<support::MockEngine>| Ok(support::opener(eng, cluster1_clone.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await;
      if let Err(ref err) = res {
        *serve_err1_slot.borrow_mut() = Some(err.to_string());
      }
      res
    });

    wait_admin_uds_bound(&uds_path, || serve1.is_finished(), &serve_err1).await?;
    assert_health(admin_addr1.port(), 503, "uninitialized").await?;

    // Run `anydb init` over the 0600 admin UDS without any manual `ensure_database`.
    let init_resp = send_uds_req(&uds_path, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("prod-init-password"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(init_resp.ok, "admin init failed: {}", init_resp.message);
    assert_health(admin_addr1.port(), 200, "ok").await?;

    // Connect directly via PG wire to the default `postgres` database and run DDL/DML/query.
    let mut client1 = connect_pg_ready(
      pg_addr1.port(),
      "root@root",
      "prod-init-password",
      "postgres",
    )
    .await?;
    let cur_db = client1.query("SELECT current_database()").await?;
    assert_eq!(cur_db.row_cnt(), 1);
    assert_eq!(cur_db.row_li[0][0].as_deref(), Some(b"postgres".as_slice()));

    client1
      .execute("CREATE TABLE t_prod_boot (id INT PRIMARY KEY, val TEXT)")
      .await?;
    client1
      .execute("INSERT INTO t_prod_boot VALUES (1, 'boot-ok')")
      .await?;
    let res1 = client1
      .query("SELECT val FROM t_prod_boot WHERE id = 1")
      .await?;
    assert_eq!(res1.row_cnt(), 1);
    assert_eq!(res1.row_li[0][0].as_deref(), Some(b"boot-ok".as_slice()));

    // Create an explicit sibling database to verify restarts preserve existing DBs.
    client1.execute("CREATE DATABASE app_db").await?;
    client1.close().await;

    stop1.trigger();
    timeout(READY_DEADLINE, serve1).await???;

    // Boot 2: restart the initialized node over the same KV cluster with `.with_seed(false)`.
    let pg_addr2 = free_addr()?;
    let admin_addr2 = free_addr()?;
    let cfg2 = build_prod_cfg(pg_addr2, admin_addr2, &uds_path, &key_path)?;
    let pg_cfg2 = cfg2.engine.clone().into_pg_cfg();
    let wake2 = Rc::new(MeshLockWake::new()?);
    let plane2 = Rc::new(TenantPlane::new(backend2.clone())?);
    let engine2 =
      EngineCtx::from_backend_with_wake_and_plane(backend2, plane2, &pg_cfg2, 1, wake2)?;
    let instance2 = AnyDbBuilder::new(pg_cfg2)
      .with_seed(false)
      .build_with_engine(engine2, Tso::ZERO)
      .await?;

    let stop2 = Shutdown::new();
    let trigger2 = stop2.clone();
    let serve_err2 = Rc::new(RefCell::new(None::<String>));
    let serve_err2_slot = Rc::clone(&serve_err2);
    let serve2 = spawn_local(async move {
      let res = serve_instance(
        cfg2,
        instance2,
        trigger2,
        move |eng: Rc<support::MockEngine>| Ok(support::opener(eng, cluster1.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await;
      if let Err(ref err) = res {
        *serve_err2_slot.borrow_mut() = Some(err.to_string());
      }
      res
    });

    wait_admin_uds_bound(&uds_path, || serve2.is_finished(), &serve_err2).await?;
    assert_health(admin_addr2.port(), 200, "ok").await?;

    // Default `postgres` database and explicit `app_db` both survive restart idempotently.
    let mut client2 = connect_pg_ready(
      pg_addr2.port(),
      "root@root",
      "prod-init-password",
      "postgres",
    )
    .await?;
    let res2 = client2
      .query("SELECT val FROM t_prod_boot WHERE id = 1")
      .await?;
    assert_eq!(res2.row_cnt(), 1);
    assert_eq!(res2.row_li[0][0].as_deref(), Some(b"boot-ok".as_slice()));
    client2.close().await;

    let mut app_client =
      connect_pg_ready(pg_addr2.port(), "root@root", "prod-init-password", "app_db").await?;
    let app_cur = app_client.query("SELECT current_database()").await?;
    assert_eq!(app_cur.row_cnt(), 1);
    assert_eq!(app_cur.row_li[0][0].as_deref(), Some(b"app_db".as_slice()));
    app_client.close().await;

    stop2.trigger();
    timeout(READY_DEADLINE, serve2).await???;
    Ok::<(), Box<dyn error::Error>>(())
  }));

  let _ = fs::remove_dir_all(&dir);
  result
}
