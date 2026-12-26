//! Server startup safety gate (`bootstrap_completed`) and local `0600` admin UDS tests.

mod support;

use core::{cell::RefCell, time::Duration};
use std::{
  env, error, fs, io,
  net::{TcpListener, TcpStream as StdTcpStream},
  os::unix::fs::{FileTypeExt, PermissionsExt},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Instant,
};

use anydb_base::admin_uds::sign_recover_request;
use anydb_net::Shutdown;
use anydb_rel_sys::{CredentialRow, CredentialRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_srv::{
  admin::http::AdminState,
  config,
  server::{
    admin_uds::{
      AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, BootGate, ensure_startup_bootstrap,
      spawn_admin_uds_task,
    },
    bootstrap::ServerBootstrap,
    serve_instance,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream, uds::UnixStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

type TestResult = Result<(), Box<dyn error::Error>>;

const READY_DEADLINE: Duration = Duration::from_secs(15);

fn temp_dir(tag: &str) -> Result<PathBuf, Box<dyn error::Error>> {
  let pid = process::id();
  let mut root = env::temp_dir();
  let candidate = root.join(format!("au_{tag}_{pid}"));
  // Keep `uds_path` comfortably inside Unix `sun_path` bounds even under deep `$TMPDIR`.
  let dir = if candidate.join("admin_no_obj.sock").as_os_str().len() > 96 {
    root = PathBuf::from("/tmp");
    root.join(format!("au_{tag}_{pid}"))
  } else {
    candidate
  };
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_addr() -> Result<String, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.to_string())
}

fn is_0600_unix_socket(path: &Path) -> bool {
  let Ok(meta) = fs::symlink_metadata(path) else {
    return false;
  };
  meta.file_type().is_socket() && (meta.permissions().mode() & 0o777) == 0o600
}

async fn read_line_uds(stream: &mut UnixStream) -> Result<String, Box<dyn error::Error>> {
  let mut collected = Vec::new();
  loop {
    let (res, buf) = stream.read(vec![0u8; 1024]).await;
    let n = res.map_err(|err| err.to_string())?;
    if n == 0 {
      break;
    }
    let slice = &buf[..n];
    if let Some(pos) = slice.iter().position(|&b| b == b'\n') {
      collected.extend_from_slice(&slice[..pos]);
      break;
    }
    collected.extend_from_slice(slice);
  }
  Ok(String::from_utf8(collected)?)
}

async fn write_all_uds(
  stream: &mut UnixStream,
  data: Vec<u8>,
) -> Result<(), Box<dyn error::Error>> {
  let (res, _) = stream.write_all(data).await;
  res.map_err(|err| err.to_string())?;
  Ok(())
}

async fn send_uds_req_async(
  sock: &Path,
  build: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest, Box<dyn error::Error>>,
) -> Result<AdminUdsResponse, Box<dyn error::Error>> {
  let meta = fs::symlink_metadata(sock)?;
  if meta.permissions().mode() & 0o777 != 0o600 {
    return Err(Box::from(format!(
      "unexpected UDS socket permissions: {:o}",
      meta.permissions().mode() & 0o777
    )));
  }
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let challenge_line = read_line_uds(&mut stream).await?;
  let challenge: AdminUdsChallenge = sonic_rs::from_str(challenge_line.trim())?;
  let req = build(challenge)?;
  let mut payload = sonic_rs::to_string(&req)?;
  payload.push('\n');
  write_all_uds(&mut stream, payload.into_bytes()).await?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let resp_line = read_line_uds(&mut stream).await?;
  Ok(sonic_rs::from_str(resp_line.trim())?)
}

async fn http_get(port: u16, path: &str) -> Result<String, Box<dyn error::Error>> {
  let mut stream = TcpStream::connect(current_net_core(), format!("127.0.0.1:{port}"))
    .await
    .map_err(|err| err.to_string())?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
  let (res, _) = stream.write_all(req.into_bytes()).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let mut body = Vec::new();
  let mut buf = vec![0u8; 1024];
  loop {
    let (res, returned) = stream.read(buf).await;
    buf = returned;
    let n = res.map_err(|err| err.to_string())?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&buf[..n]);
  }
  Ok(String::from_utf8(body)?)
}

async fn http_get_eventually(port: u16, path: &str) -> Result<String, Box<dyn error::Error>> {
  let mut last_err = None;
  let deadline = Instant::now() + READY_DEADLINE;
  while Instant::now() < deadline {
    match http_get(port, path).await {
      Ok(resp) => return Ok(resp),
      Err(err) => {
        last_err = Some(err);
        sleep(Duration::from_millis(10)).await;
      }
    }
  }
  Err(last_err.unwrap_or_else(|| Box::from("admin HTTP listener did not become reachable")))
}

#[test]
fn uninitialized_gate_blocks_until_init_and_supports_recover_root() -> TestResult {
  let dir = temp_dir("gate")?;
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  let node_key = b"node-secret-material-for-admin-uds-test";
  fs::write(&key_path, node_key)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let admin_probe = TcpListener::bind("127.0.0.1:0")?;
  let admin_port = admin_probe.local_addr()?.port();
  drop(admin_probe);
  let admin_addr = format!("127.0.0.1:{admin_port}");
  let pg_addr = free_addr()?;
  let pg_port: u16 = pg_addr.rsplit(':').next().ok_or("port")?.parse()?;

  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &pg_addr,
      "--admin-listen",
      &admin_addr,
      "--admin-uds",
      uds_path.to_str().ok_or("utf8 sock")?,
      "--node-key",
      key_path.to_str().ok_or("utf8 key")?,
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (engine, _cluster) = support::engine_parts(&cfg.engine)?;
    let engine = Rc::new(engine);
    let boot_ready = ensure_startup_bootstrap(engine.tenant_plane()).await?;
    assert!(!boot_ready, "fresh cluster must start uninitialized");

    let stop = Shutdown::new();
    let boot_gate = BootGate::new(boot_ready);
    let rt_metric = Rc::new(anydb_runtime::RuntimeMetric::new());
    let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::clone(&rt_metric));
    let admin_state = AdminState::new(
      boot.snapshot(engine.node_id_wire(), 0),
      Some(rt_metric),
      Some(Rc::clone(boot.stat_li())),
      None,
    )
    .with_boot_ready(boot_gate.ready_flag());
    boot.spawn_admin(cfg.admin_listen, admin_state);
    spawn_admin_uds_task(
      Rc::clone(engine.tenant_plane()),
      uds_path.clone(),
      cfg.node_key.clone(),
      boot_gate.clone(),
      boot.stop(),
    )
    .await?;

    let gate_for_listener = boot_gate.clone();
    let stop_for_listener = stop.clone();
    let gated_listener = spawn_local(async move {
      if gate_for_listener.wait_ready(&stop_for_listener).await {
        let listener = TcpListener::bind(("127.0.0.1", pg_port))?;
        stop_for_listener.wait().await;
        drop(listener);
      }
      Ok::<(), io::Error>(())
    });

    assert!(
      is_0600_unix_socket(&uds_path),
      "0600 admin UDS listener did not bind"
    );

    let health_before = http_get_eventually(admin_port, "/healthz").await?;
    assert!(
      health_before.contains("503") && health_before.contains("uninitialized"),
      "expected 503 uninitialized before init, got: {health_before}"
    );
    let err = match StdTcpStream::connect(("127.0.0.1", pg_port)) {
      Ok(_) => {
        return Err(Box::from(
          "public PG listener must not bind before bootstrap_completed",
        ));
      }
      Err(err) => err,
    };
    assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);

    let init_resp = send_uds_req_async(&uds_path, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-pass-1"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(init_resp.ok, "init failed: {}", init_resp.message);

    // Second init must fail idempotently without rotating password or failing server.
    let second_init = send_uds_req_async(&uds_path, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("other-pass"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!second_init.ok);
    assert!(second_init.message.contains("bootstrap_completed"));

    let deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < deadline {
      let health = http_get_eventually(admin_port, "/healthz").await?;
      if health.contains("200") {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    let health_after = http_get_eventually(admin_port, "/healthz").await?;
    assert!(health_after.contains("200") && health_after.contains("ok"));

    let mut listener_open = false;
    let listener_deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < listener_deadline {
      if StdTcpStream::connect(("127.0.0.1", pg_port)).is_ok() {
        listener_open = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      listener_open,
      "public PG listener must open once bootstrap_completed is set"
    );

    // Invalid signature must be rejected.
    let bad_recover = send_uds_req_async(&uds_path, |ch| {
      Ok(AdminUdsRequest::RecoverRoot {
        nonce_hex: ch.nonce_hex,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-2"),
        signature_hex: String::from("deadbeef"),
      })
    })
    .await?;
    assert!(!bad_recover.ok);

    // Valid node-key HMAC-SHA256 signature must rotate root credential.
    let ok_recover = send_uds_req_async(&uds_path, |ch| {
      let signature_hex = sign_recover_request(
        node_key,
        &ch.nonce_hex,
        ch.ts_ms,
        "root",
        "recovered-pass-2",
      )?;
      Ok(AdminUdsRequest::RecoverRoot {
        nonce_hex: ch.nonce_hex,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-2"),
        signature_hex,
      })
    })
    .await?;
    assert!(ok_recover.ok, "recover failed: {}", ok_recover.message);

    // Verify rotated credential inside TenantPlane.
    let txn = engine
      .tenant_plane()
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        CredentialRow::TABLE,
      )
      .await?;
    let cred = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: TenantId::ROOT.get(),
        credential_id: 1,
      },
    )
    .await?
    .ok_or("root credential missing after recover-root")?;
    txn.rollback().await?;
    assert_eq!(cred.cred_key, "root");
    assert!(!cred.disabled);
    assert_eq!(cred.verifier, b"recovered-pass-2");

    stop.trigger();
    gated_listener.await.map_err(|err| err.to_string())??;
    boot.drain_under_grace(Vec::new()).await;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn serve_instance_binds_admin_uds_and_supports_recover_root() -> TestResult {
  let dir = temp_dir("serve_instance")?;
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  let node_key = b"node-secret-material-for-serve-instance-test";
  fs::write(&key_path, node_key)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let admin_probe = TcpListener::bind("127.0.0.1:0")?;
  let admin_port = admin_probe.local_addr()?.port();
  drop(admin_probe);
  let admin_addr = format!("127.0.0.1:{admin_port}");
  let pg_addr = free_addr()?;

  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &pg_addr,
      "--admin-listen",
      &admin_addr,
      "--admin-uds",
      uds_path.to_str().ok_or("utf8 sock")?,
      "--node-key",
      key_path.to_str().ok_or("utf8 key")?,
      "--worker-core-cnt",
      "1",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve_err: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    let serve_err_slot = Rc::clone(&serve_err);
    let serve = spawn_local(async move {
      let res = serve_instance(
        cfg,
        instance,
        trigger,
        move |eng: Rc<support::MockEngine>| Ok(support::opener(eng, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await;
      if let Err(ref err) = res {
        *serve_err_slot.borrow_mut() = Some(err.to_string());
      }
      res
    });

    let deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < deadline {
      if is_0600_unix_socket(&uds_path) {
        break;
      }
      if serve.is_finished() {
        let msg = serve_err
          .borrow()
          .clone()
          .unwrap_or_else(|| String::from("exited Ok(()) unexpectedly"));
        return Err(Box::from(format!(
          "serve_instance exited before binding admin uds: {msg}"
        )));
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      is_0600_unix_socket(&uds_path),
      "0600 admin UDS listener did not bind (serve_finished={}, serve_err={:?})",
      serve.is_finished(),
      serve_err.borrow()
    );

    let health = http_get_eventually(admin_port, "/healthz").await?;
    assert!(
      health.contains("200") && health.contains("ok"),
      "expected 200 ok for initialized instance, got: {health}"
    );

    let second_init = send_uds_req_async(&uds_path, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("other-pass"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!second_init.ok);
    assert!(second_init.message.contains("bootstrap_completed"));

    let ok_recover = send_uds_req_async(&uds_path, |ch| {
      let signature_hex = sign_recover_request(
        node_key,
        &ch.nonce_hex,
        ch.ts_ms,
        "root",
        "recovered-pass-3",
      )?;
      Ok(AdminUdsRequest::RecoverRoot {
        nonce_hex: ch.nonce_hex,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-3"),
        signature_hex,
      })
    })
    .await?;
    assert!(ok_recover.ok, "recover failed: {}", ok_recover.message);

    let txn = engine
      .tenant_plane()
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        CredentialRow::TABLE,
      )
      .await?;
    let cred = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: TenantId::ROOT.get(),
        credential_id: 1,
      },
    )
    .await?
    .ok_or("root credential missing after recover-root")?;
    txn.rollback().await?;
    assert_eq!(cred.cred_key, "root");
    assert!(!cred.disabled);
    assert_eq!(cred.verifier, b"recovered-pass-3");

    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn admin_uds_slow_client_does_not_block_concurrent_admin_requests() -> TestResult {
  let dir = temp_dir("slow_client")?;
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  let node_key = b"node-secret-material-for-concurrent-uds-test";
  fs::write(&key_path, node_key)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let admin_probe = TcpListener::bind("127.0.0.1:0")?;
  let admin_port = admin_probe.local_addr()?.port();
  drop(admin_probe);
  let cfg = config::build_cfg(
    &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &free_addr()?,
      "--admin-listen",
      &format!("127.0.0.1:{admin_port}"),
      "--admin-uds",
      uds_path.to_str().ok_or("utf8 sock")?,
      "--node-key",
      key_path.to_str().ok_or("utf8 key")?,
    ])?,
    config::FileCfg::default(),
  )?;

  let rt = Runtime::new()?;
  rt.block_on(async {
    let (engine, _cluster) = support::engine_parts(&cfg.engine)?;
    let engine = Rc::new(engine);
    let boot_ready = ensure_startup_bootstrap(engine.tenant_plane()).await?;
    let stop = Shutdown::new();
    let boot_gate = BootGate::new(boot_ready);
    spawn_admin_uds_task(
      Rc::clone(engine.tenant_plane()),
      uds_path.clone(),
      cfg.node_key.clone(),
      boot_gate,
      &stop,
    )
    .await?;

    // Client 1 connects, consumes the challenge, and stalls silently for 2 seconds.
    let mut slow_client = UnixStream::connect(current_net_core(), &uds_path)
      .await
      .map_err(|err| err.to_string())?;
    let _challenge = read_line_uds(&mut slow_client).await?;

    // Client 2 must be accepted and complete Init immediately (< 1s), not blocked by Client 1!
    let t0 = Instant::now();
    let init_resp = timeout(
      Duration::from_secs(1),
      send_uds_req_async(&uds_path, |_| {
        Ok(AdminUdsRequest::Init {
          admin_user: String::from("root"),
          password: String::from("init-pass-concurrent"),
          engine_mask: u64::MAX,
        })
      }),
    )
    .await
    .map_err(|_| "client 2 blocked behind silent client 1")??;
    assert!(init_resp.ok, "init failed: {}", init_resp.message);
    assert!(
      t0.elapsed() < Duration::from_secs(1),
      "client 2 took {:?}, expected non-blocking concurrent accept",
      t0.elapsed()
    );

    drop(slow_client);
    stop.trigger();
    let cleanup_deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < cleanup_deadline {
      if !uds_path.exists() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(feature = "mail_send")]
#[test]
fn admin_uds_init_seeds_root_mail_cname_base_idempotently() -> TestResult {
  use anydb_mail_core::{MailPlane, SCOPE_PLATFORM_DEFAULT};
  use anydb_mock_obj::MemObjStore;
  use anydb_srv::{
    server::admin_uds::{AdminMailInitCfg, spawn_admin_uds_task_with_mail},
    service::init_root_mail_base,
  };

  let dir = temp_dir("mail_init")?;
  let uds_fresh = dir.join("admin_fresh.sock");
  let uds_pre = dir.join("admin_pre.sock");
  let uds_no_obj = dir.join("admin_no_obj.sock");
  let key_path = dir.join("node.key");
  fs::write(&key_path, b"node-secret-for-mail-init-test")?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let rt = Runtime::new()?;
  rt.block_on(async {
    // 1. Fresh cluster with ObjStore + root_base creates verified root mail_cname_base (`base_id = 1`).
    let cfg1 = config::build_cfg(
      &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
        "anydbd",
        "--pg-plain-listen",
        &free_addr()?,
        "--admin-listen",
        &free_addr()?,
        "--admin-uds",
        uds_fresh.to_str().ok_or("utf8 sock")?,
        "--node-key",
        key_path.to_str().ok_or("utf8 key")?,
      ])?,
      config::FileCfg::default(),
    )?;
    let (engine1, _cluster1) = support::engine_parts(&cfg1.engine)?;
    let engine1 = Rc::new(engine1);
    let obj1 = MemObjStore::new();
    let stop1 = Shutdown::new();
    let gate1 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine1.tenant_plane()),
      uds_fresh.clone(),
      cfg1.node_key.clone(),
      gate1.clone(),
      &stop1,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: Some(obj1.clone()),
        root_base: Some(String::from("mail-base.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_fresh));

    let init_ok = send_uds_req_async(&uds_fresh, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-1"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(init_ok.ok, "init failed: {}", init_ok.message);
    assert!(gate1.is_ready());

    let mail_plane1 = MailPlane::new(engine1.backend.clone(), obj1.clone())?;
    let base1 = mail_plane1
      .cname_base_by_name(TenantId::ROOT, "mail-base.example")
      .await?
      .ok_or("root mail_cname_base missing after anydb init")?;
    assert_eq!(base1.base_id, 1);
    assert_eq!(base1.base_domain_norm, "mail-base.example");
    assert!(base1.is_root_ptr_base);
    assert!(base1.ns_verified);

    let second_init = send_uds_req_async(&uds_fresh, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-2"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!second_init.ok);
    assert!(second_init.message.contains("bootstrap_completed"));

    init_root_mail_base(
      engine1.backend.clone(),
      obj1.clone(),
      "mail-base.example",
      99,
    )
    .await?;
    let base1_again = mail_plane1
      .cname_base_by_name(TenantId::ROOT, "mail-base.example")
      .await?
      .ok_or("root mail_cname_base missing after idempotent call")?;
    assert_eq!(base1_again.base_id, 1);
    assert!(base1_again.ns_verified);
    stop1.trigger();

    // 2. Pre-existing unverified root mail_cname_base is reused idempotently and marked ns_verified.
    let (engine2, _cluster2) = support::engine_parts(&cfg1.engine)?;
    let engine2 = Rc::new(engine2);
    let obj2 = MemObjStore::new();
    let mail_plane2 = MailPlane::new(engine2.backend.clone(), obj2.clone())?;
    let pre = mail_plane2
      .create_cname_base(
        TenantId::ROOT,
        "preseeded.example",
        SCOPE_PLATFORM_DEFAULT,
        true,
        1,
      )
      .await?;
    assert!(!pre.ns_verified);
    let stop2 = Shutdown::new();
    let gate2 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine2.tenant_plane()),
      uds_pre.clone(),
      cfg1.node_key.clone(),
      gate2.clone(),
      &stop2,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: Some(obj2),
        root_base: Some(String::from("preseeded.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_pre));
    let pre_resp = send_uds_req_async(&uds_pre, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-3"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(pre_resp.ok, "preseeded init failed: {}", pre_resp.message);
    let verified = mail_plane2
      .cname_base_by_name(TenantId::ROOT, "preseeded.example")
      .await?
      .ok_or("preseeded root mail_cname_base missing")?;
    assert_eq!(verified.base_id, pre.base_id);
    assert!(verified.ns_verified);
    stop2.trigger();

    // 3. mail_enabled + root_base without ObjStore fails explicitly before bootstrapping cluster.
    let (engine3, _cluster3) = support::engine_parts(&cfg1.engine)?;
    let engine3 = Rc::new(engine3);
    let stop3 = Shutdown::new();
    let gate3 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine3.tenant_plane()),
      uds_no_obj.clone(),
      cfg1.node_key.clone(),
      gate3.clone(),
      &stop3,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: None::<MemObjStore>,
        root_base: Some(String::from("mail-base.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_no_obj));
    let err_resp = send_uds_req_async(&uds_no_obj, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-4"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!err_resp.ok);
    assert!(err_resp.message.contains("ObjStore"));
    assert!(!gate3.is_ready());
    assert!(!engine3.tenant_plane().is_bootstrap_completed().await?);
    stop3.trigger();

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
