//! Server startup safety gate (`bootstrap_completed`) and local `0600` admin UDS tests.

#[path = "admin_uds_test/df1_48_frame_reject.rs"]
mod df1_48_frame_reject;
#[path = "admin_uds_test/la5_19_accept_backoff.rs"]
mod la5_19_accept_backoff;
#[cfg(feature = "mail_send")]
#[path = "admin_uds_test/mail_init.rs"]
mod mail_init;
#[path = "support/socket_dir.rs"]
mod socket_dir;
#[path = "admin_uds_test/startup.rs"]
mod startup;
mod support;

use core::{cell::RefCell, str::from_utf8, time::Duration};
use std::{
  env, error, fs, io,
  net::{TcpListener, TcpStream as StdTcpStream},
  os::unix::fs::{FileTypeExt, PermissionsExt},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Instant,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
  sign_recover_request,
};
use anydb_net::Shutdown;
use anydb_pg_proto::ServerSecret;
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
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent};
pub(crate) use startup::{addr_port, free_addr};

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
  let challenge_buf = read_uds_frame(&mut stream).await?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&challenge_buf)?;
  let req = build(challenge)?;
  let frame = encode_uds_frame(&req)?;
  write_all_uds(&mut stream, frame).await?;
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
  if body.is_empty() {
    return Err(io::Error::new(
      io::ErrorKind::UnexpectedEof,
      "empty HTTP response",
    ));
  }
  String::from_utf8(body).map_err(io::Error::other)
}

fn is_retryable_health_err(err: &io::Error) -> bool {
  matches!(
    err.kind(),
    io::ErrorKind::ConnectionRefused
      | io::ErrorKind::ConnectionReset
      | io::ErrorKind::UnexpectedEof
      | io::ErrorKind::BrokenPipe
      | io::ErrorKind::WouldBlock
      | io::ErrorKind::TimedOut
  )
}

async fn assert_health(port: u16, status: u16, body: &str) -> TestResult {
  // The HTTP listener starts before the bootstrap gate is checked.
  // Retry transient connect/read/reconnect races within the existing deadline.
  timeout(READY_DEADLINE, async {
    loop {
      match get_health(port).await {
        Err(err) if is_retryable_health_err(&err) => {}
        Err(err) => return Err(err.into()),
        Ok(response) => {
          let (headers, payload) = response.split_once("\r\n\r\n").expect("HTTP response");
          let code = headers
            .split_ascii_whitespace()
            .nth(1)
            .expect("status")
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
  .await?
}

#[test]
fn uninitialized_gate_blocks_until_init_and_supports_recover_root() -> TestResult {
  let dir = temp_dir("gate")?;
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  let node_key = b"node-secret-material-for-admin-uds-test";
  fs::write(&key_path, node_key)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let admin_addr = free_addr()?;
  let admin_port = addr_port(&admin_addr)?;
  let pg_addr = free_addr()?;
  let pg_port = addr_port(&pg_addr)?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
    let rt_metric = Rc::new(anydb_runtime_meta::RuntimeMetric::new());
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

    assert_health(admin_port, 503, "uninitialized").await?;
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
    assert!(
      init_resp
        .api_token
        .as_deref()
        .is_some_and(|token| token.starts_with("adb1.")),
      "init must return a one-time adb1 root token"
    );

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

    assert_health(admin_port, 200, "ok").await?;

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

    // Cross-connection stale challenge replay must be rejected even with a valid signature.
    let mut stale_stream = UnixStream::connect(current_net_core(), &uds_path)
      .await
      .map_err(|err| err.to_string())?;
    let stale_ch: AdminUdsChallenge =
      decode_uds_payload(&read_uds_frame(&mut stale_stream).await?)?;
    drop(stale_stream);
    let stale_recover = send_uds_req_async(&uds_path, |_| {
      let sig = sign_recover_request(
        node_key,
        &stale_ch.nonce,
        stale_ch.ts_ms,
        "root",
        "recovered-pass-2",
      )?;
      Ok(AdminUdsRequest::RecoverRoot {
        nonce: stale_ch.nonce,
        ts_ms: stale_ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-2"),
        signature: sig,
      })
    })
    .await?;
    assert!(!stale_recover.ok, "stale challenge replay must fail");

    // Invalid signature must be rejected.
    let bad_recover = send_uds_req_async(&uds_path, |ch| {
      Ok(AdminUdsRequest::RecoverRoot {
        nonce: ch.nonce,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-2"),
        signature: [0xDE; 32],
      })
    })
    .await?;
    assert!(!bad_recover.ok);

    // Valid node-key HMAC-SHA256 signature must rotate root credential.
    let ok_recover = send_uds_req_async(&uds_path, |ch| {
      let signature =
        sign_recover_request(node_key, &ch.nonce, ch.ts_ms, "root", "recovered-pass-2")?;
      Ok(AdminUdsRequest::RecoverRoot {
        nonce: ch.nonce,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-2"),
        signature,
      })
    })
    .await?;
    assert!(ok_recover.ok, "recover failed: {}", ok_recover.message);
    assert!(
      ok_recover
        .api_token
        .as_deref()
        .is_some_and(|token| token.starts_with("adb1.")),
      "recover-root must return a one-time adb1 root token"
    );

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
    let verifier = from_utf8(&cred.verifier)?;
    assert!(verifier.starts_with("SCRAM-SHA-256$"));
    assert_eq!(ServerSecret::parse(verifier)?.encode(), verifier);

    stop.trigger();
    gated_listener.await.map_err(|err| err.to_string())??;
    boot.drain_under_grace(Vec::new()).await;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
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

  let admin_addr = free_addr()?;
  let admin_port = addr_port(&admin_addr)?;
  let pg_addr = free_addr()?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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

    assert_health(admin_port, 200, "ok").await?;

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
      let signature =
        sign_recover_request(node_key, &ch.nonce, ch.ts_ms, "root", "recovered-pass-3")?;
      Ok(AdminUdsRequest::RecoverRoot {
        nonce: ch.nonce,
        ts_ms: ch.ts_ms,
        admin_user: String::from("root"),
        new_password: String::from("recovered-pass-3"),
        signature,
      })
    })
    .await?;
    assert!(ok_recover.ok, "recover failed: {}", ok_recover.message);
    assert!(
      ok_recover
        .api_token
        .as_deref()
        .is_some_and(|token| token.starts_with("adb1.")),
      "recover-root must return a one-time adb1 root token"
    );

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
    let verifier = from_utf8(&cred.verifier)?;
    assert!(verifier.starts_with("SCRAM-SHA-256$"));
    assert_eq!(ServerSecret::parse(verifier)?.encode(), verifier);

    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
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

  let admin_addr = free_addr()?;
  let cfg = config::build_cfg(
    &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &free_addr()?,
      "--admin-listen",
      &admin_addr,
      "--admin-uds",
      uds_path.to_str().ok_or("utf8 sock")?,
      "--node-key",
      key_path.to_str().ok_or("utf8 key")?,
    ])?,
    config::FileCfg::default(),
  )?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
    let _challenge = read_uds_frame(&mut slow_client).await?;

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
      init_resp
        .api_token
        .as_deref()
        .is_some_and(|token| token.starts_with("adb1.")),
      "init must return a one-time adb1 root token"
    );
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
    assert!(!uds_path.exists(), "uds socket still exists");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
