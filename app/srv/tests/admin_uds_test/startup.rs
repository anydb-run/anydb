//! A failed startup must release its listeners without stopping another instance.

use std::{
  error::Error as StdError,
  fs,
  net::{SocketAddr, TcpListener},
  os::unix::{
    fs::{MetadataExt, PermissionsExt, symlink},
    net::UnixListener,
  },
  path::Path,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_srv::{DaemonCfg, config, server};
#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
use anydb_srv::{error::Error, role::NodeRole};
use clap_args::clap::Command;
use hio::{Either, Runtime, current_net_core, select, spawn_local, uds::UnixStream};
use hio_chan::oneshot;
use hio_exec::{sleep, timeout};

#[path = "../support/port_window.rs"]
mod port_window;

use port_window::{cursor_for, port_free};

use super::{
  READY_DEADLINE, TestResult, assert_health, is_0600_unix_socket, read_uds_frame,
  socket_dir::unique_dir, support,
};

/// Picks a free loopback port outside the kernel ephemeral window.
///
/// The host ephemeral window is read at run time, so a container that lowered
/// `ip_local_port_range` still yields a candidate no parallel
/// `TcpListener::bind("127.0.0.1:0")` of another test process can claim during
/// the gap before the server under test binds it. Candidates come from a
/// process-wide cursor of the lower private half, so concurrent tests of this
/// binary never share a candidate either.
///
/// A candidate stays unowned until the instance that binds it starts, so every
/// startup probes its own candidate instead of reusing one across rounds: a
/// port kept for the whole test is claimable by a neighbouring test process.
pub(super) fn free_addr() -> Result<String, Box<dyn StdError>> {
  let cursor = cursor_for(false);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span {
    let port = cursor.next_port(1);
    if port_free(port) {
      // The probe socket is dropped here; the caller binds immediately after,
      // and `assert_released` proves no other process claims the port between.
      return Ok(format!("127.0.0.1:{port}"));
    }
  }
  Err(Box::from(format!(
    "no free loopback test port in {start}..={end}"
  )))
}

/// Extracts the port of a loopback `addr` produced by [`free_addr`].
pub(super) fn addr_port(addr: &str) -> Result<u16, Box<dyn StdError>> {
  Ok(addr.rsplit(':').next().ok_or("port")?.parse()?)
}

fn config_for(dir: &Path) -> Result<DaemonCfg, Box<dyn StdError>> {
  let args = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    "127.0.0.1:0",
    "--admin-listen",
    &free_addr()?,
    "--worker-core-cnt",
    "1",
  ])?;
  let mut cfg = config::build_cfg(&args, config::FileCfg::default())?;
  cfg.conf_dir = dir.to_owned();
  cfg.admin_uds = Some(dir.join("admin.sock"));
  cfg.node_key = None;
  Ok(cfg)
}

/// Asserts a failed startup already released `addr` by rebinding it at once.
///
/// The address is taken from the safe test port range of `free_addr`, so a
/// single plain bind must succeed; no delay or retry may mask a leaked socket.
fn assert_released(addr: SocketAddr) -> TestResult {
  let listener = TcpListener::bind(addr)?;
  drop(listener);
  Ok(())
}

async fn embedded(cfg: DaemonCfg, stop: Shutdown) -> TestResult {
  let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
  server::serve_instance(
    cfg,
    instance,
    stop,
    move |eng: Rc<support::MockEngine>| Ok(support::opener(eng, cluster.clone())),
    support::hook,
    support::NoModuleListener,
  )
  .await?;
  Ok(())
}

#[test]
fn binding_failure_does_not_leave_admin_or_stop_siblings() -> TestResult {
  let dir = unique_dir("uds-boot");
  let sibling_dir = unique_dir("uds-sib");
  let sibling_cfg = config_for(&sibling_dir)?;
  let sibling_port = sibling_cfg.admin_listen.port();
  let sibling_path = sibling_dir.join("admin.sock");
  let (tx, rx) = oneshot::channel::<()>();
  // Each reactor may own only one infrastructure core. Forward the parent
  // signal across threads, keeping both shutdown latches local to their core.
  let sibling =
    thread::Builder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || -> Result<(), String> {
        let rt = Runtime::new().map_err(|err| err.to_string())?;
        rt.block_on(Box::pin(async {
          let stop = Shutdown::new();
          let mut task = spawn_local(embedded(sibling_cfg, stop.clone()));
          // A dropped sender also terminates this service on test failure.
          match select(rx, &mut task).await {
            Either::Left(_) => {
              stop.trigger();
              timeout(READY_DEADLINE, task)
                .await
                .map_err(|err| err.to_string())?
            }
            Either::Right(res) => res,
          }
          .map_err(|err| err.to_string())?
          .map_err(|err| err.to_string())
        }))
      })?;
  let result = Runtime::new()?.block_on(Box::pin(async {
    let shared = Shutdown::new();
    let watcher = shared.clone();
    let bridge = spawn_local(async move {
      watcher.wait().await;
      tx.send(())
    });
    assert_health(sibling_port, 200, "ok")
      .await
      .map_err(|e| format!("sibling health: {e}"))?;
    assert!(is_0600_unix_socket(&sibling_path));

    for round in 0..3 {
      for (bad_path, reason) in [
        (dir.join("x".repeat(108)), "sun_path"),
        (sibling_path.clone(), "failed to bind admin uds"),
      ] {
        // Every failed startup probes its own admin candidate, so a published
        // port is only unowned while the instance that binds it is starting.
        let mut invalid = config_for(&dir)?;
        invalid.admin_uds = Some(bad_path);
        let addr = invalid.admin_listen;
        let failed = spawn_local(embedded(invalid, shared.clone()));
        let err = timeout(READY_DEADLINE, failed)
          .await??
          .expect_err("invalid UDS");
        assert!(err.to_string().contains(reason), "round {round}: {err}");
        assert!(!shared.hit());
        assert_health(sibling_port, 200, "ok")
          .await
          .map_err(|e| format!("sibling health: {e}"))?;
        assert!(!sibling.is_finished());
        assert_released(addr)?;
        // The owner of the occupied path must still serve its own challenge.
        assert!(
          is_0600_unix_socket(&sibling_path),
          "occupied socket disappeared in round {round}"
        );
        let mut socket = UnixStream::connect(current_net_core(), &sibling_path)
          .await
          .map_err(|e| format!("reconnect to original UDS: {e}"))?;
        let frame = timeout(READY_DEADLINE, read_uds_frame(&mut socket))
          .await?
          .map_err(|e| format!("owner challenge: {e}"))?;
        let _: super::AdminUdsChallenge = super::decode_uds_payload(&frame)?;
        drop(socket);
      }
    }

    // A closed socket leaves a stale entry. Only the driver may reclaim it.
    let stale = dir.join("admin.sock");
    drop(UnixListener::bind(&stale)?);
    assert!(stale.exists());
    let cfg = config_for(&dir)?;
    let addr = cfg.admin_listen;
    let own_stop = shared.child();
    let replacement = spawn_local(embedded(cfg, own_stop.clone()));
    assert_health(addr.port(), 200, "ok")
      .await
      .map_err(|e| format!("replacement health: {e}"))?;
    assert!(!replacement.is_finished());
    own_stop.trigger();
    timeout(READY_DEADLINE, replacement).await???;
    assert!(!dir.join("admin.sock").exists());
    assert!(!shared.hit());
    assert_health(sibling_port, 200, "ok")
      .await
      .map_err(|e| format!("sibling health: {e}"))?;
    shared.trigger();
    timeout(READY_DEADLINE, bridge)
      .await??
      .map_err(|_| "sibling already stopped")?;
    Ok::<(), Box<dyn StdError>>(())
  }));
  sibling.join().map_err(|_| "sibling panicked")??;
  assert!(!sibling_path.exists());
  fs::remove_dir_all(&sibling_dir)?;
  fs::remove_dir_all(&dir)?;
  result
}

#[test]
fn cancelled_instance_reclaims_admin_listeners_without_stopping_sibling() -> TestResult {
  let dir = unique_dir("uds-cancel");
  let sibling_dir = unique_dir("uds-cancel-sib");
  let sibling_cfg = config_for(&sibling_dir)?;
  let sibling_port = sibling_cfg.admin_listen.port();
  let sibling_path = sibling_dir.join("admin.sock");
  let (tx, rx) = oneshot::channel::<()>();
  // A reactor owns the process singleton instance slot, so the sibling must
  // run on its own thread and the cancelled instance keeps the main one.
  let sibling =
    thread::Builder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || -> Result<(), String> {
        let rt = Runtime::new().map_err(|err| err.to_string())?;
        rt.block_on(Box::pin(async {
          let stop = Shutdown::new();
          let mut task = spawn_local(embedded(sibling_cfg, stop.clone()));
          // A dropped sender also terminates this service on test failure.
          match select(rx, &mut task).await {
            Either::Left(_) => {
              stop.trigger();
              timeout(READY_DEADLINE, task)
                .await
                .map_err(|err| err.to_string())?
            }
            Either::Right(res) => res,
          }
          .map_err(|err| err.to_string())?
          .map_err(|err| err.to_string())
        }))
      })?;
  let result = Runtime::new()?.block_on(Box::pin(async {
    let sibling_signal = Shutdown::new();
    let watcher = sibling_signal.clone();
    let bridge = spawn_local(async move {
      watcher.wait().await;
      tx.send(())
    });
    assert_health(sibling_port, 200, "ok")
      .await
      .map_err(|e| format!("sibling health: {e}"))?;
    assert!(is_0600_unix_socket(&sibling_path));

    let cfg = config_for(&dir)?;
    let admin_addr = cfg.admin_listen;
    let uds_path = dir.join("admin.sock");
    let stop = Shutdown::new();
    let target = spawn_local(embedded(cfg, stop.clone()));
    assert_health(admin_addr.port(), 200, "ok")
      .await
      .map_err(|e| format!("target health: {e}"))?;
    assert!(is_0600_unix_socket(&uds_path));

    target.abort();
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
      if !uds_path.exists() && assert_released(admin_addr).is_ok() {
        break;
      }
      if Instant::now() >= deadline {
        return Err(Box::from(format!(
          "cancelled instance leaked admin listeners (uds_exists={}, addr={admin_addr})",
          uds_path.exists()
        )));
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(!stop.hit());
    assert_health(sibling_port, 200, "ok")
      .await
      .map_err(|e| format!("sibling health: {e}"))?;
    assert!(is_0600_unix_socket(&sibling_path));
    sibling_signal.trigger();
    timeout(READY_DEADLINE, bridge)
      .await??
      .map_err(|_| "sibling already stopped")?;
    Ok::<(), Box<dyn StdError>>(())
  }));
  sibling.join().map_err(|_| "sibling panicked")??;
  let _ = fs::remove_dir_all(&sibling_dir);
  let _ = fs::remove_dir_all(&dir);
  result
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn single_instance_preserves_bind_error_and_releases_admin_address() -> TestResult {
  let dir = unique_dir("admin-boot");
  let result = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mut cfg = config_for(&dir)?;
    cfg.engine.shared.node_id = Some(1);
    cfg.engine.shared.data_dir = Some(dir.clone());
    cfg.node.enabled_role_li = vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Obj];
    cfg.admin_uds = Some(dir.join("x".repeat(108)));
    let addr = cfg.admin_listen;
    let err = timeout(READY_DEADLINE, server::serve(cfg, stop.clone()))
      .await?
      .expect_err("invalid UDS");
    assert!(
      matches!(err, Error::Invalid(ref text) if text.contains("sun_path")),
      "{err}"
    );
    assert!(!stop.hit());

    let mut retry = config_for(&dir)?;
    retry.admin_listen = addr;
    let service = spawn_local(embedded(retry, stop.clone()));
    assert_health(addr.port(), 200, "ok")
      .await
      .map_err(|e| format!("replacement health: {e}"))?;
    assert!(!service.is_finished());
    stop.trigger();
    timeout(READY_DEADLINE, service).await???;
    Ok::<(), Box<dyn StdError>>(())
  }));
  fs::remove_dir_all(&dir)?;
  result
}

#[test]
fn occupied_or_protected_admin_paths_keep_their_owner() -> TestResult {
  let dir = unique_dir("uds-guard");
  let regular = dir.join("file");
  let link = dir.join("link");
  let protected = dir.join("deny");
  fs::write(&regular, b"owned by someone else")?;
  symlink(&regular, &link)?;
  let owner = UnixListener::bind(&protected)?;
  fs::set_permissions(&protected, fs::Permissions::from_mode(0o000))?;
  let result = Runtime::new()?.block_on(Box::pin(async {
    let shared = Shutdown::new();
    for path in [&regular, &link, &protected] {
      let before = fs::symlink_metadata(path)?;
      // Each round probes its own admin candidate right before the instance
      // binds it. One candidate reused by every round stays unowned for the
      // whole test, so a concurrent test on the host can claim it and make the
      // release rebind fail with `AddrInUse`.
      let mut cfg = config_for(&dir)?;
      cfg.admin_uds = Some(path.clone());
      let addr = cfg.admin_listen;
      let task = spawn_local(embedded(cfg, shared.clone()));
      let err = timeout(READY_DEADLINE, task)
        .await??
        .expect_err("occupied UDS path");
      assert!(
        err.to_string().contains("failed to bind admin uds"),
        "{err}"
      );
      let after = fs::symlink_metadata(path)?;
      assert_eq!(
        (after.dev(), after.ino(), after.mode()),
        (before.dev(), before.ino(), before.mode())
      );
      assert!(!shared.hit());
      assert_released(addr)?;
    }
    assert_eq!(fs::read(&regular)?, b"owned by someone else");
    assert_eq!(fs::read_link(&link)?, regular);
    Ok::<(), Box<dyn StdError>>(())
  }));
  drop(owner);
  fs::remove_dir_all(&dir)?;
  result
}
