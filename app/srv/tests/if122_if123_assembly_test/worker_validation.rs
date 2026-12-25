use anydb_srv::role::{CompiledRoleMask, NodeRole, validate_node_roles};
#[cfg(not(feature = "worker_workerd"))]
use anydb_srv::{app::ServerApp, server::run_generic_topology};

#[cfg(feature = "role-consensus")]
use crate::common::free_tcp_port;
#[cfg(feature = "role-consensus")]
use crate::common::{admin_token, with_admin_token_env};
use crate::common::{base_cfg_without_dir, free_peer_block};

#[test]
fn if123_uncompiled_worker_role_is_rejected_at_startup() {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker]);
  cfg.engine.data_dir = None;
  cfg.node.peer_listen = None;
  cfg.node.kv_peer_li = vec![free_peer_block()];
  cfg.node.obj_peer_li = vec![free_peer_block()];

  let no_worker_mask = CompiledRoleMask {
    worker: false,
    ..CompiledRoleMask::current()
  };
  let mask_err = validate_node_roles(&cfg, no_worker_mask, &[])
    .expect_err("uncompiled worker role must fail validation");
  assert!(mask_err.to_string().contains("worker"), "{mask_err}");

  #[cfg(not(feature = "worker_workerd"))]
  {
    assert!(!CompiledRoleMask::current().worker);
    let err = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])
      .expect_err("missing worker runtime must fail validate_node_roles");
    assert!(err.to_string().contains("worker"), "{err}");

    let app_err = ServerApp::empty()
      .with_config(cfg.clone())
      .run()
      .expect_err("ServerApp::run must reject worker role without compiled runtime");
    assert!(app_err.to_string().contains("worker"), "{app_err}");

    let gen_err = run_generic_topology(cfg)
      .expect_err("generic topology must reject worker role without compiled runtime");
    assert!(gen_err.to_string().contains("worker"), "{gen_err}");
  }
}

#[test]
fn if123_worker_role_requires_kv_and_obj_backends() {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker]);
  cfg.engine.data_dir = None;
  cfg.node.peer_listen = None;
  let mask = CompiledRoleMask {
    worker: true,
    kv: true,
    obj: true,
    ..CompiledRoleMask::current()
  };

  let err_no_backends =
    validate_node_roles(&cfg, mask, &[]).expect_err("worker role without KV and Obj must fail");
  assert!(
    err_no_backends.to_string().contains("KV"),
    "{err_no_backends}"
  );

  cfg.node.kv_peer_li = vec![free_peer_block()];
  let err_no_obj =
    validate_node_roles(&cfg, mask, &[]).expect_err("worker role without Obj backend must fail");
  assert!(err_no_obj.to_string().contains("Object"), "{err_no_obj}");

  cfg.node.obj_peer_li = vec![free_peer_block()];
  let roles = validate_node_roles(&cfg, mask, &[]).expect("worker with kv+obj peers valid");
  assert!(roles.worker && !roles.sql && !roles.cron);
}

#[cfg(feature = "role-consensus")]
#[test]
fn if122_pure_consensus_mounts_witness_http_status() {
  with_admin_token_env(
    "worker_validation::if122_pure_consensus_mounts_witness_http_status",
    || {
      use core::time::Duration;
      use std::{
        env, fs,
        io::{Read, Write},
        net::{Shutdown as StdShutdown, TcpStream},
        process,
        thread::{Builder as ThreadBuilder, sleep as std_sleep},
        time::{SystemTime, UNIX_EPOCH},
      };

      use anydb_srv::server::run_generic_topology_until_unpinned;
      use hio_chan::mpmc;

      let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
      let dir = env::temp_dir().join(format!(
        "anydb-pure-cons-{}-{nonce}-{}",
        process::id(),
        free_tcp_port()
      ));
      let _ = fs::remove_dir_all(&dir);
      fs::create_dir_all(&dir).expect("create temp dir");
      let mut cfg = base_cfg_without_dir(vec![NodeRole::Consensus]);
      cfg.conf_dir = dir.clone();
      cfg.engine.data_dir = Some(dir.clone());
      cfg.node.peer_listen = Some(free_peer_block());
      let admin = cfg.admin_listen;
      let (stop_tx, stop_rx) = mpmc::null_async();
      let h = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
        .expect("spawn");
      let mut body = String::new();
      for _ in 0..120 {
        assert!(!h.is_finished(), "pure consensus node exited early");
        if let Ok(mut s) = TcpStream::connect(admin) {
          let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
          let tok = admin_token();
          let _ = s.write_all(
            format!(
              "GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
          );
          let _ = s.shutdown(StdShutdown::Write);
          let mut out = String::new();
          if s.read_to_string(&mut out).is_ok() && !out.is_empty() {
            body = out;
            if body.starts_with("HTTP/1.1 200") {
              break;
            }
          }
        }
        std_sleep(Duration::from_millis(40));
      }
      assert!(
        body.starts_with("HTTP/1.1 200"),
        "pure role-consensus /api/v1/witness/status failed: {body}"
      );
      drop(stop_tx);
      h.join().unwrap().unwrap();
      let _ = fs::remove_dir_all(&dir);
    },
  );
}
