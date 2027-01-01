#[cfg(feature = "role-consensus")]
use core::time::Duration;
#[cfg(feature = "role-consensus")]
use std::{
  io::{Read, Write},
  os::unix::net::UnixStream,
  path::Path,
};

#[cfg(feature = "role-consensus")]
use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_srv::role::{CompiledRoleMask, NodeRole, validate_node_roles};
#[cfg(feature = "role-consensus")]
use anydb_srv::server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse};
#[cfg(not(feature = "worker_workerd"))]
use anydb_srv::{app::ServerApp, server::run_generic_topology};

use crate::common::{TestResult, base_cfg_without_dir, free_peer_block, test_ctx, test_err};
#[cfg(feature = "role-consensus")]
use crate::common::{join_thread, unique_dir, with_isolated_test_env};

#[cfg(feature = "role-consensus")]
fn connect_witness_uds(sock: &Path) -> TestResult<UnixStream> {
  let conn = UnixStream::connect(sock).map_err(|err| test_err("connect witness admin UDS", err))?;
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(|err| test_err("witness UDS timeout", err))?;
  Ok(conn)
}

#[cfg(feature = "role-consensus")]
fn send_uds_request(conn: &mut UnixStream, req: &AdminUdsRequest) -> TestResult<AdminUdsResponse> {
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn
    .read_exact(&mut hdr)
    .map_err(|err| test_err("witness challenge header", err))?;
  let ch_len = decode_uds_frame_len(hdr).map_err(|err| test_err("witness challenge len", err))?;
  let mut ch_buf = vec![0_u8; ch_len];
  conn
    .read_exact(&mut ch_buf)
    .map_err(|err| test_err("witness challenge body", err))?;
  let _challenge: AdminUdsChallenge =
    decode_uds_payload(&ch_buf).map_err(|err| test_err("decode witness challenge", err))?;
  let frame = encode_uds_frame(req).map_err(|err| test_err("encode witness request", err))?;
  conn
    .write_all(&frame)
    .map_err(|err| test_err("write witness request", err))?;
  conn
    .flush()
    .map_err(|err| test_err("flush witness request", err))?;
  conn
    .read_exact(&mut hdr)
    .map_err(|err| test_err("witness response header", err))?;
  let resp_len = decode_uds_frame_len(hdr).map_err(|err| test_err("witness response len", err))?;
  let mut resp_buf = vec![0_u8; resp_len];
  conn
    .read_exact(&mut resp_buf)
    .map_err(|err| test_err("witness response body", err))?;
  decode_uds_payload(&resp_buf).map_err(|err| test_err("decode witness response", err))
}

#[test]
fn if123_uncompiled_worker_role_is_rejected_at_startup() -> TestResult {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker])?;
  cfg.engine.shared.data_dir = None;
  cfg.node.peer_listen = None;
  cfg.node.kv_peer_li = vec![free_peer_block()?];
  cfg.node.obj_peer_li = vec![free_peer_block()?];

  let no_worker_mask = CompiledRoleMask {
    worker: false,
    ..CompiledRoleMask::current()
  };
  let mask_err = match validate_node_roles(&cfg, no_worker_mask, &[]) {
    Ok(_) => return Err(test_err("uncompiled worker role", "must fail validation")),
    Err(err) => err,
  };
  assert!(mask_err.to_string().contains("worker"), "{mask_err}");

  #[cfg(not(feature = "worker_workerd"))]
  {
    assert!(!CompiledRoleMask::current().worker);
    let err = match validate_node_roles(&cfg, CompiledRoleMask::current(), &[]) {
      Ok(_) => {
        return Err(test_err(
          "missing worker runtime",
          "must fail validate_node_roles",
        ));
      }
      Err(err) => err,
    };
    assert!(err.to_string().contains("worker"), "{err}");

    let app_err = match ServerApp::empty().with_config(cfg.clone()).run() {
      Ok(_) => {
        return Err(test_err(
          "ServerApp::run",
          "must reject worker role without compiled runtime",
        ));
      }
      Err(err) => err,
    };
    assert!(app_err.to_string().contains("worker"), "{app_err}");

    let gen_err = match run_generic_topology(cfg) {
      Ok(_) => {
        return Err(test_err(
          "generic topology",
          "must reject worker role without compiled runtime",
        ));
      }
      Err(err) => err,
    };
    assert!(gen_err.to_string().contains("worker"), "{gen_err}");
  }
  Ok(())
}

#[test]
fn if123_worker_role_requires_kv_and_obj_backends() -> TestResult {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker])?;
  cfg.engine.shared.data_dir = None;
  cfg.node.peer_listen = None;
  let mask = CompiledRoleMask {
    worker: true,
    kv: true,
    obj: true,
    ..CompiledRoleMask::current()
  };

  let err_no_backends = match validate_node_roles(&cfg, mask, &[]) {
    Ok(_) => {
      return Err(test_err(
        "worker role backends",
        "worker role without KV and Obj must fail",
      ));
    }
    Err(err) => err,
  };
  assert!(
    err_no_backends.to_string().contains("KV"),
    "{err_no_backends}"
  );

  cfg.node.kv_peer_li = vec![free_peer_block()?];
  let err_no_obj = match validate_node_roles(&cfg, mask, &[]) {
    Ok(_) => {
      return Err(test_err(
        "worker role backends",
        "worker role without Obj backend must fail",
      ));
    }
    Err(err) => err,
  };
  assert!(err_no_obj.to_string().contains("Object"), "{err_no_obj}");

  cfg.node.obj_peer_li = vec![free_peer_block()?];
  let roles = test_ctx(
    validate_node_roles(&cfg, mask, &[]),
    "worker with kv+obj peers valid",
  )?;
  assert!(roles.worker && !roles.sql && !roles.cron);
  Ok(())
}

#[cfg(feature = "role-consensus")]
#[test]
fn if122_pure_consensus_mounts_witness_http_status() -> TestResult {
  with_isolated_test_env(
    "worker_validation::if122_pure_consensus_mounts_witness_http_status",
    || -> TestResult {
      use std::{
        fs,
        net::{Shutdown as StdShutdown, TcpStream},
        path::PathBuf,
        thread::{Builder as ThreadBuilder, sleep as std_sleep},
      };

      use anydb_srv::server::run_generic_topology_until_unpinned;
      use hio_chan::mpmc;

      struct DirGuard(PathBuf);
      impl Drop for DirGuard {
        fn drop(&mut self) {
          let _ = fs::remove_dir_all(&self.0);
        }
      }

      let dir_guard = DirGuard(unique_dir("pure_consensus")?);
      let dir = dir_guard.0.clone();
      let mut cfg = base_cfg_without_dir(vec![NodeRole::Consensus])?;
      cfg.conf_dir = dir.clone();
      cfg.engine.shared.data_dir = Some(dir);
      cfg.node.peer_listen = Some(free_peer_block()?);
      let sock = dir_guard.0.join("admin.sock");
      #[cfg(unix)]
      assert!(
        sock.as_os_str().len() <= 96,
        "admin UDS path exceeds 96 bytes: {}",
        sock.display()
      );
      cfg.admin_uds = Some(sock.clone());
      let admin = cfg.admin_listen;
      let (stop_tx, stop_rx) = mpmc::null_async();
      let h = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
        .map_err(|err| test_err("spawn", err))?;
      let mut conn = None;
      for _ in 0..200 {
        if h.is_finished() {
          let started = join_thread(h, "join consensus node")?;
          return match started {
            Err(err) => Err(test_err("consensus startup", err)),
            Ok(()) => Err(test_err("consensus startup", "exited before readiness")),
          };
        }
        if let Ok(stream) = connect_witness_uds(&sock) {
          conn = Some(stream);
          break;
        }
        std_sleep(Duration::from_millis(25));
      }
      let mut conn = conn.ok_or_else(|| test_err("witness admin UDS", sock.display()))?;
      let init = AdminUdsRequest::Init {
        admin_user: String::from("admin"),
        password: String::from("TestPassw0rd!"),
        engine_mask: u64::MAX,
      };
      let init_resp = send_uds_request(&mut conn, &init)?;
      assert!(
        !init_resp.ok && init_resp.message.contains("witness-only admin uds"),
        "pure consensus UDS Init must be rejected: {init_resp:?}"
      );
      drop(conn);

      let mut witness_status = None;
      for _ in 0..120 {
        if h.is_finished() {
          let started = join_thread(h, "join consensus node")?;
          return match started {
            Err(err) => Err(test_err("consensus startup", err)),
            Ok(()) => Err(test_err("consensus startup", "exited before readiness")),
          };
        }
        let Ok(mut stream) = connect_witness_uds(&sock) else {
          std_sleep(Duration::from_millis(40));
          continue;
        };
        let resp = send_uds_request(&mut stream, &AdminUdsRequest::WitnessStatus)?;
        if resp.ok && resp.message.contains("\"member_li\"") {
          witness_status = Some(resp.message);
          break;
        }
        std_sleep(Duration::from_millis(40));
      }
      let witness_status = witness_status.ok_or_else(|| {
        test_err(
          "pure consensus UDS WitnessStatus",
          "missing member_li status",
        )
      })?;
      assert!(
        witness_status.contains("\"member_li\""),
        "pure consensus UDS WitnessStatus missing member_li: {witness_status}"
      );

      let mut body = String::new();
      if let Ok(mut s) = TcpStream::connect(admin) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
        let _ = s.write_all(
          format!(
            "GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"
          )
          .as_bytes(),
        );
        let _ = s.shutdown(StdShutdown::Write);
        let _ = s.read_to_string(&mut body);
      }
      assert!(
        !body.starts_with("HTTP/1.1 200"),
        "pure role-consensus must not expose /api/v1/witness/status: {body}"
      );
      drop(stop_tx);
      join_thread(h, "join consensus node")??;
      drop(dir_guard);
      Ok(())
    },
  )
}
