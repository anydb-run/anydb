//! End-to-end CLI binary integration tests for `anydb init` (idempotent atomic 5-item
//! bootstrap) and `anydb recover-root` (strict `0600` UDS socket + node private key signature).

#[cfg(unix)]
mod unix_tests {
  use core::time::Duration;
  use std::{
    env,
    fs::{self, Permissions},
    io::{ErrorKind, Read, Write},
    os::unix::{
      fs::PermissionsExt,
      net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
  };

  use anydb_base::now_ms;
  use anydb_cli::command::{
    admin_uds_proto::{
      MAX_UDS_FRAME_BYTE, UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload,
      encode_uds_frame,
    },
    bootstrap::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, verify_recover_signature},
  };
  use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
  use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
  use anydb_spi_type::{EngineId, EngineMask, TenantId};
  use anydb_tenant::TenantPlane;
  use hio::{
    proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
    watch::{ProcExitStatus, wait_proc_exit},
  };
  use hio_exec::sleep;
  use hio_sync::AbortSource;
  use hio_trait::PathView;

  fn temp_dir(name: &str) -> PathBuf {
    let dir = env::temp_dir().join(format!("anydb_cli_{name}_{}", now_ms()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
  }

  fn write_key_file(path: &Path, content: &[u8], mode: u32) {
    fs::write(path, content).expect("write key file");
    fs::set_permissions(path, Permissions::from_mode(mode)).expect("chmod key");
  }

  fn bind_admin_socket(path: &Path, mode: u32) -> UnixListener {
    let _ = fs::remove_file(path);
    let listener = UnixListener::bind(path).expect("bind unix socket");
    fs::set_permissions(path, Permissions::from_mode(mode)).expect("chmod unix socket");
    listener.set_nonblocking(true).expect("set nonblocking");
    listener
  }

  fn spawn_anydb(raw_arg_li: &[&str]) -> u32 {
    let arg_li: Vec<PathView<'_>> = raw_arg_li
      .iter()
      .map(|arg| PathView::new(arg.as_bytes()))
      .collect();
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Null);
    hio::current_driver()
      .proc_spawn(
        PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb"))),
        &opt,
        &[],
      )
      .expect("spawn anydb")
      .pid
  }

  async fn accept_nonblocking(listener: &UnixListener) -> UnixStream {
    loop {
      match listener.accept() {
        Ok((stream, _)) => {
          stream.set_nonblocking(false).expect("blocking stream");
          return stream;
        }
        Err(err) if err.kind() == ErrorKind::WouldBlock => {
          sleep(Duration::from_millis(5)).await;
        }
        Err(err) => panic!("accept failed: {err}"),
      }
    }
  }

  async fn handle_one_uds_conn(
    plane: &TenantPlane<ScopedMemKvStore>,
    mut stream: UnixStream,
    node_key: &[u8],
    nonce: [u8; 16],
  ) {
    let ts_ms = now_ms();
    let challenge = AdminUdsChallenge { nonce, ts_ms };
    let ch_frame = encode_uds_frame(&challenge).expect("encode challenge");
    stream.write_all(&ch_frame).expect("write challenge");
    stream.flush().expect("flush challenge");

    let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
    stream.read_exact(&mut hdr).expect("read req hdr");
    let req_len = decode_uds_frame_len(hdr).expect("decode req len");
    let mut req_buf = vec![0u8; req_len];
    stream.read_exact(&mut req_buf).expect("read req body");
    let req: AdminUdsRequest = decode_uds_payload(&req_buf).expect("decode uds request");

    let resp = match req {
      AdminUdsRequest::Init {
        admin_user,
        password,
        engine_mask,
      } => {
        if plane.is_bootstrap_completed().await.expect("check flag") {
          AdminUdsResponse {
            ok: false,
            message: String::from("cluster already initialized (bootstrap_completed)"),
            api_token: None,
          }
        } else {
          let mask = EngineMask::from_raw(engine_mask);
          match plane
            .bootstrap_root_atomic(&admin_user, 1, password.as_bytes(), mask)
            .await
          {
            Ok(_) => AdminUdsResponse {
              ok: true,
              message: format!("initialized root admin `{admin_user}`"),
              api_token: None,
            },
            Err(err) => AdminUdsResponse {
              ok: false,
              message: format!("bootstrap failed: {err}"),
              api_token: None,
            },
          }
        }
      }
      AdminUdsRequest::RecoverRoot {
        nonce: req_nonce,
        ts_ms: req_ts,
        admin_user,
        new_password,
        signature,
      } => {
        let valid_nonce = req_nonce == nonce && req_ts == ts_ms;
        let valid_sig = verify_recover_signature(
          node_key,
          &req_nonce,
          req_ts,
          &admin_user,
          &new_password,
          &signature,
        )
        .unwrap_or(false);
        if !valid_nonce || !valid_sig {
          AdminUdsResponse {
            ok: false,
            message: String::from("invalid node private key signature"),
            api_token: None,
          }
        } else if !plane.is_bootstrap_completed().await.expect("check flag") {
          AdminUdsResponse {
            ok: false,
            message: String::from("cluster is not initialized yet"),
            api_token: None,
          }
        } else if !matches!(
          plane.get_principal(TenantId::ROOT, 1).await,
          Ok(Some(root)) if root.name == admin_user
        ) {
          AdminUdsResponse {
            ok: false,
            message: format!("unknown root admin principal `{admin_user}`"),
            api_token: None,
          }
        } else {
          match plane
            .reset_root_credential(EngineId::PG, 1, new_password.as_bytes())
            .await
          {
            Ok(()) => AdminUdsResponse {
              ok: true,
              message: format!("rotated root credential for `{admin_user}`"),
              api_token: None,
            },
            Err(err) => AdminUdsResponse {
              ok: false,
              message: format!("recover-root failed: {err}"),
              api_token: None,
            },
          }
        }
      }
      AdminUdsRequest::CacheStats
      | AdminUdsRequest::CacheResize { .. }
      | AdminUdsRequest::WitnessStatus
      | AdminUdsRequest::WitnessAddCandidate { .. }
      | AdminUdsRequest::WitnessBeginReconfig { .. }
      | AdminUdsRequest::WitnessAddCandidateEndpoints { .. }
      | AdminUdsRequest::WitnessBeginReconfigEndpoints { .. } => AdminUdsResponse {
        ok: false,
        message: String::from("unsupported admin operation in test mock"),
        api_token: None,
      },
    };

    let resp_frame = encode_uds_frame(&resp).expect("encode response");
    stream.write_all(&resp_frame).expect("write response");
    stream.flush().expect("flush response");
  }

  async fn read_root_verifier(plane: &TenantPlane<ScopedMemKvStore>) -> Vec<u8> {
    // Keep the CDC watermark fresh across subprocess startup latency so the
    // fail-closed >= 50ms stale guard does not fire under parallel test load.
    plane.apply_cdc(&[]).await.expect("sync cdc watermark");
    let src = AbortSource::new();
    let abort = src.token();
    let lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "root@root",
          database_name: "postgres",
          tenant_hint: None,
          sni_host: None,
          is_tls: false,
          default_tenant: Some("root"),
        },
        None,
        &abort,
      )
      .await
      .expect("resolve root auth");
    lookup.cred_li[0].secret.clone()
  }

  #[hio::test]
  async fn init_is_idempotent_and_recover_root_enforces_0600_and_signature() {
    let dir = temp_dir("bootstrap_recover");
    let sock_path = dir.join("admin.sock");
    let node_key_path = dir.join("node.key");
    let wrong_key_path = dir.join("wrong.key");
    let node_secret = b"node-private-key-material-0123456789abcdef";
    write_key_file(&node_key_path, node_secret, 0o600);
    write_key_file(&wrong_key_path, b"attacker-key-material", 0o600);

    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = TenantPlane::new(store.clone()).expect("tenant plane");

    assert!(
      !plane
        .is_bootstrap_completed()
        .await
        .expect("check pre-init")
    );

    let sock_str = sock_path.to_string_lossy().into_owned();
    let key_str = node_key_path.to_string_lossy().into_owned();
    let wrong_str = wrong_key_path.to_string_lossy().into_owned();

    // 0. `anydb recover-root` before initialization must reject cleanly.
    let pre_listener = bind_admin_socket(&sock_path, 0o600);
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &key_str,
      "--new-password",
      "premature-secret",
    ]);
    let stream = accept_nonblocking(&pre_listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [0_u8; 16]).await;
    let exit = wait_proc_exit(child).await.expect("wait pre-init recover");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "recover-root before bootstrap must fail: {exit:?}"
    );
    assert!(
      !plane
        .is_bootstrap_completed()
        .await
        .expect("still uninitialized")
    );
    drop(pre_listener);

    // 1. Atomic 5-item bootstrap via `anydb init`.
    let listener = bind_admin_socket(&sock_path, 0o600);
    let child = spawn_anydb(&[
      "init",
      "--socket",
      &sock_str,
      "--admin-user",
      "root",
      "--admin-password",
      "initial-secret-1",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [1_u8; 16]).await;
    let exit = wait_proc_exit(child).await.expect("wait init");
    assert!(
      matches!(exit, ProcExitStatus::Exited(0)),
      "first init failed: {exit:?}"
    );
    assert!(
      plane
        .is_bootstrap_completed()
        .await
        .expect("bootstrap_completed set")
    );

    let verifier = read_root_verifier(&plane).await;
    assert_eq!(verifier, b"initial-secret-1");

    // 2. Second `anydb init` must fail idempotently because `bootstrap_completed` exists.
    let child = spawn_anydb(&[
      "init",
      "--socket",
      &sock_str,
      "--admin-user",
      "root",
      "--admin-password",
      "overwrite-attempt",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [2_u8; 16]).await;
    let exit = wait_proc_exit(child).await.expect("wait second init");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "re-running init must fail: {exit:?}"
    );
    assert_eq!(read_root_verifier(&plane).await, b"initial-secret-1");
    drop(listener);

    // 3. `anydb recover-root` MUST refuse when UDS permissions are wider than `0600`.
    let insecure_listener = bind_admin_socket(&sock_path, 0o644);
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &key_str,
      "--new-password",
      "should-not-connect",
    ]);
    let exit = wait_proc_exit(child).await.expect("wait insecure recover");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "non-0600 socket must fail: {exit:?}"
    );
    drop(insecure_listener);

    // 4. `anydb recover-root` rejects invalid node private key signature.
    let listener = bind_admin_socket(&sock_path, 0o600);
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &wrong_str,
      "--new-password",
      "attacker-password",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [3_u8; 16]).await;
    let exit = wait_proc_exit(child).await.expect("wait bad sig");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "bad signature must fail: {exit:?}"
    );
    assert_eq!(read_root_verifier(&plane).await, b"initial-secret-1");

    // 5. `anydb recover-root` succeeds over `0600` UDS with valid node private key signature.
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &key_str,
      "--new-password",
      "recovered-secret-2",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [4_u8; 16]).await;
    let exit = wait_proc_exit(child)
      .await
      .expect("wait valid recover-root");
    assert!(
      matches!(exit, ProcExitStatus::Exited(0)),
      "valid recover-root failed: {exit:?}"
    );
    assert_eq!(read_root_verifier(&plane).await, b"recovered-secret-2");

    // 6. `anydb recover-root` MUST refuse group/world-readable (`0644`) `--node-key` before connecting.
    let perm_key_path = dir.join("perm.key");
    write_key_file(&perm_key_path, node_secret, 0o644);
    let perm_key_str = perm_key_path.to_string_lossy().into_owned();
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &perm_key_str,
      "--new-password",
      "should-not-connect",
    ]);
    let exit = wait_proc_exit(child).await.expect("wait 0644 key");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "0644 node key must fail: {exit:?}"
    );

    // 7. `anydb recover-root` trims UTF-8 whitespace around `0600` `--node-key` consistently with server.
    let padded_key_path = dir.join("padded.key");
    let mut padded_secret = b"  ".to_vec();
    padded_secret.extend_from_slice(node_secret);
    padded_secret.extend_from_slice(b"\n");
    write_key_file(&padded_key_path, &padded_secret, 0o600);
    let padded_key_str = padded_key_path.to_string_lossy().into_owned();
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &padded_key_str,
      "--new-password",
      "recovered-secret-3",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [5_u8; 16]).await;
    let exit = wait_proc_exit(child)
      .await
      .expect("wait padded recover-root");
    assert!(
      matches!(exit, ProcExitStatus::Exited(0)),
      "padded 0600 key recover-root failed: {exit:?}"
    );
    assert_eq!(read_root_verifier(&plane).await, b"recovered-secret-3");

    // 8. `anydb recover-root` rejects unknown `--admin-user` without altering root credential.
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &key_str,
      "--admin-user",
      "not-root",
      "--new-password",
      "wrong-principal-secret",
    ]);
    let stream = accept_nonblocking(&listener).await;
    handle_one_uds_conn(&plane, stream, node_secret, [6_u8; 16]).await;
    let exit = wait_proc_exit(child).await.expect("wait unknown user");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "unknown --admin-user must fail: {exit:?}"
    );
    assert_eq!(read_root_verifier(&plane).await, b"recovered-secret-3");

    // 9. `anydb recover-root` without `--node-key` is rejected locally by CLI.
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--new-password",
      "missing-key-secret",
    ]);
    let exit = wait_proc_exit(child).await.expect("wait missing node-key");
    assert!(
      !matches!(exit, ProcExitStatus::Exited(0)),
      "missing --node-key must fail: {exit:?}"
    );

    let _ = fs::remove_dir_all(&dir);
  }

  #[hio::test]
  async fn init_and_recover_root_enforce_uds_frame_bounds_and_non_empty_user() {
    let dir = temp_dir("uds_frame_bounds");
    let sock_path = dir.join("admin.sock");
    let key_path = dir.join("node.key");
    write_key_file(&key_path, b"node-secret-bounds", 0o600);
    let sock_str = sock_path.to_string_lossy().into_owned();
    let key_str = key_path.to_string_lossy().into_owned();

    let listener = bind_admin_socket(&sock_path, 0o600);

    // 1. Oversized challenge frame (> MAX_UDS_FRAME_BYTE without newline) must fail fast.
    let child = spawn_anydb(&[
      "init",
      "--socket",
      &sock_str,
      "--admin-user",
      "root",
      "--admin-password",
      "initial-secret",
    ]);
    let mut stream = accept_nonblocking(&listener).await;
    let oversized_len = u32::try_from(MAX_UDS_FRAME_BYTE + 128).expect("u32");
    let _ = stream.write_all(&oversized_len.to_le_bytes());
    let _ = stream.flush();
    drop(stream);
    let exit = wait_proc_exit(child)
      .await
      .expect("wait oversized challenge");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "oversized challenge frame must fail: {exit:?}"
    );

    // 2. Oversized outgoing request (> MAX_UDS_FRAME_BYTE) is rejected locally after challenge.
    let huge_password = "p".repeat(MAX_UDS_FRAME_BYTE + 64);
    let child = spawn_anydb(&[
      "init",
      "--socket",
      &sock_str,
      "--admin-user",
      "root",
      "--admin-password",
      &huge_password,
    ]);
    let mut stream = accept_nonblocking(&listener).await;
    let ch_frame = encode_uds_frame(&AdminUdsChallenge {
      nonce: [0x99; 16],
      ts_ms: now_ms(),
    })
    .expect("encode challenge");
    stream.write_all(&ch_frame).expect("write challenge");
    stream.flush().expect("flush challenge");
    let mut eof_probe = [0u8; 1];
    let n = stream
      .read(&mut eof_probe)
      .expect("read eof on oversized req");
    assert_eq!(n, 0, "CLI must not transmit oversized request over UDS");
    let exit = wait_proc_exit(child).await.expect("wait oversized req");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "oversized request must fail: {exit:?}"
    );

    // 3. Empty `--admin-user ""` on `recover-root` is rejected before connecting.
    let child = spawn_anydb(&[
      "recover-root",
      "--socket",
      &sock_str,
      "--node-key",
      &key_str,
      "--admin-user",
      "",
      "--new-password",
      "rotated-secret",
    ]);
    let exit = wait_proc_exit(child).await.expect("wait empty admin-user");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "empty --admin-user must fail: {exit:?}"
    );
    assert!(matches!(listener.accept(), Err(ref e) if e.kind() == ErrorKind::WouldBlock));

    // 4. Truncated, zero-length, and legacy line-JSON challenges must fail without fallback.
    let bad_challenges: [&[u8]; 4] = [
      &[0x10, 0x00],
      &[8, 0, 0, 0, 0xAA, 0xBB, 0xCC],
      &0_u32.to_le_bytes(),
      b"{\"nonce_hex\":\"aa\",\"ts_ms\":1}\n",
    ];
    for raw in bad_challenges {
      let child = spawn_anydb(&[
        "init",
        "--socket",
        &sock_str,
        "--admin-user",
        "root",
        "--admin-password",
        "initial-secret",
      ]);
      let mut stream = accept_nonblocking(&listener).await;
      let _ = stream.write_all(raw);
      let _ = stream.flush();
      drop(stream);
      let exit = wait_proc_exit(child)
        .await
        .expect("wait malformed challenge");
      assert!(
        matches!(exit, ProcExitStatus::Exited(1)),
        "malformed challenge {raw:?} must fail: {exit:?}"
      );
    }

    // 5. Invalid/truncated server response after a valid binary request must fail cleanly.
    let bad_json_resp = br#"{"ok":true,"message":"legacy"}"#;
    let mut framed_bad_resp = u32::try_from(bad_json_resp.len())
      .expect("u32")
      .to_le_bytes()
      .to_vec();
    framed_bad_resp.extend_from_slice(bad_json_resp);
    for resp_bytes in [&0_u32.to_le_bytes()[..], framed_bad_resp.as_slice()] {
      let child = spawn_anydb(&[
        "init",
        "--socket",
        &sock_str,
        "--admin-user",
        "root",
        "--admin-password",
        "initial-secret",
      ]);
      let mut stream = accept_nonblocking(&listener).await;
      let ch = encode_uds_frame(&AdminUdsChallenge {
        nonce: [0x77; 16],
        ts_ms: now_ms(),
      })
      .expect("encode ch");
      stream.write_all(&ch).expect("write ch");
      stream.flush().expect("flush ch");
      let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
      stream.read_exact(&mut hdr).expect("read req hdr");
      let req_len = decode_uds_frame_len(hdr).expect("req len");
      let mut req_buf = vec![0u8; req_len];
      stream.read_exact(&mut req_buf).expect("read req body");
      let _: AdminUdsRequest = decode_uds_payload(&req_buf).expect("decode init req");
      let _ = stream.write_all(resp_bytes);
      let _ = stream.flush();
      drop(stream);
      let exit = wait_proc_exit(child).await.expect("wait bad resp");
      assert!(
        matches!(exit, ProcExitStatus::Exited(1)),
        "malformed response must fail: {exit:?}"
      );
    }

    // 6. Clean reconnect after aborted/malformed rounds must succeed with zero stale frame bytes.
    let child = spawn_anydb(&[
      "init",
      "--socket",
      &sock_str,
      "--admin-user",
      "root",
      "--admin-password",
      "clean-reconnect-secret",
    ]);
    let mut stream = accept_nonblocking(&listener).await;
    let ch = encode_uds_frame(&AdminUdsChallenge {
      nonce: [0x88; 16],
      ts_ms: now_ms(),
    })
    .expect("encode reconnect ch");
    stream.write_all(&ch).expect("write reconnect ch");
    stream.flush().expect("flush reconnect ch");
    let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
    stream.read_exact(&mut hdr).expect("read reconnect hdr");
    let req_len = decode_uds_frame_len(hdr).expect("reconnect req len");
    let mut req_buf = vec![0u8; req_len];
    stream
      .read_exact(&mut req_buf)
      .expect("read reconnect body");
    assert_eq!(
      decode_uds_payload::<AdminUdsRequest>(&req_buf).expect("decode reconnect req"),
      AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("clean-reconnect-secret"),
        engine_mask: u64::MAX,
      }
    );
    let ok_frame = encode_uds_frame(&AdminUdsResponse {
      ok: true,
      message: String::from("ok"),
      api_token: None,
    })
    .expect("encode ok");
    stream.write_all(&ok_frame).expect("write ok");
    stream.flush().expect("flush ok");
    let exit = wait_proc_exit(child).await.expect("wait clean reconnect");
    assert!(
      matches!(exit, ProcExitStatus::Exited(0)),
      "clean reconnect after malformed frames must succeed: {exit:?}"
    );

    let _ = fs::remove_dir_all(&dir);
  }
}
