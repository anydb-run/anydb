//! Integration tests for `pool rebalance`, `cache`, and `witness --socket` control-plane wiring.

#[cfg(unix)]
mod unix_tests {
  use core::time::Duration;
  use std::{
    env,
    fs::{self, Permissions},
    io::{self, Read, Write},
    net::Ipv4Addr,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    process, thread,
  };

  use anydb_base::now_ms;
  use anydb_cli::{
    cfg::CliFileCfg,
    cli::{build_cfg, configure_cmd},
    command::{
      admin_uds_proto::{
        AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
        decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
      },
      dispatch,
    },
  };
  use clap_args::clap::Command;
  use hio::{
    buf::{AsyncReadRent, WriteRentExt},
    tcp::listen,
  };
  use hio_exec::timeout;

  const TOKEN: &str = "adb1.1.caller.secretvalue";
  const CACHE_STATS_JSON: &str = r#"{"core_cnt":2,"req_cnt":10,"req_bytes":2048,"hit_bytes":1024,"hits":5,"misses":5,"mem_hit":4,"queue_hit":0,"disk_hit":1,"coalesced_hit":0,"obj_fetch":5,"admit_reject_cnt":0,"bypass_cnt":0,"write_queued":1,"write_flushed":1,"disk_write_bytes":1024,"write_dropped":0,"write_throttled":0,"write_rejected":0,"write_failed":0,"mem_evicted":0,"corrupt_cnt":0,"mem_byte":4096,"disk_live_bytes":1024,"hit_rate":0.5,"byte_hit_rate":0.5,"write_amplification":0.5}"#;
  const WITNESS_STATUS_JSON: &str = r#"{"self_id":1,"local_addr":"127.0.0.1:9200","member_li":[1,2,3],"comm_peer_li":[1,2,3,4],"fenced":false,"committed_slot":42}"#;

  struct TempDirGuard(PathBuf);

  impl TempDirGuard {
    fn path(&self) -> &Path {
      &self.0
    }
  }

  impl Drop for TempDirGuard {
    fn drop(&mut self) {
      let _ = fs::remove_dir_all(&self.0);
    }
  }

  fn temp_dir(tag: &str) -> TempDirGuard {
    let sub = format!("ac_{tag}_{}_{}", process::id(), now_ms());
    let mut dir = env::temp_dir().join(&sub);
    // macOS `TMPDIR` (`/var/folders/...`) can push `dir/admin.sock` past the
    // 104-byte `sun_path` limit; fall back to `/tmp` when needed.
    if dir.join("admin.sock").as_os_str().len() >= 100 {
      dir = Path::new("/tmp").join(&sub);
    }
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    TempDirGuard(dir)
  }

  fn write_token(dir: &Path) -> String {
    let path = dir.join("token");
    fs::write(&path, format!("{TOKEN}\n")).expect("write token");
    fs::set_permissions(&path, Permissions::from_mode(0o600)).expect("chmod token");
    path.display().to_string()
  }

  fn spawn_uds_once(
    socket_path: &Path,
    handler: impl FnOnce(AdminUdsRequest) -> AdminUdsResponse + Send + 'static,
  ) -> thread::JoinHandle<()> {
    let _ = fs::remove_file(socket_path);
    let listener = UnixListener::bind(socket_path).expect("bind unix socket");
    fs::set_permissions(socket_path, Permissions::from_mode(0o600)).expect("chmod unix socket");
    thread::spawn(move || {
      let (mut stream, _) = listener.accept().expect("accept unix client");
      let challenge = AdminUdsChallenge {
        nonce: [7_u8; 16],
        ts_ms: now_ms(),
      };
      let ch_frame = encode_uds_frame(&challenge).expect("encode challenge");
      stream.write_all(&ch_frame).expect("write challenge");
      stream.flush().expect("flush challenge");

      let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
      stream.read_exact(&mut hdr).expect("read req hdr");
      let len = decode_uds_frame_len(hdr).expect("decode req len");
      let mut buf = vec![0_u8; len];
      stream.read_exact(&mut buf).expect("read req payload");
      let req: AdminUdsRequest = decode_uds_payload(&buf).expect("decode req");
      let resp = handler(req);
      let resp_frame = encode_uds_frame(&resp).expect("encode resp");
      stream.write_all(&resp_frame).expect("write resp");
      stream.flush().expect("flush resp");
    })
  }

  async fn run_cli(arg_li: &[&str]) -> String {
    let mut full = vec!["anydb"];
    full.extend_from_slice(arg_li);
    let matches = configure_cmd(Command::new("anydb"))
      .try_get_matches_from(full)
      .expect("parse args");
    let cfg = build_cfg(&matches, CliFileCfg::default()).expect("build cfg");
    let mut out = Vec::new();
    dispatch(&matches, &cfg, &mut out)
      .await
      .expect("dispatch ok");
    String::from_utf8(out).expect("utf8 output")
  }

  #[hio::test]
  async fn cache_stats_and_resize_use_admin_uds() {
    let dir = temp_dir("cache");
    let sock = dir.path().join("admin.sock");
    let sock_str = sock.display().to_string();

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(req, AdminUdsRequest::CacheStats);
      AdminUdsResponse {
        ok: true,
        message: String::from(CACHE_STATS_JSON),
        api_token: None,
      }
    });
    let stats_out = run_cli(&["--format", "json", "cache", "stats", "--socket", &sock_str]).await;
    srv.join().expect("join cache stats server");
    assert!(stats_out.contains("core_cnt"), "{stats_out}");
    assert!(stats_out.contains("4096"), "{stats_out}");

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::CacheResize {
          mem_max_byte: 8_388_608,
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from(CACHE_STATS_JSON),
        api_token: None,
      }
    });
    let resize_out = run_cli(&[
      "--format",
      "json",
      "cache",
      "resize",
      "--socket",
      &sock_str,
      "--mem-max-byte",
      "8388608",
    ])
    .await;
    srv.join().expect("join cache resize server");
    assert!(resize_out.contains("hit_rate"), "{resize_out}");
  }

  #[hio::test]
  async fn witness_subcommands_route_through_admin_uds() {
    let dir = temp_dir("witness_uds");
    let sock = dir.path().join("admin.sock");
    let sock_str = sock.display().to_string();

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(req, AdminUdsRequest::WitnessStatus);
      AdminUdsResponse {
        ok: true,
        message: String::from(WITNESS_STATUS_JSON),
        api_token: None,
      }
    });
    let status_out = run_cli(&["witness", "status", "--socket", &sock_str]).await;
    srv.join().expect("join witness status server");
    assert!(status_out.contains("127.0.0.1:9200"), "{status_out}");
    assert!(status_out.contains("42"), "{status_out}");

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessAddCandidate {
          node_id: 4,
          addr: String::from("127.0.0.1:9204"),
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("candidate added"),
        api_token: None,
      }
    });
    let add_out = run_cli(&[
      "witness",
      "add-candidate",
      "--node-id",
      "4",
      "--addr",
      "127.0.0.1:9204",
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join witness add-candidate server");
    assert!(add_out.contains("witness add-candidate"), "{add_out}");

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessBeginReconfig {
          voters: vec![1, 2, 4],
          candidates: vec![(4, String::from("127.0.0.1:9204"))],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("reconfiguration started"),
        api_token: None,
      }
    });
    let reconfig_out = run_cli(&[
      "witness",
      "begin-reconfig",
      "--voter",
      "1,2,4",
      "--candidate",
      "4:127.0.0.1:9204",
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join witness begin-reconfig server");
    assert!(
      reconfig_out.contains("witness begin-reconfig"),
      "{reconfig_out}"
    );

    let multi_status = r#"{"self_id":1,"local_addr":"127.0.0.1:9200","local_addr_li":["127.0.0.1:9200","127.0.0.1:9201"],"member_li":[1,2,3],"comm_peer_li":[1,2,3,4],"fenced":false,"committed_slot":45,"term":7,"member_epoch":2}"#;
    let srv = spawn_uds_once(&sock, move |req| {
      assert_eq!(req, AdminUdsRequest::WitnessStatus);
      AdminUdsResponse {
        ok: true,
        message: String::from(multi_status),
        api_token: None,
      }
    });
    let status_out = run_cli(&[
      "--format", "json", "witness", "status", "--socket", &sock_str,
    ])
    .await;
    srv.join().expect("join multi status server");
    assert!(
      status_out.contains("127.0.0.1:9200,127.0.0.1:9201"),
      "{status_out}"
    );
    assert!(status_out.contains("\"term\":\"7\""), "{status_out}");
    assert!(
      status_out.contains("\"member_epoch\":\"2\""),
      "{status_out}"
    );

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessAddCandidateEndpoints {
          node_id: 4,
          addr_li: vec![
            String::from("127.0.0.1:9204"),
            String::from("127.0.0.1:9205"),
          ],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("candidate added"),
        api_token: None,
      }
    });
    let add_multi = run_cli(&[
      "witness",
      "add-candidate",
      "--node-id",
      "4",
      "--addr",
      "127.0.0.1:9204",
      "--addr",
      "127.0.0.1:9205",
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join multi add-candidate server");
    assert!(add_multi.contains("witness add-candidate"), "{add_multi}");

    let req_json = dir.path().join("add_candidate.json");
    fs::write(
      &req_json,
      r#"{"node_id":4,"addr":"127.0.0.1:9204","addr_li":["127.0.0.1:9205","127.0.0.1:9204"]}"#,
    )
    .expect("write add candidate json");
    let req_path = req_json.display().to_string();
    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessAddCandidateEndpoints {
          node_id: 4,
          addr_li: vec![
            String::from("127.0.0.1:9204"),
            String::from("127.0.0.1:9205"),
          ],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("candidate added"),
        api_token: None,
      }
    });
    let add_json = run_cli(&[
      "witness",
      "add-candidate",
      "--request",
      &req_path,
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join json add-candidate server");
    assert!(add_json.contains("witness add-candidate"), "{add_json}");

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessBeginReconfigEndpoints {
          voter_li: vec![1, 2, 4],
          candidate_li: vec![(
            4,
            vec![
              String::from("127.0.0.1:9204"),
              String::from("127.0.0.1:9205"),
            ],
          )],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("reconfiguration started"),
        api_token: None,
      }
    });
    let reconfig_multi = run_cli(&[
      "witness",
      "begin-reconfig",
      "--voter",
      "1,2,4",
      "--candidate",
      "4:127.0.0.1:9204;127.0.0.1:9205",
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join multi begin-reconfig server");
    assert!(
      reconfig_multi.contains("witness begin-reconfig"),
      "{reconfig_multi}"
    );

    let reconf_json = dir.path().join("reconfig.json");
    fs::write(
      &reconf_json,
      r#"{"voters":[1,2,4],"candidates":[{"node_id":4,"addr_li":["127.0.0.1:9204","127.0.0.1:9205"]}]}"#,
    )
    .expect("write reconfig json");
    let reconf_path = reconf_json.display().to_string();
    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessBeginReconfigEndpoints {
          voter_li: vec![1, 2, 4],
          candidate_li: vec![(
            4,
            vec![
              String::from("127.0.0.1:9204"),
              String::from("127.0.0.1:9205"),
            ],
          )],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("reconfiguration started"),
        api_token: None,
      }
    });
    let reconfig_json_out = run_cli(&[
      "witness",
      "begin-reconfig",
      "--request",
      &reconf_path,
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join json begin-reconfig server");
    assert!(
      reconfig_json_out.contains("witness begin-reconfig"),
      "{reconfig_json_out}"
    );

    let srv = spawn_uds_once(&sock, |req| {
      assert_eq!(
        req,
        AdminUdsRequest::WitnessAddCandidateEndpoints {
          node_id: 4,
          addr_li: vec![
            String::from("127.0.0.1:9204"),
            String::from("127.0.0.1:9205"),
          ],
        }
      );
      AdminUdsResponse {
        ok: true,
        message: String::from("candidate added"),
        api_token: None,
      }
    });
    let add_li_out = run_cli(&[
      "witness",
      "add-candidate",
      "--node-id",
      "4",
      "--addr-li",
      "127.0.0.1:9204,127.0.0.1:9205",
      "--socket",
      &sock_str,
    ])
    .await;
    srv.join().expect("join addr-li add-candidate server");
    assert!(add_li_out.contains("witness add-candidate"), "{add_li_out}");
  }

  #[hio::test]
  async fn pool_rebalance_queries_http_route_and_expand_help_mentions_both_specs() -> io::Result<()>
  {
    let mut cmd = configure_cmd(Command::new("anydb"));
    let pool = cmd.find_subcommand_mut("pool").expect("pool subcommand");
    let expand = pool
      .find_subcommand_mut("expand")
      .expect("expand subcommand");
    let help = expand.render_long_help().to_string();
    assert!(help.contains("ClusterPoolSpec"), "{help}");
    assert!(help.contains("LocalPoolSpec"), "{help}");

    let dir = temp_dir("pool_rebalance");
    let token_file = write_token(dir.path());
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let srv = hio::spawn_local(async move {
      let (mut stream, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("accept timeout")?;
      let (res, buf) = stream.read(vec![0_u8; 4096]).await;
      let n = res?;
      let req = String::from_utf8_lossy(&buf[..n]);
      assert!(
        req.starts_with("GET /api/v1/obj/pool/rebalance HTTP/1.1\r\n"),
        "{req}"
      );
      let body = r#"{"ok":true,"active":true,"draining_pool_li":[2,3],"current_pool_id":2,"migrated_objs":10,"migrated_bytes":4096,"skipped_objs":1,"conflicts":0,"version_conflicts":0,"cleaned_up":2,"decommissioned_pools":1,"errors":0,"last_error":null,"batch_cnt":4,"completed":false,"stopped":false}"#;
      let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
      );
      let (written, _) = stream.write_all(reply.into_bytes()).await;
      written?;
      io::Result::Ok(())
    });

    let addr = format!("127.0.0.1:{port}");
    let matches = configure_cmd(Command::new("anydb"))
      .try_get_matches_from([
        "anydb",
        "--format",
        "json",
        "pool",
        "rebalance",
        "--admin-addr",
        &addr,
        "--token-file",
        &token_file,
      ])
      .expect("parse args");
    let cfg = build_cfg(&matches, CliFileCfg::default()).expect("build cfg");
    let mut out = Vec::new();
    dispatch(&matches, &cfg, &mut out)
      .await
      .expect("dispatch ok");
    srv.await.expect("join server")?;
    let text = String::from_utf8(out).expect("utf8 output");
    assert!(text.contains("4096"), "{text}");
    assert!(text.contains("2,3"), "{text}");
    Ok(())
  }
}
