//! Regression coverage for fail-closed manifest/env decoding, non-UTF-8 env
//! vars, and non-zero exits on `ok: false` operational replies.

use std::{env, fs, path::PathBuf, process};

use anydb_cli::command::backup::manifest::{
  BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
  CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ShardBackupSpan, decode_manifest,
  encode_manifest_json, encode_manifest_nested_text, load_env,
};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb_cli_fc_{tag}_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn sample_manifest() -> BackupRootManifest {
  BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN,
    root_epoch: 2,
    parent_root_epoch: Some(1),
    consistent_read_ts: 2_000,
    cluster_id: 1,
    keyspace_id: 7,
    slot_li: vec![BackupSlotPin {
      name: String::from("slot_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li: vec![ShardBackupSpan {
      shard_id: 10,
      manifest_seq: 101,
      wal_replay_start_seq: 8,
      wal_retained_min_seq: 4,
      wal_flushed_seq: 9,
      sst_obj_li: vec![String::from("sst/0001")],
    }],
    catalog: CatalogWatermark {
      next_phys_table_id: 12,
      next_phys_index_id: 13,
      next_pg_oid: 20_001,
      preserved_phys_id_li: vec![3, 7],
      dict_ver: 9,
      key_ref: String::from("keys/v1"),
    },
  }
}

#[test]
fn manifest_decoding_rejects_missing_critical_fields_and_unknown_typos() {
  let full = BackupRootManifest {
    parent_root_epoch: None,
    slot_li: Vec::new(),
    ..sample_manifest()
  };
  let full_json = String::from_utf8(encode_manifest_json(&full).expect("json")).expect("utf8");
  assert_eq!(
    decode_manifest(full_json.as_bytes()).expect("valid json with null parent"),
    full
  );
  let full_nt = encode_manifest_nested_text(&full).expect("nt");
  assert_eq!(
    decode_manifest(full_nt.as_bytes()).expect("valid nt with empty parent"),
    full
  );

  let sample = sample_manifest();
  let json = String::from_utf8(encode_manifest_json(&sample).expect("json")).expect("utf8");
  for typo in [
    json.replace("\"cap_mask\"", "\"cap_msak\""),
    json.replace("\"parent_root_epoch\"", "\"parent_epoch\""),
    json.replace("\"wal_retained_min_seq\"", "\"wal_retained_min\""),
    json.replace("\"restart_lsn\"", "\"restart_lsn_typo\""),
    json.replace("\"dict_ver\"", "\"dict_version\""),
  ] {
    assert!(
      decode_manifest(typo.as_bytes()).is_err(),
      "JSON typo must be rejected: {typo}"
    );
  }

  let nt = encode_manifest_nested_text(&sample).expect("nt");
  for typo in [
    nt.replace("cap_mask:", "cap_msak:"),
    nt.replace("parent_root_epoch:", "parent_epoch:"),
    nt.replace("wal_retained_min_seq:", "wal_retained_min:"),
    nt.replace("restart_lsn:", "restart_lsn_typo:"),
    nt.replace("dict_ver:", "dict_version:"),
  ] {
    assert!(
      decode_manifest(typo.as_bytes()).is_err(),
      "NestedText typo must be rejected: {typo}"
    );
  }

  let missing_json = r#"{
    "format_ver": 1,
    "min_reader_ver": 1,
    "root_epoch": 1,
    "consistent_read_ts": 100,
    "cluster_id": 1,
    "keyspace_id": 1,
    "slot_li": [],
    "shard_li": [],
    "catalog": {
      "next_phys_table_id": 2,
      "next_phys_index_id": 2,
      "next_pg_oid": 10,
      "preserved_phys_id_li": [],
      "dict_ver": 1,
      "key_ref": "keys/v1"
    }
  }"#;
  assert!(decode_manifest(missing_json.as_bytes()).is_err());
}

#[test]
fn restore_env_rejects_typos_and_missing_fields() {
  let dir = temp_dir("env_strict");
  let valid_json = dir.join("valid.json");
  fs::write(
    &valid_json,
    r#"{
      "reader_ver": 1,
      "max_supported_ver": 1,
      "supported_caps": 15,
      "available_objs": ["sst/0001"],
      "available_dicts": [9],
      "available_keys": ["keys/v1"]
    }"#,
  )
  .expect("write valid env");
  let env = load_env(Some(&valid_json)).expect("valid env json succeeds");
  assert_eq!(env.reader_ver, 1);
  assert_eq!(env.supported_caps, 15);

  let typo_json = dir.join("typo.json");
  fs::write(
    &typo_json,
    r#"{
      "reader_ver": 1,
      "max_supported_ver": 1,
      "supported_cap": 15,
      "available_objs": [],
      "available_dicts": [],
      "available_keys": []
    }"#,
  )
  .expect("write typo env");
  assert!(load_env(Some(&typo_json)).is_err());

  let missing_nt = dir.join("missing.nt");
  fs::write(
    &missing_nt,
    "reader_ver: 1\nmax_supported_ver: 1\navailable_objs:\n  []\n",
  )
  .expect("write missing env nt");
  assert!(load_env(Some(&missing_nt)).is_err());

  let empty_env = dir.join("empty.nt");
  fs::write(&empty_env, "   \n").expect("write empty env");
  assert!(load_env(Some(&empty_env)).is_err());

  let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
mod unix_tests {
  use core::time::Duration;
  use std::{
    borrow::Cow,
    cell::Cell,
    fs::{File, Permissions},
    io::{self, Read},
    net::Ipv4Addr,
    os::{fd::FromRawFd, unix::fs::PermissionsExt},
    path::Path,
    rc::Rc,
  };

  use anydb_cli::{cli::configure_cmd, error::Error as CliError};
  use anydb_pg_net::{Conn, NetCfg};
  use anydb_pg_proto::{BeMessage, FieldDescription, FormatCode, TransactionStatus};
  use anydb_pg_server::{Incoming, Listener};
  use anydb_spi_type::SqlType;
  use clap_args::clap::{ArgMatches, Command};
  use hio::{
    buf::{AsyncReadRent, WriteRentExt},
    current_driver, current_net_core,
    proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
    spawn_local,
    tcp::{TcpListener, listen},
    watch::{ProcExitStatus, wait_proc_exit},
  };
  use hio_exec::timeout;
  use hio_trait::PathView;

  use super::{fs, temp_dir};

  const TOKEN: &str = "adb1.1.caller.secretvalue";
  const POLL: Duration = Duration::from_millis(20);

  fn pipe_file(fd: i32) -> File {
    // SAFETY: `StdioMode::Pipe` yields a fresh owned file descriptor.
    unsafe { File::from_raw_fd(fd) }
  }

  fn write_file(path: &Path, content: &str, mode: u32) {
    fs::write(path, content).expect("write file");
    fs::set_permissions(path, Permissions::from_mode(mode)).expect("chmod file");
  }

  fn parse_owned(arg_li: &[String]) -> ArgMatches {
    let mut full: Vec<&str> = vec!["anydb"];
    full.extend(arg_li.iter().map(String::as_str));
    configure_cmd(Command::new("anydb"))
      .try_get_matches_from(full)
      .expect("arguments parse")
  }

  #[hio::test]
  async fn non_utf8_env_vars_fail_explicitly_without_secret_leak() -> io::Result<()> {
    let dir = temp_dir("env_utf8");
    let token_path = dir.join("token");
    write_file(&token_path, &format!("{TOKEN}\n"), 0o600);
    let token_str = token_path.display().to_string();

    // 1. Non-UTF-8 PGPASSWORD.
    let pg_args = [
      PathView::new(b"--host"),
      PathView::new(b"127.0.0.1"),
      PathView::new(b"--port"),
      PathView::new(b"1"),
      PathView::new(b"doctor"),
    ];
    let pg_env = [(
      PathView::new(b"PGPASSWORD"),
      PathView::new(b"leaked-pg-pw-\xff-tail"),
    )];
    let (exit, stderr) = spawn_capture(&pg_args, &pg_env).await?;
    assert!(matches!(exit, ProcExitStatus::Exited(1)), "{exit:?}");
    assert!(stderr.contains("PGPASSWORD"), "{stderr}");
    assert!(stderr.contains("invalid UTF-8"), "{stderr}");
    assert!(!stderr.contains("leaked-pg-pw"), "{stderr}");

    // 2. Non-UTF-8 ANYDB_ADMIN_ADDR.
    let addr_args = [
      PathView::new(b"pool"),
      PathView::new(b"status"),
      PathView::new(b"--token-file"),
      PathView::new(token_str.as_bytes()),
    ];
    let addr_env = [(
      PathView::new(b"ANYDB_ADMIN_ADDR"),
      PathView::new(b"127.0.0.1:\xff"),
    )];
    let (exit, stderr) = spawn_capture(&addr_args, &addr_env).await?;
    assert!(matches!(exit, ProcExitStatus::Exited(1)), "{exit:?}");
    assert!(stderr.contains("ANYDB_ADMIN_ADDR"), "{stderr}");
    assert!(stderr.contains("invalid UTF-8"), "{stderr}");

    // 3. Non-UTF-8 ANYDB_API_TOKEN.
    let tok_args = [
      PathView::new(b"pool"),
      PathView::new(b"status"),
      PathView::new(b"--admin-addr"),
      PathView::new(b"127.0.0.1:1"),
    ];
    let tok_env = [(
      PathView::new(b"ANYDB_API_TOKEN"),
      PathView::new(b"adb1.1.leaked.\xff-secret"),
    )];
    let (exit, stderr) = spawn_capture(&tok_args, &tok_env).await?;
    assert!(matches!(exit, ProcExitStatus::Exited(1)), "{exit:?}");
    assert!(stderr.contains("ANYDB_API_TOKEN"), "{stderr}");
    assert!(stderr.contains("invalid UTF-8"), "{stderr}");
    assert!(!stderr.contains("adb1.1.leaked"), "{stderr}");

    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }

  async fn spawn_capture(
    arg_li: &[PathView<'_>],
    env_li: &[(PathView<'_>, PathView<'_>)],
  ) -> io::Result<(ProcExitStatus, String)> {
    let opt = SpawnOpt::new()
      .with_arg_li(arg_li)
      .with_env_li(env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Pipe);
    let child = current_driver()
      .proc_spawn(
        PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb"))),
        &opt,
        &[],
      )
      .expect("spawn anydb");
    let mut stderr_file = pipe_file(child.stderr.expect("stderr pipe"));
    let exit = wait_proc_exit(child.pid).await.expect("wait anydb");
    let mut stderr = String::new();
    stderr_file.read_to_string(&mut stderr)?;
    Ok((exit, stderr))
  }

  async fn run_http_mock(
    arg_li: Vec<String>,
    body: &str,
  ) -> io::Result<(Result<(), CliError>, String)> {
    let listener: TcpListener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let stop = Rc::new(Cell::new(false));
    let body_owned = body.to_owned();
    let stop_srv = Rc::clone(&stop);
    let task = spawn_local(async move {
      while !stop_srv.get() {
        let Ok(Ok((mut stream, _))) = timeout(POLL, listener.accept()).await else {
          continue;
        };
        let mut raw = Vec::new();
        loop {
          let Ok((res, buf)) = timeout(Duration::from_secs(1), stream.read(vec![0_u8; 4096])).await
          else {
            break;
          };
          let n = res?;
          if n == 0 {
            break;
          }
          raw.extend_from_slice(&buf[..n]);
          if raw.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
          }
        }
        let reply = format!(
          "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_owned}",
          body_owned.len()
        );
        let (written, _) = stream.write_all(reply.into_bytes()).await;
        written?;
      }
      io::Result::Ok(())
    });
    let mut full_args = arg_li;
    full_args.push(String::from("--admin-addr"));
    full_args.push(format!("127.0.0.1:{port}"));
    let matches = parse_owned(&full_args);
    let mut out = Vec::new();
    let result = anydb_cli::run(&matches, &mut out).await;
    stop.set(true);
    task.await.expect("join http mock")?;
    let output = String::from_utf8(out).expect("utf8");
    Ok((result, output))
  }

  #[hio::test]
  async fn http_200_ok_false_writes_payload_and_returns_err() -> io::Result<()> {
    let dir = temp_dir("http_ok_false");
    let token_path = dir.join("token");
    write_file(&token_path, &format!("{TOKEN}\n"), 0o600);
    let token_str = token_path.display().to_string();

    let spec_path = dir.join("spec.json");
    fs::write(&spec_path, r#"{"pool_id":1}"#)?;
    let spec_str = spec_path.display().to_string();

    let deploy_path = dir.join("deploy.json");
    fs::write(&deploy_path, r#"{"manifest":{},"chunk_li":[]}"#)?;
    let deploy_str = deploy_path.display().to_string();

    let secret_path = dir.join("secret");
    write_file(&secret_path, "topsecret-val\n", 0o600);
    let secret_str = secret_path.display().to_string();

    let cases: Vec<(Vec<&str>, &str, &str)> = vec![
      (
        vec!["pool", "weight", "--pool-id", "1", "--weight", "2"],
        r#"{"ok":false,"generation":0}"#,
        "error",
      ),
      (
        vec!["pool", "drain", "--pool-id", "1"],
        r#"{"ok":false,"generation":0}"#,
        "error",
      ),
      (
        vec!["pool", "drive", "--endpoint", "nvme0", "--online", "false"],
        r#"{"ok":false,"toggled":false,"generation":0}"#,
        "error",
      ),
      (
        vec!["pool", "rebalance"],
        r#"{"ok":false,"active":false,"draining_pool_li":[],"current_pool_id":null,"migrated_objs":0,"migrated_bytes":0,"skipped_objs":0,"conflicts":0,"version_conflicts":0,"cleaned_up":0,"decommissioned_pools":0,"errors":1,"last_error":"rebalance aborted","batch_cnt":0,"completed":false,"stopped":true}"#,
        "rebalance aborted",
      ),
      (
        vec!["pool", "expand", "--spec", &spec_str, "--preflight"],
        r#"{"ok":false}"#,
        "error",
      ),
      (
        vec!["pool", "expand", "--spec", &spec_str],
        r#"{"ok":false,"generation":0}"#,
        "error",
      ),
      (
        vec![
          "witness",
          "add-candidate",
          "--node-id",
          "2",
          "--addr",
          "127.0.0.1:9000",
        ],
        r#"{"ok":false}"#,
        "error",
      ),
      (
        vec!["witness", "begin-reconfig", "--voter", "1,2"],
        r#"{"ok":false}"#,
        "error",
      ),
      (
        vec!["worker", "deploy", "--request", &deploy_str],
        r#"{"ok":false,"etag":""}"#,
        "error",
      ),
      (
        vec![
          "worker",
          "secret",
          "set",
          "--worker",
          "app",
          "--key",
          "API_KEY",
          "--value-file",
          &secret_str,
        ],
        r#"{"ok":false,"tenant_id":1,"worker_name":"app","secret_key":"API_KEY","key_ver":1,"updated_ms":1,"error":"rejected topsecret-val"}"#,
        "error",
      ),
      (
        vec!["worker", "secret", "ls", "--worker", "app"],
        r#"{"ok":false,"secret_li":[]}"#,
        "secret_key",
      ),
      (
        vec![
          "worker", "secret", "rm", "--worker", "app", "--key", "API_KEY",
        ],
        r#"{"ok":false,"tenant_id":1,"worker_name":"app","secret_key":"API_KEY","deleted":false}"#,
        "error",
      ),
    ];

    for (cmd_li, body, expected_out) in cases {
      let mut args: Vec<String> = cmd_li.into_iter().map(String::from).collect();
      args.push(String::from("--token-file"));
      args.push(token_str.clone());
      let (res, out) = run_http_mock(args, body).await?;
      let err = res.expect_err("ok:false must return Err");
      assert!(
        out.contains(expected_out),
        "missing output for {body}: {out}"
      );
      assert!(!err.to_string().contains("topsecret-val"), "{err}");
      assert!(!err.to_string().contains(TOKEN), "{err}");
    }

    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }

  async fn send_be(conn: &mut Conn, msg: BeMessage<'_>) -> io::Result<()> {
    let mut buf = Vec::new();
    msg
      .encode(&mut buf)
      .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    conn.write_frame(buf[0], &buf[5..]).await?;
    conn.flush().await?;
    Ok(())
  }

  #[hio::test]
  async fn token_sql_ok_false_writes_payload_and_returns_err() -> io::Result<()> {
    let cases = [
      (
        vec!["token", "new", "--label", "ci"],
        r#"{"ok":false,"credential_id":0,"tenant_id":1,"principal_id":1,"label":"ci","engine_mask":1,"cap_mask":1,"resource_id":null,"created_ms":0,"expires_ms":null,"token":""}"#,
        "error",
      ),
      (
        vec!["token", "revoke", "--credential-id", "11"],
        r#"{"ok":false,"revoked":false}"#,
        "error",
      ),
      (
        vec!["token", "ls"],
        r#"{"ok":false,"tokens":[]}"#,
        "credential_id",
      ),
    ];

    for (cmd_li, json_payload, expected_out) in cases {
      let listener = Listener::bind_tcp(
        current_net_core(),
        (Ipv4Addr::LOCALHOST, 0),
        NetCfg::default(),
      )?;
      let port = listener.tcp_addr()?.port();
      let payload = json_payload.to_owned();
      let srv = spawn_local(async move {
        let Incoming::Conn(mut conn) = listener.accept().await? else {
          return Err(io::Error::other("unexpected cancel"));
        };
        let _ = conn.read_startup().await?;
        send_be(&mut conn, BeMessage::AuthenticationOk).await?;
        send_be(
          &mut conn,
          BeMessage::ReadyForQuery {
            status: TransactionStatus::Idle,
          },
        )
        .await?;
        while let Some(frame) = conn.read_frame().await? {
          if frame.tag == b'X' {
            break;
          }
          if frame.tag == b'Q' {
            let fields = Cow::Owned(vec![FieldDescription::new(
              "token",
              SqlType::Text,
              FormatCode::Text,
            )]);
            send_be(&mut conn, BeMessage::RowDescription(fields)).await?;
            send_be(
              &mut conn,
              BeMessage::DataRow(Cow::Owned(vec![Some(payload.as_bytes())])),
            )
            .await?;
            send_be(&mut conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
            send_be(
              &mut conn,
              BeMessage::ReadyForQuery {
                status: TransactionStatus::Idle,
              },
            )
            .await?;
          }
        }
        io::Result::Ok(())
      });

      let mut args = vec![
        String::from("--host"),
        String::from("127.0.0.1"),
        String::from("--port"),
        port.to_string(),
        String::from("--sslmode"),
        String::from("disable"),
      ];
      args.extend(cmd_li.into_iter().map(String::from));
      let matches = parse_owned(&args);
      let mut out = Vec::new();
      let res = anydb_cli::run(&matches, &mut out).await;
      srv.await.expect("join token server")?;
      let err = res.expect_err("token ok:false must return Err");
      let text = String::from_utf8(out).expect("utf8");
      assert!(text.contains(expected_out), "{text}");
      assert!(!err.to_string().is_empty());
    }
    Ok(())
  }
}
