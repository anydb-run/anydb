//! Integration coverage for operational pool and witness admin routes.

#[cfg(unix)]
mod unix_tests {
  use core::time::Duration;
  use std::{
    cell::{Cell, RefCell},
    env,
    fs::{self, Permissions},
    io,
    net::Ipv4Addr,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process,
    rc::Rc,
  };

  use anydb_base::now_ms;
  use anydb_cli::{
    cli::configure_cmd, command::admin_http::resolve_token_with_env, error::Error as CliError,
  };
  use clap_args::clap::{ArgMatches, Command};
  use hio::{
    buf::{AsyncReadRent, WriteRentExt},
    tcp::{TcpListener, listen},
  };
  use hio_exec::timeout;

  const TOKEN: &str = "adb1.1.caller.secretvalue";
  const CALLER_BEARER: &str = "Bearer adb1.1.caller.secretvalue";
  const POLL: Duration = Duration::from_millis(20);

  #[derive(Clone, Copy)]
  enum Encoding {
    Plain,
    Chunked,
    BrokenChunk,
  }

  #[derive(Default)]
  struct CapturedRequest {
    method: String,
    path: String,
    authorization: Option<String>,
    body: String,
  }

  struct Outcome {
    result: Result<(), CliError>,
    output: String,
    request: Option<CapturedRequest>,
  }

  fn parse_owned(arg_li: &[String]) -> ArgMatches {
    let mut full: Vec<&str> = vec!["anydb"];
    full.extend(arg_li.iter().map(String::as_str));
    configure_cmd(Command::new("anydb"))
      .try_get_matches_from(full)
      .expect("arguments parse")
  }

  fn leaf(parsed: &ArgMatches) -> &ArgMatches {
    let Some((_, group)) = parsed.subcommand() else {
      panic!("missing command group");
    };
    let Some((_, leaf)) = group.subcommand() else {
      panic!("missing leaf command");
    };
    leaf
  }

  fn temp_dir(tag: &str) -> PathBuf {
    let dir = env::temp_dir().join(format!(
      "anydb_cli_ops_{tag}_{}_{}",
      process::id(),
      now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
  }

  fn write_file(path: &Path, content: &str, mode: u32) {
    fs::write(path, content).expect("write file");
    fs::set_permissions(path, Permissions::from_mode(mode)).expect("chmod file");
  }

  fn write_token(dir: &Path, token: &str) -> String {
    let path = dir.join("token");
    write_file(&path, &format!("{token}\n"), 0o600);
    path.display().to_string()
  }

  fn find_header_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|window| {
      window[0] == b'\r' && window[1] == b'\n' && window[2] == b'\r' && window[3] == b'\n'
    })
  }

  fn request_complete(raw: &[u8]) -> bool {
    let Some(pos) = find_header_end(raw) else {
      return false;
    };
    let head = String::from_utf8_lossy(&raw[..pos]);
    let mut content_len = 0_usize;
    for line in head.lines().skip(1) {
      if let Some((name, value)) = line.split_once(':')
        && name.trim().eq_ignore_ascii_case("content-length")
      {
        content_len = value.trim().parse().unwrap_or(0);
      }
    }
    raw.len() >= pos.saturating_add(4).saturating_add(content_len)
  }

  fn parse_request(raw: &[u8]) -> CapturedRequest {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let mut lines = head.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();
    let mut authorization = None;
    for line in lines {
      if let Some((name, value)) = line.split_once(':')
        && name.trim().eq_ignore_ascii_case("authorization")
      {
        authorization = Some(value.trim().to_owned());
      }
    }
    CapturedRequest {
      method,
      path,
      authorization,
      body: body.to_owned(),
    }
  }

  fn build_reply(status: u16, body: &str, encoding: Encoding) -> String {
    match encoding {
      Encoding::Plain => format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
      ),
      Encoding::Chunked => {
        let bytes = body.as_bytes();
        let split = bytes.len() / 2;
        let mut wire = String::new();
        for part in [&bytes[..split], &bytes[split..]] {
          if part.is_empty() {
            continue;
          }
          wire.push_str(&format!("{:x};ignored=yes\r\n", part.len()));
          wire.push_str(&String::from_utf8_lossy(part));
          wire.push_str("\r\n");
        }
        wire.push_str("0\r\n\r\n");
        format!(
          "HTTP/1.1 {status} OK\r\nTransfer-Encoding: Chunked\r\nConnection: close\r\n\r\n{wire}"
        )
      }
      Encoding::BrokenChunk => format!(
        "HTTP/1.1 {status} OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nZZ\r\nbad"
      ),
    }
  }

  async fn mock_server(
    listener: TcpListener,
    status: u16,
    body: String,
    encoding: Encoding,
    captured: Rc<RefCell<Option<CapturedRequest>>>,
    stop: Rc<Cell<bool>>,
  ) -> io::Result<()> {
    while !stop.get() {
      let accepted = timeout(POLL, listener.accept()).await;
      let (mut stream, _peer) = match accepted {
        Ok(Ok(pair)) => pair,
        Ok(Err(error)) => return Err(error.into()),
        Err(_) => continue,
      };
      let mut raw = Vec::new();
      loop {
        let read = timeout(Duration::from_secs(2), stream.read(vec![0_u8; 8192])).await;
        let (result, chunk) = match read {
          Ok(pair) => pair,
          Err(_) => break,
        };
        let count = result?;
        if count == 0 {
          break;
        }
        raw.extend_from_slice(&chunk[..count]);
        if request_complete(&raw) {
          break;
        }
      }
      if !raw.is_empty() {
        *captured.borrow_mut() = Some(parse_request(&raw));
      }
      let reply = build_reply(status, &body, encoding);
      let (written, _) = stream.write_all(reply.into_bytes()).await;
      written?;
    }
    Ok(())
  }

  async fn run_with_mock(
    build_arg_li: impl FnOnce(u16) -> Vec<String>,
    status: u16,
    body: &str,
    encoding: Encoding,
  ) -> io::Result<Outcome> {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let captured = Rc::new(RefCell::new(None));
    let stop = Rc::new(Cell::new(false));
    let task = hio::spawn_local(mock_server(
      listener,
      status,
      body.to_owned(),
      encoding,
      Rc::clone(&captured),
      Rc::clone(&stop),
    ));
    let arg_li = build_arg_li(port);
    let matches = parse_owned(&arg_li);
    let mut out = Vec::new();
    let result = anydb_cli::run(&matches, &mut out).await;
    stop.set(true);
    task.await.expect("join mock server")?;
    let output =
      String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let request = captured.borrow_mut().take();
    Ok(Outcome {
      result,
      output,
      request,
    })
  }

  fn base_args(port: u16, leaf_li: &[&str], token_file: &str) -> Vec<String> {
    let mut arg_li: Vec<String> = leaf_li.iter().map(|value| String::from(*value)).collect();
    arg_li.push(String::from("--admin-addr"));
    arg_li.push(format!("127.0.0.1:{port}"));
    arg_li.push(String::from("--token-file"));
    arg_li.push(token_file.to_owned());
    arg_li
  }

  #[hio::test]
  async fn pool_drain_and_drive_call_admin_routes() -> io::Result<()> {
    let dir = temp_dir("poolctl");
    let token_file = write_token(&dir, TOKEN);

    let outcome = run_with_mock(
      |port| base_args(port, &["pool", "drain", "--pool-id", "4"], &token_file),
      200,
      r#"{"ok":true,"generation":12}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("pool drain succeeds");
    assert!(outcome.output.contains("pool drain"), "{}", outcome.output);
    assert!(outcome.output.contains("12"), "{}", outcome.output);
    let request = outcome.request.expect("captured drain request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/obj/pool/drain");
    assert_eq!(request.authorization.as_deref(), Some(CALLER_BEARER));
    assert!(request.body.contains("\"pool_id\":4"), "{}", request.body);

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "pool",
            "drive",
            "--endpoint",
            "nvme0:9102",
            "--online",
            "false",
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"toggled":true,"generation":13}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("pool drive succeeds");
    assert!(outcome.output.contains("pool drive"), "{}", outcome.output);
    assert!(outcome.output.contains("13"), "{}", outcome.output);
    let request = outcome.request.expect("captured drive request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/obj/pool/drive");
    assert!(
      request.body.contains("\"endpoint\":\"nvme0:9102\""),
      "{}",
      request.body
    );
    assert!(
      request.body.contains("\"online\":false"),
      "{}",
      request.body
    );
    Ok(())
  }

  #[hio::test]
  async fn pool_expand_commits_spec_without_preflight() -> io::Result<()> {
    let dir = temp_dir("poolexpand");
    let spec = dir.join("spec.json");
    let spec_body = r#"{"pool_id":5,"data_cnt":2,"parity_cnt":1,"stripe_byte":4096,"weight":8,"tier":null,"sets":[]}"#;
    fs::write(&spec, spec_body).expect("write spec");
    let spec_path = spec.display().to_string();
    let token_file = write_token(&dir, TOKEN);

    let outcome = run_with_mock(
      |port| base_args(port, &["pool", "expand", "--spec", &spec_path], &token_file),
      200,
      r#"{"ok":true,"generation":14}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("pool expand succeeds");
    assert!(outcome.output.contains("pool expand"), "{}", outcome.output);
    assert!(outcome.output.contains("14"), "{}", outcome.output);
    let request = outcome.request.expect("captured expand request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/obj/pool/expand");
    assert_eq!(request.body, spec_body);
    Ok(())
  }

  #[hio::test]
  async fn witness_add_candidate_and_begin_reconfig_routes() -> io::Result<()> {
    let dir = temp_dir("witnessops");
    let token_file = write_token(&dir, TOKEN);

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "witness",
            "add-candidate",
            "--node-id",
            "2",
            "--addr",
            "127.0.0.1:19000",
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("witness add-candidate succeeds");
    assert!(
      outcome.output.contains("witness add-candidate"),
      "{}",
      outcome.output
    );
    let request = outcome.request.expect("captured add-candidate request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/witness/add-candidate");
    assert!(request.body.contains("\"node_id\":2"), "{}", request.body);
    assert!(
      request.body.contains("\"addr\":\"127.0.0.1:19000\""),
      "{}",
      request.body
    );

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "witness",
            "begin-reconfig",
            "--voter",
            "1,2",
            "--voter",
            "3",
            "--candidate",
            "4:127.0.0.1:19001",
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("witness begin-reconfig succeeds");
    assert!(
      outcome.output.contains("witness begin-reconfig"),
      "{}",
      outcome.output
    );
    let request = outcome.request.expect("captured begin-reconfig request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/witness/begin-reconfig");
    assert!(request.body.contains("[1,2,3]"), "{}", request.body);
    assert!(
      request
        .body
        .contains("{\"node_id\":4,\"addr\":\"127.0.0.1:19001\"}"),
      "{}",
      request.body
    );

    for (cmd_str, expected_body) in [
      (
        "witness add-candidate --node-id 2 --addr 127.0.0.1:19000 --addr 127.0.0.1:19001",
        r#"{"node_id":2,"addr_li":["127.0.0.1:19000","127.0.0.1:19001"]}"#,
      ),
      (
        "witness begin-reconfig --voter 1,2,4 --candidate 4:127.0.0.1:19001 --candidate 4:127.0.0.1:19002",
        r#"{"voters":[1,2,4],"candidates":[{"node_id":4,"addr_li":["127.0.0.1:19001","127.0.0.1:19002"]}]}"#,
      ),
    ] {
      let leaf_li: Vec<&str> = cmd_str.split(' ').collect();
      let outcome = run_with_mock(
        |port| base_args(port, &leaf_li, &token_file),
        200,
        r#"{"ok":true}"#,
        Encoding::Plain,
      )
      .await?;
      outcome.result.expect("multi-endpoint witness route ok");
      assert_eq!(outcome.request.expect("req").body, expected_body);
    }
    Ok(())
  }

  #[hio::test]
  async fn chunked_response_is_decoded_and_malformed_chunks_fail() -> io::Result<()> {
    let dir = temp_dir("chunked");
    let token_file = write_token(&dir, TOKEN);
    let reply = r#"{"self_id":7,"local_addr":"127.0.0.1:19000","member_li":[7],"comm_peer_li":[7,8],"fenced":false,"committed_slot":99,"term":1,"member_epoch":0}"#;
    let outcome = run_with_mock(
      |port| base_args(port, &["witness", "status"], &token_file),
      200,
      reply,
      Encoding::Chunked,
    )
    .await?;
    outcome.result.expect("chunked witness status succeeds");
    assert!(outcome.output.contains("99"), "{}", outcome.output);
    assert!(outcome.output.contains("127.0.0.1:19000"));

    let outcome = run_with_mock(
      |port| base_args(port, &["witness", "status"], &token_file),
      200,
      reply,
      Encoding::BrokenChunk,
    )
    .await?;
    let error = outcome
      .result
      .expect_err("malformed chunked response must fail");
    assert!(error.to_string().contains("chunk"), "{error}");
    Ok(())
  }

  #[test]
  fn token_file_rejects_symlink_and_directory() {
    let dir = temp_dir("tokenlinks");
    let target = dir.join("token_target");
    write_file(&target, "adb1.fromfile.secret\n", 0o600);
    let link = dir.join("token_link");
    symlink(&target, &link).expect("create symlink");
    let link_text = link.display().to_string();
    let parsed = parse_owned(&base_args_no_port(&[
      "pool",
      "status",
      "--token-file",
      &link_text,
    ]));
    let err = resolve_token_with_env(leaf(&parsed), None).expect_err("symlink token file rejected");
    let text = err.to_string();
    assert!(text.contains("symbolic link"), "{text}");
    assert!(!text.contains("adb1.fromfile.secret"), "{text}");

    let dir_text = dir.display().to_string();
    let parsed = parse_owned(&base_args_no_port(&[
      "pool",
      "status",
      "--token-file",
      &dir_text,
    ]));
    let err =
      resolve_token_with_env(leaf(&parsed), None).expect_err("directory token file rejected");
    assert!(err.to_string().contains("regular file"), "{err}");
  }

  #[hio::test]
  async fn rejects_url_scheme_admin_address() {
    let dir = temp_dir("scheme");
    let token_file = write_token(&dir, TOKEN);
    let full = vec![
      String::from("pool"),
      String::from("status"),
      String::from("--admin-addr"),
      String::from("https://127.0.0.1:9100"),
      String::from("--token-file"),
      token_file,
    ];
    let matches = parse_owned(&full);
    let mut out = Vec::new();
    let err = anydb_cli::run(&matches, &mut out)
      .await
      .expect_err("scheme-prefixed admin address must fail");
    assert!(err.to_string().contains("URL scheme"), "{err}");
  }

  #[hio::test]
  async fn worker_secret_set_ls_rm_routes() -> io::Result<()> {
    let dir = temp_dir("workersecret");
    let token_file = write_token(&dir, TOKEN);
    let secret_file = dir.join("secret_value");
    write_file(&secret_file, "topsecret\n", 0o600);
    let secret_path = secret_file.display().to_string();

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker",
            "secret",
            "set",
            "--worker",
            "api/edge",
            "--key",
            "API_KEY",
            "--value-file",
            &secret_path,
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"tenant_id":1,"worker_name":"api/edge","secret_key":"API_KEY","key_ver":1,"updated_ms":1234}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("worker secret set succeeds");
    assert!(outcome.output.contains("API_KEY"), "{}", outcome.output);
    assert!(outcome.output.contains("1234"), "{}", outcome.output);
    assert!(!outcome.output.contains("topsecret"));
    assert!(!outcome.output.contains(TOKEN));
    let request = outcome.request.expect("captured secret set request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/worker/secret");
    assert_eq!(request.authorization.as_deref(), Some(CALLER_BEARER));
    assert!(request.body.contains("\"tenant_id\":1"), "{}", request.body);
    assert!(
      request.body.contains("\"worker_name\":\"api/edge\""),
      "{}",
      request.body
    );
    assert!(
      request.body.contains("\"secret_key\":\"API_KEY\""),
      "{}",
      request.body
    );
    assert!(
      request.body.contains("\"secret_value\":\"topsecret\""),
      "{}",
      request.body
    );

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &["worker", "secret", "ls", "--worker", "api/edge"],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"tenant_id":1,"worker_name":"api/edge","secret_li":[{"secret_key":"API_KEY","updated_ms":1234}]}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("worker secret ls succeeds");
    assert!(outcome.output.contains("API_KEY"), "{}", outcome.output);
    assert!(outcome.output.contains("1234"), "{}", outcome.output);
    let request = outcome.request.expect("captured secret ls request");
    assert_eq!(request.method, "GET");
    assert_eq!(
      request.path,
      "/api/v1/worker/secret?tenant_id=1&worker_name=api%2Fedge"
    );

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker", "secret", "rm", "--worker", "api/edge", "--key", "API_KEY",
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"tenant_id":1,"worker_name":"api/edge","secret_key":"API_KEY","deleted":true}"#,
      Encoding::Plain,
    )
    .await?;
    outcome.result.expect("worker secret rm succeeds");
    assert!(outcome.output.contains("API_KEY"), "{}", outcome.output);
    assert!(outcome.output.contains("true"), "{}", outcome.output);
    let request = outcome.request.expect("captured secret rm request");
    assert_eq!(request.method, "DELETE");
    assert_eq!(request.path, "/api/v1/worker/secret");
    assert!(
      request.body.contains("\"secret_key\":\"API_KEY\""),
      "{}",
      request.body
    );
    Ok(())
  }

  #[hio::test]
  async fn worker_secret_rejects_unsafe_sources_and_redacts_errors() -> io::Result<()> {
    let dir = temp_dir("secretsafe");
    let token_file = write_token(&dir, TOKEN);
    let target = dir.join("value_target");
    write_file(&target, "topsecret\n", 0o600);
    let link = dir.join("value_link");
    symlink(&target, &link).expect("create symlink");
    let link_text = link.display().to_string();
    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker",
            "secret",
            "set",
            "--worker",
            "app",
            "--key",
            "API_KEY",
            "--value-file",
            &link_text,
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
      Encoding::Plain,
    )
    .await?;
    let error = outcome.result.expect_err("symlink secret file must fail");
    let text = error.to_string();
    assert!(text.contains("symbolic link"), "{text}");
    assert!(!text.contains("topsecret"), "{text}");
    assert!(outcome.request.is_none());

    let loose = dir.join("value_loose");
    write_file(&loose, "topsecret\n", 0o644);
    let loose_text = loose.display().to_string();
    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker",
            "secret",
            "set",
            "--worker",
            "app",
            "--key",
            "API_KEY",
            "--value-file",
            &loose_text,
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
      Encoding::Plain,
    )
    .await?;
    let error = outcome.result.expect_err("non-0600 secret file must fail");
    let text = error.to_string();
    assert!(text.contains("0600"), "{text}");
    assert!(!text.contains("topsecret"), "{text}");
    assert!(outcome.request.is_none());

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker",
            "secret",
            "set",
            "--worker",
            "app",
            "--key",
            "API_KEY",
            "--value-file",
            &link_text,
            "--value-stdin",
          ],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
      Encoding::Plain,
    )
    .await?;
    let error = outcome
      .result
      .expect_err("duplicate secret sources must fail");
    assert!(error.to_string().contains("only one"), "{error}");
    assert!(outcome.request.is_none());

    let secure = dir.join("value_secure");
    write_file(&secure, "topsecret\n", 0o600);
    let secure_text = secure.display().to_string();
    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &[
            "worker",
            "secret",
            "set",
            "--worker",
            "app",
            "--key",
            "API_KEY",
            "--value-file",
            &secure_text,
          ],
          &token_file,
        )
      },
      500,
      r#"{"ok":false,"error":"rejected topsecret"}"#,
      Encoding::Plain,
    )
    .await?;
    let error = outcome
      .result
      .expect_err("secret set server error must fail");
    let text = error.to_string();
    assert!(text.contains("[redacted]"), "{text}");
    assert!(!text.contains("topsecret"), "{text}");
    Ok(())
  }

  fn base_args_no_port(leaf_li: &[&str]) -> Vec<String> {
    leaf_li.iter().map(|value| String::from(*value)).collect()
  }
}
