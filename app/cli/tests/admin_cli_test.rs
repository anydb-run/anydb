//! Integration coverage for worker deploy, pool, witness, and token admin commands.

#[cfg(unix)]
mod unix_tests {
  use core::time::Duration;
  use std::{
    cell::{Cell, RefCell},
    env,
    fs::{self, Permissions},
    io,
    net::Ipv4Addr,
    os::unix::fs::PermissionsExt,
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
    proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
    spawn_local,
    tcp::{TcpListener, listen},
    watch::{ProcExitStatus, wait_proc_exit},
  };
  use hio_exec::timeout;
  use hio_trait::PathView;

  const TOKEN: &str = "adb1.1.caller.secretvalue";
  const CALLER_BEARER: &str = "Bearer adb1.1.caller.secretvalue";
  const POLL: Duration = Duration::from_millis(20);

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

  fn parse_match(arg_li: &[&str]) -> ArgMatches {
    let mut full = vec!["anydb"];
    full.extend_from_slice(arg_li);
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
      "anydb_cli_admin_{tag}_{}_{}",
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

  fn write_token(dir: &Path, name: &str, token: &str) -> String {
    let path = dir.join(name);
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

  async fn mock_server(
    listener: TcpListener,
    status: u16,
    body: String,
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
      let reply = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
      );
      let (written, _) = stream.write_all(reply.into_bytes()).await;
      written?;
    }
    Ok(())
  }

  async fn run_with_mock(
    build_arg_li: impl FnOnce(u16) -> Vec<String>,
    status: u16,
    body: &str,
  ) -> io::Result<Outcome> {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let captured = Rc::new(RefCell::new(None));
    let stop = Rc::new(Cell::new(false));
    let task = spawn_local(mock_server(
      listener,
      status,
      body.to_owned(),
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

  #[test]
  fn parses_operational_command_flags() {
    let parsed = parse_match(&[
      "worker",
      "deploy",
      "--request",
      "deploy.json",
      "--token-file",
      "token.txt",
    ]);
    let Some(("worker", worker)) = parsed.subcommand() else {
      panic!("missing worker command");
    };
    let Some(("deploy", deploy)) = worker.subcommand() else {
      panic!("missing worker deploy command");
    };
    assert_eq!(
      deploy.get_one::<String>("request").map(String::as_str),
      Some("deploy.json")
    );
    assert_eq!(
      deploy.get_one::<String>("token-file").map(String::as_str),
      Some("token.txt")
    );

    let parsed = parse_match(&[
      "pool",
      "expand",
      "--spec",
      "spec.json",
      "--preflight",
      "--token-stdin",
    ]);
    let expand = leaf(&parsed);
    assert_eq!(
      expand.get_one::<String>("spec").map(String::as_str),
      Some("spec.json")
    );
    assert!(expand.get_flag("preflight"));
    assert!(expand.get_flag("token-stdin"));

    let parsed = parse_match(&["pool", "drain", "--pool-id", "3"]);
    assert_eq!(
      leaf(&parsed)
        .get_one::<String>("pool-id")
        .map(String::as_str),
      Some("3")
    );

    let parsed = parse_match(&[
      "pool",
      "drive",
      "--endpoint",
      "127.0.0.1:9000",
      "--online",
      "false",
    ]);
    let drive = leaf(&parsed);
    assert_eq!(
      drive.get_one::<String>("endpoint").map(String::as_str),
      Some("127.0.0.1:9000")
    );
    assert_eq!(
      drive.get_one::<String>("online").map(String::as_str),
      Some("false")
    );

    let parsed = parse_match(&["pool", "weight", "--pool-id", "3", "--weight", "7"]);
    let weight = leaf(&parsed);
    assert_eq!(
      weight.get_one::<String>("pool-id").map(String::as_str),
      Some("3")
    );
    assert_eq!(
      weight.get_one::<String>("weight").map(String::as_str),
      Some("7")
    );

    let parsed = parse_match(&["witness", "status"]);
    let Some(("witness", witness)) = parsed.subcommand() else {
      panic!("missing witness command");
    };
    let Some(("status", status)) = witness.subcommand() else {
      panic!("missing witness status command");
    };
    assert!(!status.get_flag("token-stdin"));

    let parsed = parse_match(&[
      "witness",
      "add-candidate",
      "--node-id",
      "2",
      "--addr",
      "127.0.0.1:19000",
    ]);
    let candidate = leaf(&parsed);
    assert_eq!(
      candidate.get_one::<String>("node-id").map(String::as_str),
      Some("2")
    );
    assert_eq!(
      candidate.get_one::<String>("addr").map(String::as_str),
      Some("127.0.0.1:19000")
    );

    let multi = parse_match(&[
      "witness",
      "add-candidate",
      "--node-id",
      "2",
      "--addr",
      "127.0.0.1:19000",
      "--addr",
      "127.0.0.1:19001",
      "--addr-li",
      "127.0.0.1:19002",
    ]);
    let multi_leaf = leaf(&multi);
    assert_eq!(
      multi_leaf
        .get_many::<String>("addr")
        .expect("addrs")
        .count(),
      2
    );
    assert_eq!(
      multi_leaf
        .get_many::<String>("addr-li")
        .expect("addr-li")
        .count(),
      1
    );

    let parsed = parse_match(&[
      "witness",
      "begin-reconfig",
      "--voter",
      "1,2",
      "--voter",
      "3",
      "--candidate",
      "4:127.0.0.1:19001",
    ]);
    let reconfig = leaf(&parsed);
    assert_eq!(
      reconfig
        .get_many::<String>("voter")
        .expect("voters")
        .count(),
      2
    );
    assert_eq!(
      reconfig
        .get_many::<String>("candidate")
        .expect("candidates")
        .count(),
      1
    );

    let parsed = parse_match(&[
      "token",
      "new",
      "--label",
      "ci",
      "--principal-id",
      "2",
      "--engine-mask",
      "5",
      "--cap-mask",
      "7",
      "--resource-id",
      "9",
      "--expires-ms",
      "100",
    ]);
    let create = leaf(&parsed);
    assert_eq!(
      create.get_one::<String>("label").map(String::as_str),
      Some("ci")
    );
    assert_eq!(
      create.get_one::<String>("cap-mask").map(String::as_str),
      Some("7")
    );
    assert_eq!(
      create.get_one::<String>("expires-ms").map(String::as_str),
      Some("100")
    );

    let parsed = parse_match(&["token", "ls", "--principal-id", "2"]);
    assert_eq!(
      leaf(&parsed)
        .get_one::<String>("principal-id")
        .map(String::as_str),
      Some("2")
    );

    let parsed = parse_match(&["token", "revoke", "--credential-id", "11"]);
    assert_eq!(
      leaf(&parsed)
        .get_one::<String>("credential-id")
        .map(String::as_str),
      Some("11")
    );

    let parsed = parse_match(&[
      "worker",
      "secret",
      "set",
      "--worker",
      "app",
      "--key",
      "API_KEY",
      "--value-stdin",
    ]);
    let Some(("worker", worker)) = parsed.subcommand() else {
      panic!("missing worker command");
    };
    let Some(("secret", secret)) = worker.subcommand() else {
      panic!("missing worker secret command");
    };
    let Some(("set", set)) = secret.subcommand() else {
      panic!("missing worker secret set command");
    };
    assert_eq!(
      set.get_one::<String>("worker").map(String::as_str),
      Some("app")
    );
    assert_eq!(
      set.get_one::<String>("key").map(String::as_str),
      Some("API_KEY")
    );
    assert!(set.get_flag("value-stdin"));
  }

  #[test]
  fn rejects_plaintext_token_argument() {
    let result = configure_cmd(Command::new("anydb")).try_get_matches_from([
      "anydb",
      "pool",
      "status",
      "--token",
      "adb1.secret",
    ]);
    assert!(result.is_err());
  }

  #[test]
  fn rejects_plaintext_secret_argument_and_legacy_token_list() {
    let result = configure_cmd(Command::new("anydb")).try_get_matches_from([
      "anydb",
      "worker",
      "secret",
      "set",
      "--worker",
      "app",
      "--key",
      "API_KEY",
      "--value",
      "plaintext",
    ]);
    assert!(result.is_err());

    let result =
      configure_cmd(Command::new("anydb")).try_get_matches_from(["anydb", "token", "list"]);
    assert!(result.is_err());
  }

  #[test]
  fn token_sources_follow_safe_rules() {
    let parsed = parse_match(&["pool", "status"]);
    let err = resolve_token_with_env(leaf(&parsed), None).expect_err("missing token must fail");
    assert!(err.to_string().contains("ANYDB_API_TOKEN"), "{err}");
    let err = resolve_token_with_env(leaf(&parsed), Some("   ")).expect_err("blank token fails");
    assert!(err.to_string().contains("ANYDB_API_TOKEN"), "{err}");
    let token = resolve_token_with_env(leaf(&parsed), Some("  adb1.root.secret \n"))
      .expect("environment token resolves");
    assert_eq!(token, "adb1.root.secret");
    let err =
      resolve_token_with_env(leaf(&parsed), Some("adb1 with space")).expect_err("bad chars fail");
    assert!(err.to_string().contains("invalid characters"), "{err}");
    assert!(!err.to_string().contains("adb1 with space"));
  }

  #[test]
  fn token_file_requires_strict_0600() {
    let dir = temp_dir("mode");
    let good = dir.join("token");
    write_file(&good, "adb1.fromfile.secret\n", 0o600);
    let good_text = good.display().to_string();
    let parsed = parse_match(&["pool", "status", "--token-file", &good_text]);
    let token = resolve_token_with_env(leaf(&parsed), None).expect("0600 token file accepted");
    assert_eq!(token, "adb1.fromfile.secret");

    for mode in [0o644, 0o640, 0o400] {
      let bad = dir.join(format!("token_{mode:o}"));
      write_file(&bad, "adb1.fromfile.secret\n", mode);
      let path_text = bad.display().to_string();
      let parsed = parse_match(&["pool", "status", "--token-file", &path_text]);
      let err =
        resolve_token_with_env(leaf(&parsed), None).expect_err("non-0600 token file rejected");
      let text = err.to_string();
      assert!(text.contains("0600"), "{text}");
      assert!(!text.contains("adb1.fromfile.secret"), "{text}");
    }

    let missing = dir.join("missing_token");
    let missing_text = missing.display().to_string();
    let parsed = parse_match(&["pool", "status", "--token-file", &missing_text]);
    let err = resolve_token_with_env(leaf(&parsed), None).expect_err("missing token file fails");
    assert!(err.to_string().contains("unreadable"), "{err}");

    let empty = dir.join("empty_token");
    write_file(&empty, "  \n", 0o600);
    let empty_text = empty.display().to_string();
    let parsed = parse_match(&["pool", "status", "--token-file", &empty_text]);
    let err = resolve_token_with_env(leaf(&parsed), None).expect_err("empty token file fails");
    assert!(err.to_string().contains("empty"), "{err}");

    let parsed = parse_match(&[
      "pool",
      "status",
      "--token-stdin",
      "--token-file",
      &good_text,
    ]);
    let err = resolve_token_with_env(leaf(&parsed), None).expect_err("duplicate source fails");
    assert!(err.to_string().contains("only one"), "{err}");
  }

  #[hio::test]
  async fn worker_deploy_posts_request_without_echoing_token() -> io::Result<()> {
    let dir = temp_dir("worker");
    let request = dir.join("request.json");
    let request_body =
      r#"{"manifest":{"tenant_id":1,"name":"app","entry":"index.js","chunk_li":[]},"chunk_li":[]}"#;
    fs::write(&request, request_body).expect("write request");
    let request_path = request.display().to_string();
    let token_file = write_token(&dir, "token", TOKEN);
    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &["worker", "deploy", "--request", &request_path],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"etag":"etag-42"}"#,
    )
    .await?;
    outcome.result.expect("worker deploy succeeds");
    assert!(outcome.output.contains("etag-42"), "{}", outcome.output);
    assert!(!outcome.output.contains(TOKEN), "{}", outcome.output);
    let request = outcome.request.expect("captured request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/worker/deploy");
    assert_eq!(request.authorization.as_deref(), Some(CALLER_BEARER));
    assert_eq!(request.body, request_body);
    Ok(())
  }

  #[hio::test]
  async fn pool_expand_preflight_and_weight_call_admin_routes() -> io::Result<()> {
    let dir = temp_dir("pool");
    let spec = dir.join("spec.json");
    let spec_body = r#"{"pool_id":3,"data_cnt":2,"parity_cnt":1,"stripe_byte":4096,"weight":10,"tier":null,"sets":[]}"#;
    fs::write(&spec, spec_body).expect("write spec");
    let spec_path = spec.display().to_string();
    let token_file = write_token(&dir, "token", TOKEN);

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &["pool", "expand", "--spec", &spec_path, "--preflight"],
          &token_file,
        )
      },
      200,
      r#"{"ok":true}"#,
    )
    .await?;
    outcome.result.expect("preflight succeeds");
    assert!(outcome.output.contains("pool expand preflight"));
    assert!(!outcome.output.contains(TOKEN));
    let request = outcome.request.expect("captured preflight request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/obj/pool/expand/preflight");
    assert_eq!(request.body, spec_body);

    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &["pool", "weight", "--pool-id", "3", "--weight", "7"],
          &token_file,
        )
      },
      200,
      r#"{"ok":true,"generation":9}"#,
    )
    .await?;
    outcome.result.expect("weight succeeds");
    assert!(outcome.output.contains('9'), "{}", outcome.output);
    let request = outcome.request.expect("captured weight request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/obj/pool/weight");
    assert!(request.body.contains("\"pool_id\":3"), "{}", request.body);
    assert!(request.body.contains("\"weight\":7"), "{}", request.body);
    Ok(())
  }

  #[hio::test]
  async fn pool_status_reads_object_pool_metrics() -> io::Result<()> {
    let dir = temp_dir("poolstatus");
    let token_file = write_token(&dir, "token", TOKEN);
    let metrics = "# TYPE anydb_obj_pool_live_obj_cnt gauge\nanydb_obj_pool_live_obj_cnt 12\nanydb_obj_pool_stored_bytes 4096\n";
    let outcome = run_with_mock(
      |port| base_args(port, &["pool", "status"], &token_file),
      200,
      metrics,
    )
    .await?;
    outcome.result.expect("pool status succeeds");
    assert!(outcome.output.contains("anydb_obj_pool_live_obj_cnt"));
    assert!(outcome.output.contains("4096"));
    let request = outcome.request.expect("captured status request");
    assert_eq!(request.method, "GET");
    assert_eq!(request.path, "/metrics");
    Ok(())
  }

  #[hio::test]
  async fn witness_status_renders_live_state() -> io::Result<()> {
    let dir = temp_dir("witness");
    let token_file = write_token(&dir, "token", TOKEN);
    let reply = r#"{"self_id":1,"local_addr":"127.0.0.1:19000","local_addr_li":["127.0.0.1:19000","127.0.0.1:19001"],"member_li":[1,2],"comm_peer_li":[1,2,3],"fenced":false,"committed_slot":42,"term":5,"member_epoch":3}"#;
    let outcome = run_with_mock(
      |port| base_args(port, &["witness", "status"], &token_file),
      200,
      reply,
    )
    .await?;
    outcome.result.expect("witness status succeeds");
    assert!(
      outcome.output.contains("127.0.0.1:19000,127.0.0.1:19001"),
      "{}",
      outcome.output
    );
    assert!(outcome.output.contains("1,2,3"), "{}", outcome.output);
    assert!(outcome.output.contains("42"), "{}", outcome.output);
    assert!(outcome.output.contains("term"), "{}", outcome.output);
    assert!(
      outcome.output.contains("member_epoch"),
      "{}",
      outcome.output
    );
    assert!(!outcome.output.contains(TOKEN));
    let request = outcome.request.expect("captured witness request");
    assert_eq!(request.method, "GET");
    assert_eq!(request.path, "/api/v1/witness/status");
    assert!(request.body.is_empty());
    Ok(())
  }

  #[hio::test]
  async fn auth_failures_return_safe_errors_without_token_echo() -> io::Result<()> {
    let dir = temp_dir("auth");
    let token_file = write_token(&dir, "token", TOKEN);
    let outcome = run_with_mock(
      |port| {
        base_args(
          port,
          &["pool", "weight", "--pool-id", "3", "--weight", "7"],
          &token_file,
        )
      },
      401,
      r#"{"ok":false,"error":"unauthorized"}"#,
    )
    .await?;
    let error = outcome.result.expect_err("401 must fail");
    let text = error.to_string();
    assert!(text.contains("unauthorized"), "{text}");
    assert!(!text.contains(TOKEN), "{text}");
    assert!(!outcome.output.contains(TOKEN), "{}", outcome.output);

    let echoed = format!(r#"{{"ok":false,"error":"rejected token {TOKEN}"}}"#);
    let outcome = run_with_mock(
      |port| base_args(port, &["witness", "status"], &token_file),
      403,
      &echoed,
    )
    .await?;
    let error = outcome.result.expect_err("403 must fail");
    let text = error.to_string();
    assert!(text.contains("forbidden"), "{text}");
    assert!(!text.contains(TOKEN), "{text}");
    assert!(text.contains("[redacted]"), "{text}");
    Ok(())
  }

  #[hio::test]
  async fn cli_exits_nonzero_when_token_is_missing() -> io::Result<()> {
    let dir = temp_dir("notoken");
    let request = dir.join("request.json");
    fs::write(&request, r#"{"manifest":{},"chunk_li":[]}"#).expect("write request");
    let request_text = request.display().to_string();
    let raw_arg_li = [
      String::from("--host"),
      String::from("127.0.0.1"),
      String::from("worker"),
      String::from("deploy"),
      String::from("--request"),
      request_text,
      String::from("--admin-addr"),
      String::from("127.0.0.1:1"),
    ];
    let arg_li: Vec<PathView<'_>> = raw_arg_li
      .iter()
      .map(|arg| PathView::new(arg.as_bytes()))
      .collect();
    let env_li = [(PathView::new(b"ANYDB_API_TOKEN"), PathView::new(b""))];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Null);
    let child = hio::current_driver()
      .proc_spawn(
        PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb"))),
        &opt,
        &[],
      )
      .expect("spawn anydb");
    let exit = wait_proc_exit(child.pid).await.expect("wait anydb");
    assert!(
      matches!(exit, ProcExitStatus::Exited(1)),
      "missing token must exit with status 1, got {exit:?}"
    );
    Ok(())
  }
}
