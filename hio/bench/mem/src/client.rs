//! Isolated client workload and child-process orchestrator for `hio_bench_mem`.

use std::{
  io::{BufReader, Write, stdin, stdout},
  path::Path,
  process::{Child, Command, Stdio},
};

use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::TcpStream as TokioStream,
  runtime::Builder,
  task::{LocalSet, spawn_local as tokio_spawn},
};

use crate::proto::{
  CONNECT_BATCH, ECHO_LEN, WAKE_STEP, fill_payload, fnv1a64, parse_ports, read_line_trimmed,
};

pub(crate) fn run_client(ports_raw: &str, conn_cnt: usize) {
  let addr_li = parse_ports(ports_raw).expect("valid server ports");
  let rt = Builder::new_current_thread()
    .enable_io()
    .build()
    .expect("client tokio runtime");
  let local = LocalSet::new();
  rt.block_on(local.run_until(async move {
    let mut stream_li = Vec::with_capacity(conn_cnt);
    let mut parity = 0u64;
    let mut next_idx = 0usize;
    while next_idx < conn_cnt {
      let end = (next_idx + CONNECT_BATCH).min(conn_cnt);
      let mut handle_li = Vec::with_capacity(end - next_idx);
      for idx in next_idx..end {
        let addr = addr_li[idx % addr_li.len()];
        handle_li.push(tokio_spawn(async move {
          let mut stream = TokioStream::connect(addr).await.expect("client connect");
          let payload = fill_payload(idx, 1);
          stream.write_all(&payload).await.expect("client write t1");
          let mut reply = [0u8; ECHO_LEN];
          stream.read_exact(&mut reply).await.expect("client read t1");
          assert_eq!(reply, payload, "t1 echo mismatch on conn {idx}");
          (stream, fnv1a64(&payload))
        }));
      }
      for handle in handle_li {
        let (stream, h) = handle.await.expect("client batch join");
        parity ^= h;
        stream_li.push(stream);
      }
      next_idx = end;
    }

    println!("DONE_T1");
    let _ = stdout().flush();

    let mut stdin_reader = BufReader::new(stdin().lock());
    let cmd = read_line_trimmed(&mut stdin_reader, "GO_T3");
    assert_eq!(cmd, "GO_T3");

    let mut wake_li = Vec::new();
    for (idx, stream) in stream_li.iter_mut().enumerate() {
      if idx % WAKE_STEP == 0 {
        wake_li.push((idx, stream));
      }
    }
    for (idx, stream) in wake_li {
      let payload = fill_payload(idx, 3);
      stream.write_all(&payload).await.expect("client write t3");
      let mut reply = [0u8; ECHO_LEN];
      stream.read_exact(&mut reply).await.expect("client read t3");
      assert_eq!(reply, payload, "t3 echo mismatch on conn {idx}");
      parity ^= fnv1a64(&payload);
    }

    drop(stream_li);
    println!("DONE_T4 parity={parity:#018x}");
    let _ = stdout().flush();
  }));
}

#[derive(Default)]
pub(crate) struct BenchRow {
  pub(crate) rt: String,
  pub(crate) conn: usize,
  pub(crate) idle_heap_kb: f64,
  pub(crate) peak_heap_kb: f64,
  pub(crate) idle_rss_kb: f64,
  pub(crate) per_conn_heap_b: u64,
  pub(crate) per_conn_rss_b: u64,
  pub(crate) reclaim_pct: u64,
  pub(crate) parity: String,
}

fn kv_u64(line: &str, key: &str) -> u64 {
  let prefix = format!("{key}=");
  line
    .split_whitespace()
    .find_map(|tok| tok.strip_prefix(&prefix))
    .and_then(|val| val.parse::<u64>().ok())
    .unwrap_or_else(|| panic!("missing {key} in {line}"))
}

fn kv_str(line: &str, key: &str) -> String {
  let prefix = format!("{key}=");
  line
    .split_whitespace()
    .find_map(|tok| tok.strip_prefix(&prefix))
    .unwrap_or_else(|| panic!("missing {key} in {line}"))
    .to_owned()
}

/// Owns both bench children so no exit path can leave one running.
pub(crate) struct Pair {
  pub(crate) srv: Child,
  pub(crate) cli: Option<Child>,
}

impl Pair {
  /// Terminates and reaps whichever children are still alive.
  pub(crate) fn reap(&mut self) {
    reap_child(&mut self.srv);
    if let Some(cli) = self.cli.as_mut() {
      reap_child(cli);
    }
  }

  /// Borrows the client, which exists only once it has been spawned.
  pub(crate) fn cli(&mut self) -> &mut Child {
    self.cli.as_mut().expect("client spawned")
  }
}

impl Drop for Pair {
  fn drop(&mut self) {
    self.reap();
  }
}

/// Kills and reaps a child that is still alive; an exited child only needs reaping.
pub(crate) fn reap_child(child: &mut Child) {
  match child.try_wait() {
    // `try_wait` already reaped the zombie and cached its status.
    Ok(Some(_)) => {}
    Ok(None) => {
      if let Err(err) = child.kill() {
        eprintln!("failed killing bench child: {err}");
      }
      if let Err(err) = child.wait() {
        eprintln!("failed reaping bench child: {err}");
      }
    }
    Err(err) => eprintln!("failed polling bench child: {err}"),
  }
}

#[expect(
  clippy::disallowed_methods,
  reason = "orchestrator spawns isolated server and client subprocesses"
)]
pub(crate) fn spawn_child(
  exe: &Path,
  arg_li: &[&str],
  env_li: &[(&str, &str)],
  stdin: Stdio,
  stdout: Stdio,
) -> Child {
  Command::new(exe)
    .args(arg_li)
    .envs(env_li.iter().copied())
    .stdin(stdin)
    .stdout(stdout)
    .spawn()
    .unwrap_or_else(|err| panic!("spawn {arg_li:?}: {err}"))
}

pub(crate) fn run_pair(exe: &Path, rt_name: &str, conn_cnt: usize, port_cnt: usize) -> BenchRow {
  let conn_raw = conn_cnt.to_string();
  let srv = spawn_child(
    exe,
    &[
      "--role",
      "server",
      "--rt",
      rt_name,
      "--conn",
      &conn_raw,
      "--port-cnt",
      &port_cnt.to_string(),
    ],
    &[],
    Stdio::inherit(),
    Stdio::piped(),
  );
  // Take ownership before the handshake so an early server exit is still reaped.
  let mut pair = Pair { srv, cli: None };
  let mut srv_out = BufReader::new(pair.srv.stdout.take().expect("server stdout"));
  let ready_line = read_line_trimmed(&mut srv_out, "server READY");
  let ports = ready_line
    .strip_prefix("READY ")
    .expect("READY prefix")
    .trim();

  pair.cli = Some(spawn_child(
    exe,
    &["--role", "client", "--ports", ports, "--conn", &conn_raw],
    &[],
    Stdio::piped(),
    Stdio::piped(),
  ));
  let mut cli_in = pair.cli().stdin.take().expect("client stdin");
  let mut cli_out = BufReader::new(pair.cli().stdout.take().expect("client stdout"));

  let cli_t1 = read_line_trimmed(&mut cli_out, "client DONE_T1");
  assert_eq!(cli_t1, "DONE_T1");
  let srv_t2 = read_line_trimmed(&mut srv_out, "server DONE_T2");
  assert_eq!(srv_t2, "DONE_T2");

  writeln!(cli_in, "GO_T3").expect("send GO_T3");
  let _ = cli_in.flush();

  let cli_t4 = read_line_trimmed(&mut cli_out, "client DONE_T4");
  let cli_parity = kv_str(&cli_t4, "parity");
  let srv_res = read_line_trimmed(&mut srv_out, "server RESULT");
  let srv_parity = kv_str(&srv_res, "parity");
  assert_eq!(
    cli_parity, srv_parity,
    "parity mismatch for {rt_name}: cli={cli_parity} srv={srv_parity}"
  );

  assert!(pair.cli().wait().expect("client wait").success());
  assert!(pair.srv.wait().expect("server wait").success());

  let t0_heap = kv_u64(&srv_res, "t0_heap");
  let t2_heap = kv_u64(&srv_res, "t2_heap");
  let peak_heap = kv_u64(&srv_res, "peak_heap");
  let t0_rss = kv_u64(&srv_res, "t0_rss");
  let t2_rss = kv_u64(&srv_res, "t2_rss");
  BenchRow {
    rt: String::from(rt_name),
    conn: conn_cnt,
    idle_heap_kb: t2_heap.saturating_sub(t0_heap) as f64 / 1024.0,
    peak_heap_kb: peak_heap as f64 / 1024.0,
    idle_rss_kb: t2_rss.saturating_sub(t0_rss) as f64 / 1024.0,
    per_conn_heap_b: kv_u64(&srv_res, "per_conn_heap"),
    per_conn_rss_b: kv_u64(&srv_res, "per_conn_rss"),
    reclaim_pct: kv_u64(&srv_res, "reclaim_pct"),
    parity: srv_parity,
  }
}
