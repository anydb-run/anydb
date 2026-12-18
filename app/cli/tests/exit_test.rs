//! Regression coverage for the CLI exit path after pooled HTTP requests.
//!
//! The CLI installs a thread-local `hio_req` default client. Returning from
//! `main` must clear that client before thread-local destruction, otherwise
//! the idle connection pool touches TLS after teardown and aborts the process.

use core::{cell::Cell, time::Duration};
use std::{io, net::Ipv4Addr, path::Path, rc::Rc};

use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  tcp::{TcpListener, TcpStream, listen},
  time::timeout,
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

/// Terminator of one HTTP request head.
const HEAD_END: &[u8] = b"\r\n\r\n";
/// Poll interval for listener and idle connection checks.
const POLL: Duration = Duration::from_millis(20);

/// One fake PD reply for the requested path.
fn reply_for(path: &str) -> (&'static str, &'static str) {
  if path.starts_with("/pd/api/v1/version") {
    ("200 OK", r#"{"version":"8.5.0"}"#)
  } else if path.starts_with("/pd/api/v1/regions") {
    ("200 OK", r#"{"count":5}"#)
  } else if path.starts_with("/pd/api/v1/stores") {
    ("200 OK", r#"{"stores":[]}"#)
  } else if path.starts_with("/pd/api/v2/keyspaces") {
    (
      "200 OK",
      r#"{"keyspaces":[{"id":1,"name":"anydb_sys","state":"ENABLED"}]}"#,
    )
  } else {
    ("404 Not Found", "")
  }
}

/// Serves keep-alive PD replies until the child closes or the test stops it.
async fn serve_pd(listener: TcpListener, stop: Rc<Cell<bool>>) -> io::Result<()> {
  let mut task_li = Vec::new();
  while !stop.get() {
    let accepted = timeout(POLL, listener.accept()).await;
    let (stream, _) = match accepted {
      Ok(Ok(pair)) => pair,
      Ok(Err(error)) => return Err(error.into()),
      Err(_) => continue,
    };
    task_li.push(hio::spawn_local(serve_conn(stream, Rc::clone(&stop))));
  }
  for task in task_li {
    task.await.expect("join fake PD connection")?;
  }
  Ok(())
}

/// Answers keep-alive requests on one connection until EOF or shutdown.
async fn serve_conn(mut stream: TcpStream, stop: Rc<Cell<bool>>) -> io::Result<()> {
  let mut acc = Vec::new();
  loop {
    if let Some(pos) = acc
      .windows(HEAD_END.len())
      .position(|window| window == HEAD_END)
    {
      let head = String::from_utf8_lossy(&acc[..pos]).into_owned();
      acc.drain(..pos + HEAD_END.len());
      let path = head.split(' ').nth(1).unwrap_or_default();
      let (status, body) = reply_for(path);
      let raw_head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n",
        body.len()
      );
      let mut raw = raw_head.into_bytes();
      raw.extend_from_slice(body.as_bytes());
      let (written, _) = stream.write_all(raw).await;
      written?;
      continue;
    }
    let read_fut = timeout(POLL, stream.read(vec![0_u8; 1024])).await;
    match read_fut {
      Ok((Ok(0), _)) => return Ok(()),
      Ok((Ok(read), buf)) => acc.extend_from_slice(&buf[..read]),
      Ok((Err(error), _)) => return Err(error.into()),
      Err(_) if stop.get() => return Ok(()),
      Err(_) => {}
    }
  }
}

/// The child must exit with status 1 rather than a TLS teardown signal.
#[hio::test]
async fn doctor_exits_cleanly_after_pooled_http() -> io::Result<()> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let port = listener.local_addr()?.port();
  let stop = Rc::new(Cell::new(false));
  let server = hio::spawn_local(serve_pd(listener, Rc::clone(&stop)));

  let pd_arg = format!("http://127.0.0.1:{port}");
  let raw_arg_li = [
    "--pd",
    &pd_arg,
    "--host",
    "127.0.0.1",
    "--port",
    "1",
    "--sslmode",
    "disable",
    "doctor",
  ];
  let arg_li: Vec<PathView<'_>> = raw_arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = hio::current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb"))),
      &opt,
      &[],
    )
    .expect("spawn anydb doctor");
  let exit = wait_proc_exit(child.pid).await.expect("wait anydb doctor");
  stop.set(true);
  server.await.expect("join fake PD")?;

  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "doctor must exit with status 1, got {exit:?}"
  );
  Ok(())
}
