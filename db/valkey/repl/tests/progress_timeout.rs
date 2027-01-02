//! Progress timeout, heartbeat survival and scheduled ACK behaviour of one replica link.

use core::{future::Future, mem, str::from_utf8};
use std::{
  cell::RefCell,
  error::Error as StdError,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  Error, RdbVersion, ReplPos, ReplicaAction, ReplicaApply, ReplicaCfg, Result as ReplResult,
  SnapshotEntry, SnapshotValue, encode_snapshot, replica_connect, replicaof_run,
};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  select,
  tcp::{TcpListener, TcpStream, listen},
  time::sleep,
};
use hio_sync::AbortSource;

const REPL_ID: [u8; 40] = [b'a'; 40];
const BASE_OFFSET: u64 = 512;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn command(arg_li: &[&[u8]]) -> TestResult<Vec<u8>> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  Ok(encode_vec(
    &RespFrame::Array(Some(element_li)),
    RespVersion::Resp2,
  )?)
}

struct TxState {
  repl_id: [u8; 40],
  in_multi: bool,
  pending: Vec<Vec<Vec<u8>>>,
  applied: Vec<Vec<Vec<u8>>>,
  checkpoint: ReplPos,
  commits: usize,
  calls: usize,
  snapshots: usize,
}

impl TxState {
  fn new() -> Self {
    Self {
      repl_id: REPL_ID,
      in_multi: false,
      pending: Vec::new(),
      applied: Vec::new(),
      checkpoint: ReplPos::new(REPL_ID, BASE_OFFSET),
      commits: 0,
      calls: 0,
      snapshots: 0,
    }
  }
}

struct TxApply {
  state: Rc<RefCell<TxState>>,
}

impl TxApply {
  fn new(state: Rc<RefCell<TxState>>) -> Self {
    Self { state }
  }
}

impl ReplicaApply for TxApply {
  fn apply(
    &mut self,
    actions: Vec<ReplicaAction>,
    offset: u64,
  ) -> impl Future<Output = ReplResult<Option<u64>>> {
    let result = {
      let mut state = self.state.borrow_mut();
      state.calls = state.calls.saturating_add(1);
      let mut committed = false;
      let mut outcome: ReplResult<()> = Ok(());
      for action in actions {
        match action {
          ReplicaAction::Continue(Some(repl_id)) => state.repl_id = repl_id,
          ReplicaAction::Continue(None) | ReplicaAction::Streaming => {}
          ReplicaAction::FullResync(pos) => {
            state.repl_id = pos.repl_id;
            state.checkpoint = pos;
          }
          ReplicaAction::Snapshot(_) => state.snapshots = state.snapshots.saturating_add(1),
          ReplicaAction::Send(_) | ReplicaAction::Ack => {}
          ReplicaAction::Write(write) => {
            let Some(name) = write.arg_li.first().cloned() else {
              outcome = Err(Error::Corrupt);
              break;
            };
            if name.eq_ignore_ascii_case(b"MULTI") {
              if state.in_multi || write.arg_li.len() != 1 {
                outcome = Err(Error::Corrupt);
                break;
              }
              state.in_multi = true;
            } else if name.eq_ignore_ascii_case(b"EXEC") {
              if !state.in_multi || write.arg_li.len() != 1 {
                outcome = Err(Error::Corrupt);
                break;
              }
              state.in_multi = false;
              let pending = mem::take(&mut state.pending);
              state.applied.extend(pending);
              committed = true;
            } else if state.in_multi {
              state.pending.push(write.arg_li);
            } else {
              state.applied.push(write.arg_li);
              committed = true;
            }
          }
        }
      }
      match outcome {
        Ok(()) if committed => {
          state.checkpoint = ReplPos::new(state.repl_id, offset);
          state.commits = state.commits.saturating_add(1);
          Ok(Some(offset))
        }
        Ok(()) => Ok(None),
        Err(err) => Err(err),
      }
    };
    async move { result }
  }

  fn ack_offset(&self) -> Option<u64> {
    Some(self.state.borrow().checkpoint.offset)
  }
}

fn frame_args(frame: &RespFrame<'_>) -> TestResult<Vec<Vec<u8>>> {
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err("expected a RESP array command".into());
  };
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
      _ => return Err("unexpected RESP command argument".into()),
    }
  }
  Ok(arg_li)
}

async fn write_bytes(stream: &mut TcpStream, bytes: Vec<u8>) -> TestResult<()> {
  let (result, _buf) = stream.write_all(bytes).await;
  result?;
  stream.flush().await?;
  Ok(())
}

async fn read_command_inner(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
) -> TestResult<Vec<Vec<u8>>> {
  loop {
    let parsed = {
      let mut decoder = RespDecoder::new(pending.as_slice());
      match decoder.next_frame() {
        Ok(Some(frame)) => {
          let used = decoder.position();
          Some((used, frame_args(&frame)?))
        }
        Ok(None) | Err(ProtoError::Incomplete) => None,
        Err(err) => return Err(err.into()),
      }
    };
    if let Some((used, cmd)) = parsed {
      pending.drain(..used);
      return Ok(cmd);
    }
    let (result, buf) = stream.read(vec![0_u8; 4096]).await;
    let cnt = result?;
    if cnt == 0 {
      return Err("upstream closed before sending a command".into());
    }
    pending.extend_from_slice(&buf[..cnt]);
  }
}

async fn read_command(stream: &mut TcpStream, pending: &mut Vec<u8>) -> TestResult<Vec<Vec<u8>>> {
  match select(read_command_inner(stream, pending), sleep(IO_TIMEOUT)).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("timed out waiting for an upstream command".into()),
  }
}

async fn read_command_within(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
  limit: Duration,
) -> TestResult<Vec<Vec<u8>>> {
  match select(read_command_inner(stream, pending), sleep(limit)).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("timed out waiting for an immediate replica ACK".into()),
  }
}

async fn read_handshake(stream: &mut TcpStream, pending: &mut Vec<u8>) -> TestResult<Vec<Vec<u8>>> {
  let ping = read_command(stream, pending).await?;
  assert!(
    ping
      .first()
      .is_some_and(|name| name.eq_ignore_ascii_case(b"PING"))
  );
  write_bytes(stream, b"+PONG\r\n".to_vec()).await?;
  for _ in 0..3 {
    let replconf = read_command(stream, pending).await?;
    assert!(
      replconf
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"REPLCONF"))
    );
    write_bytes(stream, b"+OK\r\n".to_vec()).await?;
  }
  read_command(stream, pending).await
}

async fn await_ack(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
  expected_offset: u64,
) -> TestResult<()> {
  let ack = read_command(stream, pending).await?;
  assert!(ack.len() >= 3, "expected REPLCONF ACK <offset>");
  assert!(ack[0].eq_ignore_ascii_case(b"REPLCONF"));
  assert!(ack[1].eq_ignore_ascii_case(b"ACK"));
  let offset = from_utf8(&ack[2])?
    .parse::<u64>()
    .map_err(|_| "invalid ACK offset")?;
  assert_eq!(offset, expected_offset, "unexpected ACK offset");
  assert!(pending.is_empty(), "unexpected extra replica frame");
  Ok(())
}

async fn wait_for_peer_close(stream: &mut TcpStream) -> TestResult<()> {
  let deadline = Instant::now() + IO_TIMEOUT;
  let mut skip = Vec::new();
  loop {
    let remain = deadline.saturating_duration_since(Instant::now());
    if remain.is_zero() {
      return Err("timed out waiting for the replica to close".into());
    }
    match select(stream.read(vec![0_u8; 256]), sleep(remain)).await {
      Either::Left((result, buf)) => {
        let cnt = result?;
        if cnt == 0 {
          return Ok(());
        }
        skip.extend_from_slice(&buf[..cnt]);
      }
      Either::Right(()) => return Err("timed out waiting for the replica to close".into()),
    }
  }
}

#[derive(Clone, Copy)]
enum StallPhase {
  Handshake,
  Snapshot,
  Stream,
}

async fn serve_stalled_primary(
  listener: TcpListener,
  phase: StallPhase,
  write: Vec<u8>,
) -> TestResult<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  if matches!(phase, StallPhase::Handshake) {
    read_command(&mut stream, &mut pending).await?;
  } else {
    let _psync = read_handshake(&mut stream, &mut pending).await?;
    match phase {
      StallPhase::Snapshot => {
        let header = format!(
          "+FULLRESYNC {} {}\r\n$1000\r\n",
          String::from_utf8_lossy(&REPL_ID),
          BASE_OFFSET
        );
        write_bytes(&mut stream, header.into_bytes()).await?;
      }
      StallPhase::Stream => {
        write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
        write_bytes(&mut stream, write).await?;
      }
      StallPhase::Handshake => {}
    }
  }
  wait_for_peer_close(&mut stream).await?;
  Ok(())
}

#[test]
fn stalled_handshake_snapshot_and_stream_links_time_out() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let timeout = Duration::from_millis(150);
    for phase in [
      StallPhase::Handshake,
      StallPhase::Snapshot,
      StallPhase::Stream,
    ] {
      let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
      let addr = listener.local_addr()?;
      let write = command(&[b"SET", b"k", b"v"])?;
      let server = hio::spawn_local(serve_stalled_primary(listener, phase, write));
      let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000).with_progress_timeout(timeout);
      if matches!(phase, StallPhase::Stream) {
        cfg = cfg.with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET));
      }
      let abort = AbortSource::new();
      let token = abort.token();
      let stream = replica_connect(&cfg, &token).await?;
      let state = Rc::new(RefCell::new(TxState::new()));
      let started = Instant::now();
      let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
      let elapsed = started.elapsed();
      let err = result
        .err()
        .ok_or("stalled replica link did not time out")?;
      assert!(
        format!("{err}").contains("made no progress"),
        "unexpected timeout error: {err}"
      );
      assert!(
        elapsed >= timeout && elapsed < timeout + Duration::from_millis(200),
        "timeout took {elapsed:?}"
      );
      server.await??;
    }
    TestResult::Ok(())
  })
}

#[test]
fn periodic_heartbeats_keep_the_link_alive_across_three_timeout_periods() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let timeout = Duration::from_millis(200);
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let write = command(&[b"SET", b"k", b"v"])?;
    let write_end = BASE_OFFSET + write.len() as u64;
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let _psync = read_handshake(&mut stream, &mut pending).await?;
      write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      for _ in 0..14 {
        sleep(Duration::from_millis(50)).await;
        write_bytes(&mut stream, b"\n".to_vec()).await?;
      }
      write_bytes(&mut stream, write).await?;
      await_ack(&mut stream, &mut pending, write_end).await?;
      drop(stream);
      TestResult::Ok(())
    });
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000)
      .with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET))
      .with_progress_timeout(timeout);
    cfg.ack_interval_bytes = 1;
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(TxState::new()));
    let started = Instant::now();
    let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
    let elapsed = started.elapsed();
    let err = result.err().ok_or("primary close did not end the link")?;
    assert!(
      format!("{err}").contains("closed by the primary"),
      "heartbeats must not expire the link: {err}"
    );
    assert!(
      elapsed > timeout * 3 && elapsed < timeout * 6,
      "link did not survive three timeout periods: {elapsed:?}"
    );
    server.await??;
    let state = state.borrow();
    assert_eq!(state.applied.len(), 1);
    assert_eq!(state.checkpoint.offset, write_end);
    TestResult::Ok(())
  })
}

#[test]
fn scheduled_ack_never_crosses_a_pending_transaction() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let ack_interval = Duration::from_millis(150);
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let multi = command(&[b"MULTI"])?;
    let set = command(&[b"SET", b"tx", b"value"])?;
    let exec = command(&[b"EXEC"])?;
    let pending = [multi.as_slice(), set.as_slice()].concat();
    let exec_end = BASE_OFFSET + (pending.len() + exec.len()) as u64;
    let state = Rc::new(RefCell::new(TxState::new()));
    let server_state = Rc::clone(&state);
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending_buf = Vec::new();
      let _psync = read_handshake(&mut stream, &mut pending_buf).await?;
      write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      let idle_ack = read_command(&mut stream, &mut pending_buf).await?;
      assert!(idle_ack[0].eq_ignore_ascii_case(b"REPLCONF"));
      assert!(idle_ack[1].eq_ignore_ascii_case(b"ACK"));
      assert_eq!(from_utf8(&idle_ack[2])?.parse::<u64>()?, BASE_OFFSET);
      write_bytes(&mut stream, pending).await?;
      let mut pending_applied = false;
      for _ in 0..1000 {
        let applied = {
          let state = server_state.borrow();
          state.in_multi && state.pending.len() == 1
        };
        if applied {
          pending_applied = true;
          break;
        }
        sleep(Duration::from_millis(1)).await;
      }
      assert!(pending_applied, "pending transaction was not applied");
      let idle_calls = server_state.borrow().calls;
      let stale_ack = read_command(&mut stream, &mut pending_buf).await?;
      assert!(stale_ack[0].eq_ignore_ascii_case(b"REPLCONF"));
      assert!(stale_ack[1].eq_ignore_ascii_case(b"ACK"));
      let offset = from_utf8(&stale_ack[2])?.parse::<u64>()?;
      assert_eq!(
        offset, BASE_OFFSET,
        "acknowledgement crossed a pending transaction"
      );
      assert_eq!(
        server_state.borrow().calls,
        idle_calls,
        "scheduled acknowledgement invoked apply"
      );
      write_bytes(&mut stream, exec).await?;
      // The stale scheduled ACK must not clear the pending request, so the
      // committed EXEC offset is acknowledged before the next timer tick.
      let ack = read_command_within(&mut stream, &mut pending_buf, ack_interval * 2 / 3).await?;
      assert!(ack[0].eq_ignore_ascii_case(b"REPLCONF"));
      assert!(ack[1].eq_ignore_ascii_case(b"ACK"));
      assert_eq!(from_utf8(&ack[2])?.parse::<u64>()?, exec_end);
      drop(stream);
      TestResult::Ok(())
    });
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000)
      .with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET))
      .with_progress_timeout(Duration::from_secs(2))
      .with_ack_interval(ack_interval);
    cfg.ack_interval_bytes = u64::MAX;
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
    assert!(result.is_err(), "closing the primary ends the link");
    server.await??;
    let state = state.borrow();
    assert_eq!(state.commits, 1);
    assert_eq!(state.checkpoint.offset, exec_end);
    TestResult::Ok(())
  })
}

#[test]
fn endless_heartbeats_without_progress_hit_progress_ceiling() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let timeout = Duration::from_millis(80);
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let _psync = read_handshake(&mut stream, &mut pending).await?;
      write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      for _ in 0..30 {
        sleep(Duration::from_millis(25)).await;
        if stream.write_all(b"\n".to_vec()).await.0.is_err() {
          break;
        }
      }
      TestResult::Ok(())
    });
    let cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000)
      .with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET))
      .with_progress_timeout(timeout);
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(TxState::new()));
    let started = Instant::now();
    let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
    let elapsed = started.elapsed();
    let err = result.err().ok_or("expected progress ceiling timeout")?;
    assert!(
      format!("{err}").contains("made no progress"),
      "expected progress timeout, got {err}"
    );
    assert!(
      elapsed >= timeout * 4 && elapsed < timeout * 8,
      "ceiling elapsed={elapsed:?}"
    );
    drop(server.await);
    TestResult::Ok(())
  })
}

#[test]
fn diskless_multi_chunk_entry_refreshes_progress_deadline() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let timeout = Duration::from_millis(80);
    let marker = [b'f'; 40];
    let big_entry = SnapshotEntry {
      db_id: 0,
      key: b"big_diskless".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(vec![b'x'; 64 * 1024]),
    };
    let rdb = encode_snapshot(&[big_entry], RdbVersion::V11, 6, 1)?;
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let rdb_clone = rdb.clone();
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let _psync = read_handshake(&mut stream, &mut pending).await?;
      let mut hdr = format!(
        "+FULLRESYNC {} 0\r\n$EOF:",
        String::from_utf8_lossy(&REPL_ID)
      )
      .into_bytes();
      hdr.extend_from_slice(&marker);
      hdr.extend_from_slice(b"\r\n");
      write_bytes(&mut stream, hdr).await?;
      // Stream one large RDB entry over 20 slow chunks (600ms > 5 * 80ms ceiling)
      // so `Payload::Diskless` must treat fed RDB bytes as real progress.
      let step = rdb_clone.len().div_ceil(20);
      for chunk in rdb_clone.chunks(step) {
        sleep(Duration::from_millis(30)).await;
        write_bytes(&mut stream, chunk.to_vec()).await?;
      }
      write_bytes(&mut stream, marker.to_vec()).await?;
      sleep(Duration::from_millis(20)).await;
      drop(stream);
      TestResult::Ok(())
    });
    let cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000).with_progress_timeout(timeout);
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(TxState::new()));
    let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
    assert!(result.is_err(), "closing the primary ends the link");
    let err = result.unwrap_err();
    assert!(
      format!("{err}").contains("closed by the primary"),
      "unexpected error instead of clean stream completion: {err}"
    );
    assert_eq!(state.borrow().snapshots, 1);
    server.await??;
    TestResult::Ok(())
  })
}
