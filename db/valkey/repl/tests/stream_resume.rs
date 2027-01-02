//! Incremental stream resume, resync fallback, transaction ACK gating and replay guards.

use core::{future::Future, mem, str::from_utf8};
use std::{cell::RefCell, error::Error as StdError, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  Error, RdbVersion, ReplPos, ReplicaAction, ReplicaApply, ReplicaCfg, ReplicaClient, ReplicaState,
  ReplicaWrite, Result as ReplResult, SnapshotEntry, SnapshotValue, encode_snapshot,
  replica_connect, replicaof_run,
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
const NEW_REPL_ID: [u8; 40] = [b'b'; 40];
const BASE_OFFSET: u64 = 512;
const MASTER_OFFSET: u64 = 900;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn snapshot_rdb() -> TestResult<Vec<u8>> {
  Ok(encode_snapshot(
    &[SnapshotEntry {
      db_id: 0,
      key: b"user:1".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"value".to_vec()),
    }],
    RdbVersion::V11,
    1,
    0,
  )?)
}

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

fn only_send(action_li: &[ReplicaAction]) -> Vec<u8> {
  match action_li {
    [ReplicaAction::Send(bytes)] => bytes.clone(),
    other => panic!("expected one send action, got {other:?}"),
  }
}

fn drive_handshake(client: &mut ReplicaClient) -> TestResult<Vec<u8>> {
  let listen = only_send(&client.feed(b"+PONG\r\n")?);
  assert!(listen.windows(8).any(|window| window == b"REPLCONF"));
  let eof = only_send(&client.feed(b"+OK\r\n")?);
  assert!(eof.windows(3).any(|window| window == b"eof"));
  let psync2 = only_send(&client.feed(b"+OK\r\n")?);
  assert!(psync2.windows(6).any(|window| window == b"psync2"));
  Ok(only_send(&client.feed(b"+OK\r\n")?))
}

fn resume_client(checkpoint: ReplPos) -> TestResult<ReplicaClient> {
  let mut cfg = ReplicaCfg::new("127.0.0.1", 6380, 7000).with_checkpoint(checkpoint);
  cfg.ack_interval_bytes = u64::MAX;
  let mut client = ReplicaClient::new(cfg)?;
  let ping = client.start()?;
  assert_eq!(ping, command(&[b"PING"])?);
  let next = checkpoint.offset + 1;
  let next_text = next.to_string();
  let psync = drive_handshake(&mut client)?;
  assert_eq!(
    psync,
    command(&[b"PSYNC", &checkpoint.repl_id, next_text.as_bytes()])?
  );
  let actions = client.feed(b"+CONTINUE\r\n")?;
  assert_eq!(actions, vec![ReplicaAction::Continue(None)]);
  assert_eq!(client.state(), ReplicaState::Stream);
  assert_eq!(client.offset(), checkpoint.offset);
  assert_eq!(client.repl_id(), &checkpoint.repl_id);
  Ok(client)
}

#[test]
fn checkpoint_continue_resumes_with_exact_byte_offsets() -> TestResult {
  let checkpoint = ReplPos::new(REPL_ID, BASE_OFFSET);
  let mut cfg = ReplicaCfg::new("127.0.0.1", 6380, 7000).with_checkpoint(checkpoint);
  cfg.ack_interval_bytes = u64::MAX;
  let mut client = ReplicaClient::new(cfg)?;
  client.start()?;
  let next = (BASE_OFFSET + 1).to_string();
  let psync = drive_handshake(&mut client)?;
  assert_eq!(psync, command(&[b"PSYNC", &REPL_ID, next.as_bytes()])?);
  assert_eq!(client.state(), ReplicaState::Psync);
  assert_eq!(client.offset(), BASE_OFFSET);

  let continue_line = b"+CONTINUE\r\n";
  for (idx, byte) in continue_line.iter().enumerate() {
    let actions = client.feed(&[*byte])?;
    if idx + 1 < continue_line.len() {
      assert!(actions.is_empty());
      assert_eq!(client.state(), ReplicaState::Psync);
      assert_eq!(client.offset(), BASE_OFFSET);
    } else {
      assert_eq!(actions, vec![ReplicaAction::Continue(None)]);
    }
  }
  assert_eq!(client.state(), ReplicaState::Stream);
  assert_eq!(client.offset(), BASE_OFFSET);

  let cmd_li = [
    command(&[b"SET", b"k", b"v"])?,
    command(&[b"INCR", b"counter"])?,
  ];
  let expected_name_li: [&[u8]; 2] = [b"SET", b"INCR"];
  let mut offset = BASE_OFFSET;
  for (cmd, expected_name) in cmd_li.iter().zip(expected_name_li) {
    let last = cmd.len() - 1;
    for (idx, byte) in cmd.iter().enumerate() {
      let actions = client.feed(&[*byte])?;
      if idx < last {
        assert!(actions.is_empty());
        assert_eq!(client.offset(), offset);
      } else {
        offset += cmd.len() as u64;
        let [ReplicaAction::Write(write)] = actions.as_slice() else {
          panic!("expected one write, got {actions:?}");
        };
        assert_eq!(write.offset, Some(offset));
        assert_eq!(write.arg_li[0].as_slice(), expected_name);
        assert_eq!(client.offset(), offset);
      }
    }
  }
  let total = cmd_li.iter().map(Vec::len).sum::<usize>();
  assert_eq!(client.offset(), BASE_OFFSET + total as u64);
  Ok(())
}

#[test]
fn changed_repl_id_falls_back_to_full_resync_and_updates_position() -> TestResult {
  let checkpoint = ReplPos::new(REPL_ID, BASE_OFFSET);
  let mut cfg = ReplicaCfg::new("127.0.0.1", 6380, 7000).with_checkpoint(checkpoint);
  cfg.ack_interval_bytes = u64::MAX;
  let mut client = ReplicaClient::new(cfg)?;
  client.start()?;
  let next = (BASE_OFFSET + 1).to_string();
  let psync = drive_handshake(&mut client)?;
  assert_eq!(psync, command(&[b"PSYNC", &REPL_ID, next.as_bytes()])?);

  let header = format!(
    "+FULLRESYNC {} {}\r\n",
    String::from_utf8_lossy(&NEW_REPL_ID),
    MASTER_OFFSET
  );
  let actions = client.feed(header.as_bytes())?;
  assert_eq!(
    actions,
    vec![ReplicaAction::FullResync(ReplPos::new(
      NEW_REPL_ID,
      MASTER_OFFSET
    ))]
  );
  assert_eq!(client.repl_id(), &NEW_REPL_ID);
  assert_eq!(client.offset(), MASTER_OFFSET);
  assert_eq!(client.state(), ReplicaState::Snapshot);

  let rdb = snapshot_rdb()?;
  let write = command(&[b"SET", b"after", b"resync"])?;
  let mut payload = format!("${}\r\n", rdb.len()).into_bytes();
  payload.extend_from_slice(&rdb);
  payload.extend_from_slice(&write);
  let mut action_li = Vec::new();
  for chunk in payload.chunks(3) {
    action_li.extend(client.feed(chunk)?);
  }
  assert!(
    action_li
      .iter()
      .any(|action| matches!(action, ReplicaAction::Snapshot(entry) if entry.key == b"user:1"))
  );
  assert!(action_li.contains(&ReplicaAction::Streaming));
  let expected_offset = MASTER_OFFSET + write.len() as u64;
  let last = action_li.last().ok_or("missing streamed write")?;
  assert!(matches!(
    last,
    ReplicaAction::Write(streamed)
      if streamed.offset == Some(expected_offset)
        && streamed.arg_li[0].as_slice() == b"SET"
  ));
  assert_eq!(client.offset(), expected_offset);
  assert_eq!(client.state(), ReplicaState::Stream);
  assert_eq!(
    ReplPos::new(*client.repl_id(), client.offset()),
    ReplPos::new(NEW_REPL_ID, expected_offset)
  );
  Ok(())
}

struct ReplayGate {
  committed: u64,
  counter: i64,
  duplicates: usize,
}

impl ReplayGate {
  fn apply(&mut self, write: &ReplicaWrite) -> bool {
    let Some(offset) = write.offset else {
      return false;
    };
    if offset <= self.committed {
      self.duplicates += 1;
      return false;
    }
    if write
      .arg_li
      .first()
      .is_some_and(|name| name.eq_ignore_ascii_case(b"INCR"))
    {
      self.counter += 1;
    }
    self.committed = offset;
    true
  }
}

#[test]
fn duplicate_byte_offset_replay_is_rejected_by_the_committed_gate() -> TestResult {
  let checkpoint = ReplPos::new(REPL_ID, BASE_OFFSET);
  let incr = command(&[b"INCR", b"counter"])?;
  let expected_offset = BASE_OFFSET + incr.len() as u64;
  let mut gate = ReplayGate {
    committed: BASE_OFFSET,
    counter: 0,
    duplicates: 0,
  };

  let mut first = resume_client(checkpoint)?;
  let first_actions = first.feed(&incr)?;
  let [ReplicaAction::Write(first_write)] = first_actions.as_slice() else {
    panic!("expected one write, got {first_actions:?}");
  };
  assert_eq!(first_write.offset, Some(expected_offset));
  assert!(gate.apply(first_write));
  assert_eq!(gate.counter, 1);
  assert_eq!(gate.committed, expected_offset);

  // Replaying the same byte range from the same checkpoint emits the very same
  // offset; the durable gate owns duplicate rejection and keeps the counter.
  let mut second = resume_client(checkpoint)?;
  let second_actions = second.feed(&incr)?;
  let [ReplicaAction::Write(second_write)] = second_actions.as_slice() else {
    panic!("expected one write, got {second_actions:?}");
  };
  assert_eq!(second_write.offset, Some(expected_offset));
  assert_eq!(second.offset(), expected_offset);
  assert!(!gate.apply(second_write));
  assert_eq!(gate.counter, 1);
  assert_eq!(gate.committed, expected_offset);
  assert_eq!(gate.duplicates, 1);
  Ok(())
}

struct TxState {
  repl_id: [u8; 40],
  in_multi: bool,
  pending: Vec<Vec<Vec<u8>>>,
  applied: Vec<Vec<Vec<u8>>>,
  checkpoint: ReplPos,
  commits: usize,
  calls: usize,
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
          ReplicaAction::Snapshot(_) | ReplicaAction::Function(_) => {}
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

struct PolicyState {
  repl_id: [u8; 40],
  applied: Vec<Vec<Vec<u8>>>,
  last_committed: Option<ReplPos>,
}

impl PolicyState {
  fn new() -> Self {
    Self {
      repl_id: REPL_ID,
      applied: Vec::new(),
      last_committed: Some(ReplPos::new(REPL_ID, BASE_OFFSET)),
    }
  }
}

struct PolicyApply {
  state: Rc<RefCell<PolicyState>>,
}

impl PolicyApply {
  fn new(state: Rc<RefCell<PolicyState>>) -> Self {
    Self { state }
  }
}

impl ReplicaApply for PolicyApply {
  fn apply(
    &mut self,
    actions: Vec<ReplicaAction>,
    offset: u64,
  ) -> impl Future<Output = ReplResult<Option<u64>>> {
    let result = {
      let mut state = self.state.borrow_mut();
      const ALLOWED: [&[u8]; 6] = [b"SET", b"INCR", b"DEL", b"SELECT", b"MULTI", b"EXEC"];
      let mut committed = false;
      let mut outcome: ReplResult<()> = Ok(());
      for action in actions {
        match action {
          ReplicaAction::Continue(Some(repl_id)) => state.repl_id = repl_id,
          ReplicaAction::Continue(None) | ReplicaAction::Streaming => {}
          ReplicaAction::FullResync(pos) => state.repl_id = pos.repl_id,
          ReplicaAction::Snapshot(_) | ReplicaAction::Function(_) => {}
          ReplicaAction::Send(_) | ReplicaAction::Ack => {}
          ReplicaAction::Write(write) => {
            let Some(name) = write.arg_li.first().cloned() else {
              outcome = Err(Error::Corrupt);
              break;
            };
            if name.eq_ignore_ascii_case(b"REPLICAOF") || name.eq_ignore_ascii_case(b"SLAVEOF") {
              outcome = Err(Error::Link("loop replication command rejected"));
              break;
            }
            if !ALLOWED.iter().any(|item| name.eq_ignore_ascii_case(item)) {
              outcome = Err(Error::Link("unsupported replication command"));
              break;
            }
            state.applied.push(write.arg_li);
            committed = true;
          }
        }
      }
      match outcome {
        Ok(()) if committed => {
          let pos = ReplPos::new(state.repl_id, offset);
          state.last_committed = Some(pos);
          Ok(Some(offset))
        }
        Ok(()) => Ok(None),
        Err(err) => Err(err),
      }
    };
    async move { result }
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

async fn serve_multi_primary(
  listener: TcpListener,
  repl_id: [u8; 40],
  base: u64,
  packet_li: Vec<Vec<u8>>,
  exec_end: u64,
) -> TestResult<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  let psync = read_handshake(&mut stream, &mut pending).await?;
  let next = (base + 1).to_string();
  assert_eq!(
    psync,
    vec![
      b"PSYNC".to_vec(),
      repl_id.to_vec(),
      next.as_bytes().to_vec()
    ]
  );
  write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
  for packet in packet_li {
    write_bytes(&mut stream, packet).await?;
    sleep(Duration::from_millis(50)).await;
  }
  await_ack(&mut stream, &mut pending, exec_end).await?;
  drop(stream);
  Ok(())
}

#[test]
fn multi_exec_split_across_packets_commits_and_acks_only_at_exec() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let multi = command(&[b"MULTI"])?;
    let set = command(&[b"SET", b"tx", b"value"])?;
    let incr = command(&[b"INCR", b"counter"])?;
    let exec = command(&[b"EXEC"])?;
    let tx = [
      multi.as_slice(),
      set.as_slice(),
      incr.as_slice(),
      exec.as_slice(),
    ]
    .concat();
    let second_end = multi.len() + set.len() / 2;
    let third_end = multi.len() + set.len() + incr.len();
    let packet_li = vec![
      tx[..3].to_vec(),
      tx[3..second_end].to_vec(),
      tx[second_end..third_end].to_vec(),
      tx[third_end..].to_vec(),
    ];
    let exec_end = BASE_OFFSET + tx.len() as u64;
    let server = hio::spawn_local(serve_multi_primary(
      listener,
      REPL_ID,
      BASE_OFFSET,
      packet_li,
      exec_end,
    ));
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000)
      .with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET));
    cfg.ack_interval_bytes = 1;
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(TxState::new()));
    let result = replicaof_run(cfg, stream, TxApply::new(Rc::clone(&state)), &token).await;
    assert!(result.is_err(), "closing the primary ends the link");
    server.await??;
    let state = state.borrow();
    assert!(
      state.calls >= 4,
      "transaction must arrive across separate reads"
    );
    assert!(!state.in_multi);
    assert!(state.pending.is_empty());
    assert_eq!(state.commits, 1);
    assert_eq!(state.applied.len(), 2);
    assert!(state.applied[0][0].as_slice() == b"SET");
    assert!(state.applied[1][0].as_slice() == b"INCR");
    assert_eq!(state.checkpoint, ReplPos::new(REPL_ID, exec_end));
    Ok(())
  })
}

async fn serve_bad_primary(
  listener: TcpListener,
  repl_id: [u8; 40],
  base: u64,
  good: Vec<u8>,
  bad: Vec<u8>,
  good_end: u64,
) -> TestResult<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  let psync = read_handshake(&mut stream, &mut pending).await?;
  let next = (base + 1).to_string();
  assert_eq!(
    psync,
    vec![
      b"PSYNC".to_vec(),
      repl_id.to_vec(),
      next.as_bytes().to_vec()
    ]
  );
  write_bytes(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
  write_bytes(&mut stream, good).await?;
  await_ack(&mut stream, &mut pending, good_end).await?;
  write_bytes(&mut stream, bad).await?;
  let (result, _buf) = match select(stream.read(vec![0_u8; 64]), sleep(IO_TIMEOUT)).await {
    Either::Left((result, _buf)) => (result, _buf),
    Either::Right(()) => return Err("timed out waiting for rejected link to close".into()),
  };
  let cnt = result?;
  assert_eq!(cnt, 0, "rejected command must not be acknowledged");
  drop(stream);
  Ok(())
}

fn run_rejected_command(bad: Vec<u8>) -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let good = command(&[b"SET", b"k", b"v"])?;
    let good_end = BASE_OFFSET + good.len() as u64;
    let server = hio::spawn_local(serve_bad_primary(
      listener,
      REPL_ID,
      BASE_OFFSET,
      good,
      bad,
      good_end,
    ));
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 7000)
      .with_checkpoint(ReplPos::new(REPL_ID, BASE_OFFSET));
    cfg.ack_interval_bytes = 1;
    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(PolicyState::new()));
    let result = replicaof_run(cfg, stream, PolicyApply::new(Rc::clone(&state)), &token).await;
    assert!(result.is_err(), "rejected command must close the link");
    server.await??;
    let state = state.borrow();
    assert_eq!(state.applied.len(), 1);
    assert!(state.applied[0][0].as_slice() == b"SET");
    assert_eq!(state.last_committed, Some(ReplPos::new(REPL_ID, good_end)));
    Ok(())
  })
}

#[test]
fn unknown_command_is_rejected_without_ack_past_failure() -> TestResult {
  let bad = command(&[b"BOGUS", b"value"])?;
  run_rejected_command(bad)
}

#[test]
fn loop_replication_command_is_rejected_without_ack_past_failure() -> TestResult {
  let bad = command(&[b"REPLICAOF", b"127.0.0.1", b"6380"])?;
  run_rejected_command(bad)
}
