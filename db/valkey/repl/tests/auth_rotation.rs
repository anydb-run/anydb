//! Credential rejection and rotation around the real replica link loop.

use core::{future::Future, str::from_utf8};
use std::{cell::RefCell, error::Error as StdError, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  RdbVersion, ReplPos, ReplicaAction, ReplicaApply, ReplicaAuth, ReplicaCfg, ReplicaClient,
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
const BASE_OFFSET: u64 = 100;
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
        Ok(None) => None,
        Err(ProtoError::Incomplete) => None,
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

struct Applied {
  calls: usize,
  snapshot_keys: Vec<Vec<u8>>,
  writes: Vec<ReplicaWrite>,
  repl_id: [u8; 40],
  pos: Option<ReplPos>,
}

impl Applied {
  fn new() -> Self {
    Self {
      calls: 0,
      snapshot_keys: Vec::new(),
      writes: Vec::new(),
      repl_id: [b'0'; 40],
      pos: None,
    }
  }
}

struct RecordingApply {
  state: Rc<RefCell<Applied>>,
}

impl RecordingApply {
  fn new(state: Rc<RefCell<Applied>>) -> Self {
    Self { state }
  }
}

impl ReplicaApply for RecordingApply {
  fn apply(
    &mut self,
    actions: Vec<ReplicaAction>,
    offset: u64,
  ) -> impl Future<Output = ReplResult<Option<u64>>> {
    let mut applied = self.state.borrow_mut();
    applied.calls = applied.calls.saturating_add(1);
    let mut committed = false;
    for action in actions {
      match action {
        ReplicaAction::FullResync(pos) => applied.repl_id = pos.repl_id,
        ReplicaAction::Continue(Some(repl_id)) => {
          applied.repl_id = repl_id;
          committed = true;
        }
        ReplicaAction::Continue(None) | ReplicaAction::Streaming => committed = true,
        ReplicaAction::Snapshot(entry) => applied.snapshot_keys.push(entry.key),
        ReplicaAction::Write(write) => {
          applied.writes.push(write);
          committed = true;
        }
        ReplicaAction::Send(_) | ReplicaAction::Ack | ReplicaAction::Function(_) => {}
      }
    }
    let ack = if committed {
      applied.pos = Some(ReplPos::new(applied.repl_id, offset));
      Some(offset)
    } else {
      None
    };
    drop(applied);
    let result: ReplResult<Option<u64>> = Ok(ack);
    async move { result }
  }
}

async fn read_authed_handshake(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
  user: &str,
  password: &str,
) -> TestResult<Vec<Vec<u8>>> {
  let ping = read_command(stream, pending).await?;
  assert!(
    ping
      .first()
      .is_some_and(|name| name.eq_ignore_ascii_case(b"PING"))
  );
  write_bytes(stream, b"-NOAUTH Authentication required.\r\n".to_vec()).await?;
  let auth = read_command(stream, pending).await?;
  assert_eq!(auth.len(), 3, "expected user and password AUTH");
  assert!(auth[0].eq_ignore_ascii_case(b"AUTH"));
  assert!(
    auth[1].as_slice() == user.as_bytes(),
    "unexpected AUTH user"
  );
  assert!(
    auth[2].as_slice() == password.as_bytes(),
    "unexpected AUTH password"
  );
  write_bytes(stream, b"+OK\r\n".to_vec()).await?;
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
  let offset_text = from_utf8(&ack[2])?;
  let offset = offset_text
    .parse::<u64>()
    .map_err(|_| "invalid ACK offset")?;
  assert_eq!(offset, expected_offset, "unexpected ACK offset");
  Ok(())
}

async fn serve_rejecting_primary(listener: TcpListener, password: &str) -> TestResult<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  let ping = read_command(&mut stream, &mut pending).await?;
  assert!(
    ping
      .first()
      .is_some_and(|name| name.eq_ignore_ascii_case(b"PING"))
  );
  write_bytes(
    &mut stream,
    b"-NOAUTH Authentication required.\r\n".to_vec(),
  )
  .await?;
  let auth = read_command(&mut stream, &mut pending).await?;
  assert_eq!(auth.len(), 3, "expected user and password AUTH");
  assert!(auth[0].eq_ignore_ascii_case(b"AUTH"));
  assert!(auth[1].as_slice() == b"replica");
  assert!(
    auth[2].as_slice() == password.as_bytes(),
    "unexpected AUTH password"
  );
  write_bytes(
    &mut stream,
    b"-WRONGPASS invalid username-password pair or user is disabled.\r\n".to_vec(),
  )
  .await?;
  drop(stream);
  Ok(())
}

struct RotationPlan {
  old_password: &'static str,
  new_password: &'static str,
  repl_id: [u8; 40],
  base_offset: u64,
  rdb: Vec<u8>,
  first_write: Vec<u8>,
  new_writes: Vec<Vec<u8>>,
}

async fn serve_rotation_primary(listener: TcpListener, plan: RotationPlan) -> TestResult<()> {
  let (mut first, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  let first_psync =
    read_authed_handshake(&mut first, &mut pending, "replica", plan.old_password).await?;
  assert_eq!(
    first_psync,
    vec![b"PSYNC".to_vec(), b"?".to_vec(), b"-1".to_vec()]
  );
  let mut payload = Vec::new();
  payload.extend_from_slice(
    format!(
      "+FULLRESYNC {} {}\r\n",
      String::from_utf8_lossy(&plan.repl_id),
      plan.base_offset
    )
    .as_bytes(),
  );
  payload.extend_from_slice(format!("${}\r\n", plan.rdb.len()).as_bytes());
  payload.extend_from_slice(&plan.rdb);
  payload.extend_from_slice(&plan.first_write);
  write_bytes(&mut first, payload).await?;
  let first_offset = plan
    .base_offset
    .saturating_add(plan.first_write.len() as u64);
  await_ack(&mut first, &mut pending, first_offset).await?;
  drop(first);

  let (mut second, _peer) = listener.accept().await?;
  let mut pending = Vec::new();
  let second_psync =
    read_authed_handshake(&mut second, &mut pending, "replica", plan.new_password).await?;
  let next_offset = plan
    .base_offset
    .saturating_add(plan.first_write.len() as u64)
    .saturating_add(1);
  let next_text = next_offset.to_string();
  assert_eq!(
    second_psync,
    vec![
      b"PSYNC".to_vec(),
      plan.repl_id.to_vec(),
      next_text.as_bytes().to_vec()
    ]
  );
  let resumed_offset = first_offset.saturating_add(
    plan
      .new_writes
      .iter()
      .map(|write| write.len() as u64)
      .fold(0_u64, u64::saturating_add),
  );
  let mut resume = b"+CONTINUE\r\n".to_vec();
  for write in &plan.new_writes {
    resume.extend_from_slice(write);
  }
  write_bytes(&mut second, resume).await?;
  await_ack(&mut second, &mut pending, resumed_offset).await?;
  drop(second);
  Ok(())
}

#[test]
fn wrong_credentials_fail_without_applying_and_redact_secret() -> TestResult {
  const WRONG_PASSWORD: &str = "wrong-secret-token";
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let server = hio::spawn_local(serve_rejecting_primary(listener, WRONG_PASSWORD));
    let auth = ReplicaAuth {
      user: Some(String::from("replica")),
      password: String::from(WRONG_PASSWORD),
    };
    let checkpoint = ReplPos::new([b'9'; 40], 42);
    let cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 6379)
      .with_auth(auth.clone())
      .with_checkpoint(checkpoint);
    let client_debug = format!("{:?}", ReplicaClient::new(cfg.clone())?);
    assert!(!format!("{auth:?}").contains(WRONG_PASSWORD));
    assert!(!format!("{cfg:?}").contains(WRONG_PASSWORD));
    assert!(!client_debug.contains(WRONG_PASSWORD));

    let abort = AbortSource::new();
    let token = abort.token();
    let stream = replica_connect(&cfg, &token).await?;
    let state = Rc::new(RefCell::new(Applied::new()));
    state.borrow_mut().pos = Some(checkpoint);
    let apply = RecordingApply::new(Rc::clone(&state));
    let result = replicaof_run(cfg, stream, apply, &token).await;
    let err = result.err().ok_or("wrong credentials were accepted")?;
    let rendered = format!("{err} {err:?}");
    assert!(!rendered.contains(WRONG_PASSWORD));
    assert_eq!(state.borrow().calls, 0);
    assert_eq!(state.borrow().pos, Some(checkpoint));
    server.await??;
    Ok(())
  })
}

#[test]
fn wrongpass_and_noauth_status_lines_fail_without_leaking_secret() -> TestResult {
  const SECRET: &str = "protocol-secret-token";
  let cfg = ReplicaCfg::new("127.0.0.1", 6380, 7000).with_auth(ReplicaAuth {
    user: None,
    password: String::from(SECRET),
  });
  let mut client = ReplicaClient::new(cfg)?;
  client.start()?;
  let _auth = client.feed(b"+PONG\r\n")?;
  let err = client
    .feed(b"-WRONGPASS invalid username-password pair or user is disabled.\r\n")
    .err()
    .ok_or("expected WRONGPASS to fail")?;
  assert!(!format!("{err} {err:?}").contains(SECRET));

  let mut unauthenticated = ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000))?;
  unauthenticated.start()?;
  unauthenticated
    .feed(b"-NOAUTH Authentication required.\r\n")
    .err()
    .ok_or("expected NOAUTH to fail")?;
  Ok(())
}

#[test]
fn rotated_credentials_resume_from_checkpoint_without_gap_or_duplicate() -> TestResult {
  const OLD_PASSWORD: &str = "old-secret-token";
  const NEW_PASSWORD: &str = "new-secret-token";
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let first_write = command(&[b"SET", b"k", b"v1"])?;
    let second_write = command(&[b"SET", b"k", b"v2"])?;
    let third_write = command(&[b"INCR", b"counter"])?;
    let first_offset = BASE_OFFSET + first_write.len() as u64;
    let second_offset = first_offset + second_write.len() as u64;
    let third_offset = second_offset + third_write.len() as u64;
    let plan = RotationPlan {
      old_password: OLD_PASSWORD,
      new_password: NEW_PASSWORD,
      repl_id: REPL_ID,
      base_offset: BASE_OFFSET,
      rdb: snapshot_rdb()?,
      first_write,
      new_writes: vec![second_write, third_write],
    };
    let server = hio::spawn_local(serve_rotation_primary(listener, plan));
    let state = Rc::new(RefCell::new(Applied::new()));

    let first_cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 6379).with_auth(ReplicaAuth {
      user: Some(String::from("replica")),
      password: String::from(OLD_PASSWORD),
    });
    let first_abort = AbortSource::new();
    let first_token = first_abort.token();
    let first_stream = replica_connect(&first_cfg, &first_token).await?;
    let first_result = replicaof_run(
      first_cfg,
      first_stream,
      RecordingApply::new(Rc::clone(&state)),
      &first_token,
    )
    .await;
    assert!(first_result.is_err(), "closing the primary ends the link");
    let saved = state.borrow().pos.ok_or("missing persisted checkpoint")?;
    assert_eq!(saved.repl_id, REPL_ID);
    assert_eq!(saved.offset, first_offset);

    let second_cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 6379)
      .with_auth(ReplicaAuth {
        user: Some(String::from("replica")),
        password: String::from(NEW_PASSWORD),
      })
      .with_checkpoint(saved);
    let second_abort = AbortSource::new();
    let second_token = second_abort.token();
    let second_stream = replica_connect(&second_cfg, &second_token).await?;
    let second_result = replicaof_run(
      second_cfg,
      second_stream,
      RecordingApply::new(Rc::clone(&state)),
      &second_token,
    )
    .await;
    assert!(second_result.is_err(), "closing the primary ends the link");
    server.await??;

    let applied = state.borrow();
    assert_eq!(applied.snapshot_keys, vec![b"user:1".to_vec()]);
    let [write0, write1, write2] = applied.writes.as_slice() else {
      return Err("expected three applied writes".into());
    };
    assert_eq!(write0.offset, Some(first_offset));
    assert_eq!(write1.offset, Some(second_offset));
    assert_eq!(write2.offset, Some(third_offset));
    assert_eq!(
      write0.arg_li,
      vec![b"SET".to_vec(), b"k".to_vec(), b"v1".to_vec()]
    );
    assert_eq!(
      write1.arg_li,
      vec![b"SET".to_vec(), b"k".to_vec(), b"v2".to_vec()]
    );
    assert_eq!(write2.arg_li, vec![b"INCR".to_vec(), b"counter".to_vec()]);
    assert_eq!(applied.pos, Some(ReplPos::new(REPL_ID, third_offset)));
    Ok(())
  })
}
