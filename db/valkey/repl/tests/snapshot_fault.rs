//! Full snapshot framing, database/expiry decoding and fault containment.
//!
//! The applier below models the durable publication contract of the engine:
//! a full resync reserves a hidden generation, stages rows while the snapshot
//! is incomplete and publishes rows and checkpoint together only after the
//! snapshot trailer is accepted. Faults at every stage must leave the prior
//! generation, or the empty checkpoint, untouched.

use std::error::Error as StdError;

use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  Error, RDB_OPCODE_EOF, RDB_OPCODE_FUNCTION2, RDB_TYPE_STRING, RdbVersion, ReplPos, ReplicaAction,
  ReplicaApply, ReplicaCfg, ReplicaClient, ReplicaState, Result as ReplResult, SnapshotEntry,
  SnapshotValue, crc64, encode_snapshot,
};
use hio::Runtime;

const REPL_ID_TEXT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const MASTER_OFFSET: u64 = 42;
const EXPIRE_AT_MS: u64 = 1_700_000_000_123;
const CHUNK_BYTES: usize = 5;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn snapshot_entries() -> Vec<SnapshotEntry> {
  vec![
    SnapshotEntry {
      db_id: 0,
      key: b"alpha".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"one".to_vec()),
    },
    SnapshotEntry {
      db_id: 7,
      key: b"beta".to_vec(),
      expire_at_ms: Some(EXPIRE_AT_MS),
      value: SnapshotValue::String(b"two".to_vec()),
    },
    SnapshotEntry {
      db_id: 7,
      key: b"gamma".to_vec(),
      expire_at_ms: Some(EXPIRE_AT_MS + 1),
      value: SnapshotValue::String(b"three".to_vec()),
    },
  ]
}

fn snapshot_rdb() -> TestResult<Vec<u8>> {
  Ok(encode_snapshot(&snapshot_entries(), RdbVersion::V11, 3, 2)?)
}

fn unknown_type_rdb() -> Vec<u8> {
  let mut raw = RdbVersion::V11.magic().to_vec();
  raw.extend_from_slice(&[RDB_TYPE_STRING, 1, b'a', 1, b'1']);
  // Type 3 was removed from the supported dialect, so a snapshot carrying it
  // must be rejected before any later record can be treated as complete.
  raw.push(3);
  raw.extend_from_slice(&[1, b'z', 1, b'v']);
  raw.push(RDB_OPCODE_EOF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  raw
}

fn full_resync_line() -> String {
  format!("+FULLRESYNC {REPL_ID_TEXT} {MASTER_OFFSET}\r\n")
}

fn diskless_header() -> String {
  format!("$EOF:{REPL_ID_TEXT}\r\n")
}

fn resync_body(rdb: &[u8], diskless: bool) -> Vec<u8> {
  let mut out = Vec::new();
  if diskless {
    out.extend_from_slice(diskless_header().as_bytes());
    out.extend_from_slice(rdb);
    out.extend_from_slice(REPL_ID_TEXT.as_bytes());
  } else {
    out.extend_from_slice(format!("${}\r\n", rdb.len()).as_bytes());
    out.extend_from_slice(rdb);
  }
  out
}

fn resync_payload(rdb: &[u8], diskless: bool) -> Vec<u8> {
  let mut out = full_resync_line().into_bytes();
  out.extend_from_slice(&resync_body(rdb, diskless));
  out
}

fn begin_client() -> TestResult<ReplicaClient> {
  let mut client = ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000))?;
  assert_eq!(client.start()?, b"*1\r\n$4\r\nPING\r\n");
  assert_eq!(client.state(), ReplicaState::Ping);
  client.feed(b"+PONG\r\n")?;
  for _ in 0..3 {
    client.feed(b"+OK\r\n")?;
  }
  assert_eq!(client.state(), ReplicaState::Psync);
  Ok(client)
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

#[derive(Debug, Clone, PartialEq)]
struct ModelCheckpoint {
  generation: u64,
  db: u64,
  pos: ReplPos,
  rows: Vec<SnapshotEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
  None,
  Receive,
  Validate,
  Write,
}

struct FaultApply {
  visible: Option<ModelCheckpoint>,
  staged: Option<ModelCheckpoint>,
  next_generation: u64,
  fault: Fault,
  failed: bool,
}

impl FaultApply {
  fn new(visible: Option<ModelCheckpoint>, fault: Fault) -> Self {
    let next_generation = visible
      .as_ref()
      .map_or(1, |checkpoint| checkpoint.generation.saturating_add(1));
    Self {
      visible,
      staged: None,
      next_generation,
      fault,
      failed: false,
    }
  }

  fn receive(&mut self, actions: Vec<ReplicaAction>, offset: u64) -> ReplResult<Option<u64>> {
    // Every action in one batch is applied atomically; an injected failure
    // must leave both the visible generation and the staged rows untouched.
    let mut visible = self.visible.clone();
    let mut staged = self.staged.clone();
    let mut next_generation = self.next_generation;
    let had_staged = staged.is_some();
    let mut publish = false;
    for action in actions {
      match action {
        ReplicaAction::FullResync(pos) => {
          if staged.is_some() {
            return Err(Error::Corrupt);
          }
          let generation = next_generation;
          next_generation = next_generation.saturating_add(1);
          staged = Some(ModelCheckpoint {
            generation,
            db: 0,
            pos,
            rows: Vec::new(),
          });
        }
        ReplicaAction::Snapshot(entry) => {
          if matches!(self.fault, Fault::Receive) {
            return Err(Error::Link("injected receive fault"));
          }
          if matches!(self.fault, Fault::Write) && had_staged {
            return Err(Error::Link("injected write fault"));
          }
          let Some(checkpoint) = staged.as_mut() else {
            return Err(Error::Corrupt);
          };
          checkpoint.rows.push(entry);
        }
        ReplicaAction::Streaming => {
          if matches!(self.fault, Fault::Validate) {
            return Err(Error::Link("injected validate fault"));
          }
          let Some(mut checkpoint) = staged.take() else {
            return Err(Error::Corrupt);
          };
          checkpoint.pos.offset = offset;
          visible = Some(checkpoint);
          publish = true;
        }
        ReplicaAction::Write(write) => {
          if matches!(self.fault, Fault::Write) {
            return Err(Error::Link("injected write fault"));
          }
          if write.offset.is_none() {
            if staged.is_none() {
              return Err(Error::Corrupt);
            }
            continue;
          }
          let Some(checkpoint) = visible.as_mut() else {
            return Err(Error::Corrupt);
          };
          checkpoint.pos.offset = offset;
          publish = true;
        }
        ReplicaAction::Continue(id) => {
          let Some(checkpoint) = visible.as_mut() else {
            return Err(Error::Corrupt);
          };
          if let Some(id) = id {
            checkpoint.pos = ReplPos::new(id, checkpoint.pos.offset);
          }
          checkpoint.pos.offset = offset;
          publish = true;
        }
        ReplicaAction::Ack | ReplicaAction::Send(_) => {}
      }
    }
    self.visible = visible;
    self.staged = staged;
    self.next_generation = next_generation;
    if publish { Ok(Some(offset)) } else { Ok(None) }
  }
}

impl ReplicaApply for FaultApply {
  async fn apply(&mut self, actions: Vec<ReplicaAction>, offset: u64) -> ReplResult<Option<u64>> {
    if self.failed {
      return Err(Error::Link("reopen failed replica applier"));
    }
    let result = self.receive(actions, offset);
    if result.is_err() {
      self.staged = None;
      self.failed = true;
    }
    result
  }
}

async fn apply_chunks(
  client: &mut ReplicaClient,
  apply: &mut FaultApply,
  bytes: &[u8],
) -> ReplResult<()> {
  for chunk in bytes.chunks(CHUNK_BYTES) {
    let actions = client.feed(chunk)?;
    if !actions.is_empty() {
      apply.apply(actions, client.offset()).await?;
    }
  }
  Ok(())
}

fn old_checkpoint() -> ModelCheckpoint {
  ModelCheckpoint {
    generation: 4,
    db: 2,
    pos: ReplPos::new([b'o'; 40], 99),
    rows: vec![SnapshotEntry {
      db_id: 2,
      key: b"legacy".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"old".to_vec()),
    }],
  }
}

#[test]
fn length_and_eof_snapshots_decode_db_and_absolute_expiry() -> TestResult {
  let expected = snapshot_entries();
  let rdb = snapshot_rdb()?;
  for diskless in [false, true] {
    let mut client = begin_client()?;
    let payload = resync_payload(&rdb, diskless);
    let mut entries = Vec::new();
    let mut saw_full_resync = false;
    let mut saw_streaming = false;
    for chunk in payload.chunks(CHUNK_BYTES) {
      for action in client.feed(chunk)? {
        match action {
          ReplicaAction::FullResync(pos) => {
            assert_eq!(pos.offset, MASTER_OFFSET);
            assert_eq!(pos.repl_id.as_slice(), REPL_ID_TEXT.as_bytes());
            saw_full_resync = true;
          }
          ReplicaAction::Snapshot(entry) => entries.push(entry),
          ReplicaAction::Streaming => saw_streaming = true,
          ReplicaAction::Send(_)
          | ReplicaAction::Ack
          | ReplicaAction::Write(_)
          | ReplicaAction::Continue(_) => {}
        }
      }
    }
    assert!(saw_full_resync, "missing FULLRESYNC action");
    assert!(saw_streaming, "missing snapshot completion marker");
    assert_eq!(entries, expected);
    assert_eq!(client.state(), ReplicaState::Stream);
  }
  Ok(())
}

#[test]
fn truncated_snapshots_fail_without_streaming() -> TestResult {
  let rdb = snapshot_rdb()?;
  let cut = rdb.len().saturating_sub(6);
  let short = &rdb[..cut];
  for diskless in [false, true] {
    let mut client = begin_client()?;
    let mut payload = full_resync_line().into_bytes();
    if diskless {
      payload.extend_from_slice(diskless_header().as_bytes());
      payload.extend_from_slice(short);
      payload.extend_from_slice(REPL_ID_TEXT.as_bytes());
    } else {
      payload.extend_from_slice(format!("${}\r\n", short.len()).as_bytes());
      payload.extend_from_slice(short);
    }
    let mut streamed = false;
    let mut failure = None;
    for chunk in payload.chunks(CHUNK_BYTES) {
      match client.feed(chunk) {
        Ok(actions) => {
          if actions
            .iter()
            .any(|action| matches!(action, ReplicaAction::Streaming))
          {
            streamed = true;
          }
        }
        Err(err) => {
          failure = Some(err);
          break;
        }
      }
    }
    assert!(!streamed, "truncated snapshot reached the stream state");
    let err = failure.ok_or("truncated snapshot was accepted")?;
    assert!(matches!(err, Error::Corrupt));
    assert_ne!(client.state(), ReplicaState::Stream);
  }
  Ok(())
}

#[test]
fn incomplete_transport_waits_without_finishing_the_snapshot() -> TestResult {
  let rdb = snapshot_rdb()?;
  let cut = rdb.len() / 2;
  let short = &rdb[..cut];
  for diskless in [false, true] {
    let mut client = begin_client()?;
    let mut payload = full_resync_line().into_bytes();
    if diskless {
      payload.extend_from_slice(diskless_header().as_bytes());
      payload.extend_from_slice(short);
    } else {
      payload.extend_from_slice(format!("${}\r\n", rdb.len()).as_bytes());
      payload.extend_from_slice(short);
    }
    for chunk in payload.chunks(CHUNK_BYTES) {
      let actions = client.feed(chunk)?;
      assert!(
        !actions
          .iter()
          .any(|action| matches!(action, ReplicaAction::Streaming)),
        "incomplete snapshot produced a completion marker"
      );
    }
    assert_eq!(client.state(), ReplicaState::Snapshot);
  }
  Ok(())
}

#[test]
fn unknown_rdb_type_is_rejected_without_streaming() -> TestResult {
  let raw = unknown_type_rdb();
  for diskless in [false, true] {
    let mut client = begin_client()?;
    let payload = resync_payload(&raw, diskless);
    let mut streamed = false;
    let mut failure = None;
    for chunk in payload.chunks(CHUNK_BYTES) {
      match client.feed(chunk) {
        Ok(actions) => {
          if actions
            .iter()
            .any(|action| matches!(action, ReplicaAction::Streaming))
          {
            streamed = true;
          }
        }
        Err(err) => {
          failure = Some(err);
          break;
        }
      }
    }
    assert!(!streamed, "unknown RDB type reached the stream state");
    let err = failure.ok_or("unknown RDB type was accepted")?;
    assert!(matches!(err, Error::Corrupt));
    assert_ne!(client.state(), ReplicaState::Stream);
  }
  Ok(())
}

#[test]
fn snapshot_faults_never_publish_partial_rows() -> TestResult {
  let rdb = snapshot_rdb()?;
  let old = old_checkpoint();
  Runtime::new()?.block_on(async {
    for fault in [Fault::Receive, Fault::Validate, Fault::Write] {
      for initial in [None, Some(old.clone())] {
        let mut client = begin_client()?;
        let mut apply = FaultApply::new(initial.clone(), fault);
        let actions = client.feed(full_resync_line().as_bytes())?;
        let outcome = apply.apply(actions, client.offset()).await?;
        assert_eq!(outcome, None);
        let body = resync_body(&rdb, false);
        let result = apply_chunks(&mut client, &mut apply, &body).await;
        assert!(result.is_err(), "fault {fault:?} was not rejected");
        assert_eq!(apply.visible, initial);
        assert!(apply.staged.is_none());
        assert!(apply.failed);
        let repeat = apply.apply(Vec::new(), client.offset()).await;
        assert!(repeat.is_err(), "failed applier accepted a later batch");
        assert_eq!(apply.visible, initial);
      }
    }
    TestResult::Ok(())
  })
}

#[test]
fn truncated_and_unknown_snapshots_keep_the_old_generation() -> TestResult {
  let rdb = snapshot_rdb()?;
  let cut = rdb.len().saturating_sub(6);
  let short = &rdb[..cut];
  let unknown = unknown_type_rdb();
  let old = old_checkpoint();
  Runtime::new()?.block_on(async {
    for initial in [None, Some(old.clone())] {
      // Declared-length truncation fails while closing the snapshot.
      let mut client = begin_client()?;
      let mut apply = FaultApply::new(initial.clone(), Fault::None);
      let actions = client.feed(full_resync_line().as_bytes())?;
      let _ = apply.apply(actions, client.offset()).await?;
      let mut body = format!("${}\r\n", short.len()).into_bytes();
      body.extend_from_slice(short);
      let result = apply_chunks(&mut client, &mut apply, &body).await;
      let err = result.err().ok_or("truncated snapshot accepted")?;
      assert!(matches!(err, Error::Corrupt));
      assert_eq!(apply.visible, initial);
      let reopened = FaultApply::new(apply.visible.clone(), Fault::None);
      assert_eq!(reopened.visible, initial);

      // An unterminated diskless payload never produces a completion marker.
      let mut client = begin_client()?;
      let mut apply = FaultApply::new(initial.clone(), Fault::None);
      let actions = client.feed(full_resync_line().as_bytes())?;
      let _ = apply.apply(actions, client.offset()).await?;
      let mut body = diskless_header().into_bytes();
      body.extend_from_slice(short);
      apply_chunks(&mut client, &mut apply, &body).await?;
      assert_eq!(client.state(), ReplicaState::Snapshot);
      assert_eq!(apply.visible, initial);
      assert!(!apply.failed);

      // An unknown record type aborts the payload before publication.
      let mut client = begin_client()?;
      let mut apply = FaultApply::new(initial.clone(), Fault::None);
      let actions = client.feed(full_resync_line().as_bytes())?;
      let _ = apply.apply(actions, client.offset()).await?;
      let body = resync_body(&unknown, false);
      let result = apply_chunks(&mut client, &mut apply, &body).await;
      let err = result.err().ok_or("unknown type accepted")?;
      assert!(matches!(err, Error::Corrupt));
      assert_eq!(apply.visible, initial);
      let reopened = FaultApply::new(apply.visible.clone(), Fault::None);
      assert_eq!(reopened.visible, initial);
    }
    TestResult::Ok(())
  })
}

#[test]
fn write_fault_keeps_the_published_snapshot_checkpoint() -> TestResult {
  let rdb = snapshot_rdb()?;
  Runtime::new()?.block_on(async {
    let mut client = begin_client()?;
    let mut apply = FaultApply::new(None, Fault::None);
    apply_chunks(&mut client, &mut apply, &resync_payload(&rdb, false)).await?;
    let published = apply.visible.clone().ok_or("snapshot was not published")?;
    assert_eq!(published.rows, snapshot_entries());
    assert_eq!(published.pos.offset, MASTER_OFFSET);
    assert!(apply.staged.is_none());

    apply.fault = Fault::Write;
    let set = command(&[b"SET", b"alpha", b"changed"])?;
    let actions = client.feed(&set)?;
    let result = apply.apply(actions, client.offset()).await;
    assert!(result.is_err(), "incremental write fault was not rejected");
    assert_eq!(apply.visible, Some(published));
    assert!(apply.failed);
    TestResult::Ok(())
  })
}

#[test]
fn successful_resync_publishes_rows_and_checkpoint_together() -> TestResult {
  let rdb = snapshot_rdb()?;
  let old = old_checkpoint();
  Runtime::new()?.block_on(async {
    let mut apply = FaultApply::new(Some(old.clone()), Fault::None);
    let mut client = begin_client()?;
    apply_chunks(&mut client, &mut apply, &resync_payload(&rdb, true)).await?;
    let published = apply
      .visible
      .clone()
      .ok_or("successful resync did not publish")?;
    assert_eq!(published.generation, old.generation.saturating_add(1));
    assert_eq!(published.db, 0);
    assert_eq!(published.rows, snapshot_entries());
    assert_eq!(published.pos.offset, MASTER_OFFSET);
    assert!(apply.staged.is_none());
    TestResult::Ok(())
  })
}

#[test]
fn inbound_snapshot_rejects_function2_opcode() -> TestResult {
  let mut raw = RdbVersion::V11.magic().to_vec();
  raw.extend_from_slice(&[RDB_TYPE_STRING, 1, b'a', 1, b'1']);
  raw.push(RDB_OPCODE_FUNCTION2);
  raw.extend_from_slice(&[1, b'f']);
  raw.push(RDB_OPCODE_EOF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());

  let mut client = begin_client()?;
  let payload = resync_payload(&raw, false);
  let mut failed = false;
  for chunk in payload.chunks(CHUNK_BYTES) {
    match client.feed(chunk) {
      Ok(_) => {}
      Err(err) => {
        assert!(matches!(
          err,
          Error::Link("replicated functions are not supported")
        ));
        failed = true;
        break;
      }
    }
  }
  assert!(
    failed,
    "inbound ReplicaClient::feed must reject RDB_OPCODE_FUNCTION2"
  );
  Ok(())
}
