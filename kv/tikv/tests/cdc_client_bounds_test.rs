//! CDC client bounds: checkpoint ordering, read failures and queue caps.

use std::{cell::{Cell, RefCell}, error, rc::Rc};

use anydb_base::KeyspaceId;
use anydb_kv::{
  CdcClient, CdcOp, CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError, KvResult,
};
use anydb_kv_proto::cdcpb;
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

enum ReadScript {
  Value(Option<Vec<u8>>),
  Fail,
}

struct ScriptSource {
  frames: RefCell<Vec<CdcPollResp>>,
  reads: RefCell<Vec<ReadScript>>,
}

impl ScriptSource {
  fn new(frames: Vec<CdcPollResp>, reads: Vec<ReadScript>) -> Self {
    Self {
      frames: RefCell::new(frames),
      reads: RefCell::new(reads),
    }
  }
}

impl CdcSource for ScriptSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    let mut frames = self.frames.borrow_mut();
    if frames.is_empty() {
      return Ok(CdcPollResp::default());
    }
    Ok(frames.remove(0))
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    let mut reads = self.reads.borrow_mut();
    if reads.is_empty() {
      return Ok(None);
    }
    match reads.remove(0) {
      ReadScript::Value(value) => Ok(value),
      ReadScript::Fail => Err(KvError::Cdc("old-value read failed")),
    }
  }
}

fn codec() -> Result<KeyspaceCodec, KvError> {
  let id = KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?;
  Ok(KeyspaceCodec::new(id, "anydb"))
}

fn row(
  keyspace: &KeyspaceCodec,
  key: &[u8],
  commit_ts: u64,
  value: &[u8],
  old_value: &[u8],
) -> cdcpb::EventRow {
  cdcpb::EventRow {
    start_ts: 1,
    commit_ts,
    r#type: cdcpb::EventType::Commit as i32,
    op_type: cdcpb::OpType::Put as i32,
    key: keyspace.pack_key(key),
    value: value.to_vec(),
    old_value: old_value.to_vec(),
    ..Default::default()
  }
}

fn frame(row_li: Vec<cdcpb::EventRow>, resolved_ts: u64) -> CdcPollResp {
  CdcPollResp {
    row_li,
    resolved_ts,
    ..Default::default()
  }
}

#[test]
fn cdc_checkpoint_does_not_advance_before_a_batch_is_emitted() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let source = ScriptSource::new(
      vec![frame(vec![row(&keyspace, b"k", 10, b"v", b"")], 100)],
      vec![ReadScript::Fail],
    );
    let mut client = CdcClient::subscribe(source, keyspace, 5, false, true);
    let error = client
      .poll()
      .await
      .expect_err("a failed old-value read must abort the batch");
    assert!(matches!(error, KvError::Cdc(_)));
    assert_eq!(client.checkpoint_ts(), 5);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_failed_old_value_read_is_not_reported_as_an_insert() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let source = ScriptSource::new(
      vec![frame(vec![row(&keyspace, b"k", 10, b"v2", b"")], 100)],
      vec![ReadScript::Fail, ReadScript::Value(Some(b"v1".to_vec()))],
    );
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, true);
    assert!(client.poll().await.is_err(), "read failure must surface");
    let batch = client.poll().await?;
    assert_eq!(batch.event_li.len(), 1);
    assert_eq!(batch.event_li[0].op, CdcOp::Update);
    assert_eq!(
      batch.event_li[0].old_value.as_deref(),
      Some(b"v1".as_slice())
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_pending_buffer_overflow_is_rejected_instead_of_growing_unbounded() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let row_li = (0..8193)
      .map(|idx| {
        let key = format!("k{idx:05}");
        row(&keyspace, key.as_bytes(), 10, b"v", b"")
      })
      .collect();
    let source = ScriptSource::new(vec![frame(row_li, 0)], Vec::new());
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, false);
    let error = client
      .poll()
      .await
      .expect_err("pending overflow must be reported");
    assert!(matches!(error, KvError::Cdc(_)));
    assert_eq!(client.pending_cnt(), 8192);
    assert_eq!(client.checkpoint_ts(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_oversized_source_frame_is_rejected_before_projection() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let row_li = (0..16_385)
      .map(|idx| {
        let key = format!("k{idx:05}");
        row(&keyspace, key.as_bytes(), 10, b"v", b"")
      })
      .collect();
    let source = ScriptSource::new(vec![frame(row_li, 100)], Vec::new());
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, false);
    let error = client
      .poll()
      .await
      .expect_err("an oversized frame must be rejected");
    assert!(matches!(error, KvError::Cdc(_)));
    assert_eq!(client.pending_cnt(), 0);
    assert_eq!(client.checkpoint_ts(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_oversized_resolved_frame_delivers_ordered_shards_without_losing_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let mut row_li = Vec::with_capacity(8195);
    for idx in 0..8193 {
      let key = format!("k{idx:05}");
      row_li.push(row(&keyspace, key.as_bytes(), 10, b"v", b""));
    }
    row_li.push(row(&keyspace, b"later_a", 20, b"v20", b""));
    row_li.push(cdcpb::EventRow {
      start_ts: 2,
      commit_ts: 5,
      r#type: cdcpb::EventType::Prewrite as i32,
      op_type: cdcpb::OpType::Put as i32,
      key: b"foreign_prewrite".to_vec(),
      ..Default::default()
    });
    let source = ScriptSource::new(vec![frame(row_li, 100)], Vec::new());
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, false);

    let first = client.poll().await?;
    assert_eq!(first.event_li.len(), 8192);
    assert_eq!(first.resolved_ts, 9);
    assert_eq!(client.checkpoint_ts(), 9);

    let second = client.poll().await?;
    assert_eq!(second.event_li.len(), 2);
    assert_eq!(second.event_li[0].commit_ts, 10);
    assert_eq!(second.event_li[1].commit_ts, 20);
    assert_eq!(second.event_li[1].key, b"later_a");
    assert_eq!(second.resolved_ts, 100);
    assert_eq!(client.checkpoint_ts(), 100);
    assert_eq!(client.pending_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_pending_overflow_recovers_once_a_later_frame_advances_resolved_ts() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let row_li: Vec<_> = (0..8193)
      .map(|idx| {
        let key = format!("k{idx:05}");
        row(&keyspace, key.as_bytes(), 10, b"v", b"")
      })
      .collect();
    let tail_row = row(&keyspace, b"k_next", 30, b"v_next", b"");
    let source = ScriptSource::new(
      vec![
        frame(row_li, 0),
        frame(Vec::new(), 5),
        frame(vec![tail_row], 100),
      ],
      Vec::new(),
    );
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, false);

    // First poll overflows because resolved_ts = 0 cannot release ts = 10.
    assert!(client.poll().await.is_err());
    assert_eq!(client.pending_cnt(), 8192);
    assert_eq!(client.checkpoint_ts(), 0);

    // Next frame advances resolved_ts to 5 (still < 10), so overflow persists
    // without blocking future polls or losing rows.
    assert!(client.poll().await.is_err());
    assert_eq!(client.pending_cnt(), 8192);
    assert_eq!(client.checkpoint_ts(), 0);

    // Frame with resolved_ts = 100 releases the 8192 buffered events first,
    // keeping checkpoint below the still-unprojected row at commit_ts = 10.
    let batch1 = client.poll().await?;
    assert_eq!(batch1.event_li.len(), 8192);
    assert_eq!(batch1.resolved_ts, 9);
    assert_eq!(client.checkpoint_ts(), 9);

    // Final poll projects the held row #8192 and the new row at commit_ts = 30.
    let batch2 = client.poll().await?;
    assert_eq!(batch2.event_li.len(), 2);
    assert_eq!(batch2.event_li[0].commit_ts, 10);
    assert_eq!(batch2.event_li[1].commit_ts, 30);
    assert_eq!(batch2.event_li[1].key, b"k_next");
    assert_eq!(batch2.resolved_ts, 100);
    assert_eq!(client.checkpoint_ts(), 100);
    assert_eq!(client.pending_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_pending_shard_delivery_handles_foreign_row_and_mixed_timestamps() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let mut row_li = Vec::with_capacity(8194);
    for idx in 0..8192 {
      let key = format!("k{idx:05}");
      let commit_ts = if idx % 2 == 0 { 10 } else { 15 };
      row_li.push(row(&keyspace, key.as_bytes(), commit_ts, b"v", b""));
    }
    row_li.push(cdcpb::EventRow {
      start_ts: 1,
      commit_ts: 25,
      r#type: cdcpb::EventType::Commit as i32,
      op_type: cdcpb::OpType::Put as i32,
      key: b"foreign_commit".to_vec(),
      value: b"bad".to_vec(),
      ..Default::default()
    });
    row_li.push(row(&keyspace, b"valid_last", 25, b"ok", b""));
    let source = ScriptSource::new(vec![frame(row_li, 100)], Vec::new());
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, false);

    // Foreign commit at ts=25 surfaces an error before ts=25 valid row, and is popped.
    let err = client
      .poll()
      .await
      .expect_err("foreign commit must be rejected");
    assert!(matches!(err, KvError::Cdc(_)));
    assert_eq!(client.pending_cnt(), 8192);
    assert_eq!(client.checkpoint_ts(), 0);

    // Next poll hits the 8192 cap on `valid_last` (commit_ts = 25), releases
    // all 8192 events up to ts=15, and holds checkpoint at min(100, 24) = 24.
    let shard = client.poll().await?;
    assert_eq!(shard.event_li.len(), 8192);
    assert!(
      shard
        .event_li
        .windows(2)
        .all(|pair| pair[0].commit_ts <= pair[1].commit_ts)
    );
    assert_eq!(shard.resolved_ts, 24);
    assert_eq!(client.checkpoint_ts(), 24);

    let tail = client.poll().await?;
    assert_eq!(tail.event_li.len(), 1);
    assert_eq!(tail.event_li[0].key, b"valid_last");
    assert_eq!(tail.resolved_ts, 100);
    assert_eq!(client.checkpoint_ts(), 100);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

struct ServerOldValueSource {
  frames: RefCell<Vec<CdcPollResp>>,
  read_cnt: Rc<Cell<usize>>,
}

impl CdcSource for ServerOldValueSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    let mut frames = self.frames.borrow_mut();
    if frames.is_empty() {
      return Ok(CdcPollResp::default());
    }
    Ok(frames.remove(0))
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    Ok(Some(b"remote".to_vec()))
  }

  fn supports_server_old_value(&self) -> bool {
    true
  }
}

#[test]
fn cdc_server_old_value_source_never_issues_remote_reads_for_inserts() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let keyspace = codec()?;
    let read_cnt = Rc::new(Cell::new(0_usize));
    let row_li = (0..64)
      .map(|idx| {
        let key = format!("k{idx:03}");
        row(&keyspace, key.as_bytes(), 10, b"v", b"")
      })
      .collect();
    let source = ServerOldValueSource {
      frames: RefCell::new(vec![frame(row_li, 100)]),
      read_cnt: Rc::clone(&read_cnt),
    };
    let mut client = CdcClient::subscribe(source, keyspace, 0, false, true);
    let batch = client.poll().await?;
    assert_eq!(batch.event_li.len(), 64);
    assert!(batch.event_li.iter().all(|event| event.op == CdcOp::Insert));
    assert_eq!(read_cnt.get(), 0, "server old value must not be re-read");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
