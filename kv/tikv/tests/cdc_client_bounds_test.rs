//! CDC client bounds: checkpoint ordering, read failures and queue caps.

use std::{cell::RefCell, error};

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
