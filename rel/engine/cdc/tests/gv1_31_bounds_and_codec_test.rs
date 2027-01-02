//! Bounds, timeout budget, table ID extraction, and keyspace isolation regression tests for `GV1_31`.

use core::future::pending;
use std::{
  cell::Cell,
  error,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind, Tso};
use anydb_catalog::table_prefix_with;
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcPipeline, Error, GcSafePoint, LogicalBatch, PipelineCfg,
  ReplSinkSpi, ResolvedHeap, Result as CdcResult, tso_to_hlc,
};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KvErr};
use anydb_spi_type::{
  CommitTs, DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot, TableId,
};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(table, handle.len());
  key.extend_from_slice(handle);
  key
}

fn colocated_row_key(shard_id: u64, table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(2 + 8 + 8 + 1 + handle.len());
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&shard_id.to_be_bytes());
  key.extend_from_slice(&(table as u64).to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(handle);
  key
}

#[derive(Clone)]
struct MixedKeySource {
  keyspace: KeyspaceCodec,
  delivered: Cell<bool>,
}

impl CdcSource for MixedKeySource {
  #[inline]
  fn is_keyspace_scoped(&self) -> bool {
    false
  }

  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    if self.delivered.get() {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    self.delivered.set(true);
    let commit_ts = HlcTs::new(50, 0);
    let start_ts = HlcTs::new(45, 0);
    let event_li = vec![
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 1,
        txn_source: 0,
        op: CdcOp::Put,
        key: b"legacy_bare_key".to_vec(),
        val: Some(b"ignored".to_vec()),
      },
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 2,
        txn_source: 0,
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&row_key(42, b"h1")),
        val: Some(b"v1".to_vec()),
      },
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 3,
        txn_source: 0,
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&colocated_row_key(9, 77, b"h2")),
        val: Some(b"v2".to_vec()),
      },
    ];
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

struct CaptureSink {
  table_li: Vec<TableId>,
  key_li: Vec<Vec<u8>>,
  start_li: Vec<CommitTs>,
  acked: bool,
}

struct StallSource;

impl CdcSource for StallSource {
  async fn poll_cdc(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    pending::<Result<CdcPage, KvErr>>().await
  }
}

impl ReplSinkSpi for CaptureSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    for item in batch.mutation_li {
      self.table_li.push(item.table_id);
      self.key_li.push(item.key.to_vec());
      self.start_li.push(item.start_ts);
    }
    Ok(None)
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    self.acked = true;
    Ok(())
  }
}

#[test]
fn gv1_31_resolved_heap_enforces_hard_capacity_bound() -> TestResult {
  let mut heap = ResolvedHeap::with_capacity_limit(3);
  assert_eq!(heap.capacity_limit(), 3);
  heap.try_push(10, 1, "a")?;
  heap.try_push(20, 2, "b")?;
  heap.try_push(30, 3, "c")?;
  assert!(heap.is_full());

  let err = heap.try_push(40, 4, "d").unwrap_err();
  assert!(matches!(err, Error::Base(BaseError::LimitExceeded(_))));
  assert_eq!(heap.len(), 3);

  assert_eq!(heap.pop_ready(10).map(|entry| entry.item), Some("a"));
  assert!(!heap.is_full());
  heap.try_push(40, 4, "d")?;
  assert_eq!(heap.len(), 3);
  Ok(())
}

#[test]
fn gv1_31_safepoint_barrier_map_enforces_capacity_and_allows_renewal() -> TestResult {
  let mut gc = GcSafePoint::with_max_barriers(7, 2);
  assert_eq!(gc.max_barriers(), 2);
  let base = Instant::now();
  let sp_a = HlcTs::new(100, 0);
  let sp_b = HlcTs::new(200, 0);

  gc.set_barrier("anydb_ks7_pg_node_1_slot_1", sp_a, 10, base)?;
  gc.set_barrier("anydb_ks7_pg_node_1_slot_2", sp_b, 30, base)?;
  assert_eq!(gc.active_barrier_cnt(base), 2);

  // Renewing an already registered barrier succeeds at capacity.
  gc.set_barrier("anydb_ks7_pg_node_1_slot_2", HlcTs::new(210, 0), 30, base)?;

  // A third distinct barrier is rejected while both existing barriers remain live.
  let err = gc
    .set_barrier("anydb_ks7_pg_node_1_slot_3", sp_b, 30, base)
    .unwrap_err();
  assert!(matches!(err, Error::Base(BaseError::LimitExceeded(_))));

  // Once slot 1 expires, its slot is reclaimed and slot 3 succeeds.
  let after_expiry = base + Duration::from_secs(15);
  gc.set_barrier("anydb_ks7_pg_node_1_slot_3", sp_b, 30, after_expiry)?;
  assert_eq!(gc.active_barrier_cnt(after_expiry), 2);
  Ok(())
}

#[test]
fn gv1_31_pipeline_drops_bare_keys_and_decodes_table_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.old_value = false;
    let mut pipeline = CdcPipeline::new(
      MixedKeySource {
        keyspace: keyspace.clone(),
        delivered: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let mut sink = CaptureSink {
      table_li: Vec::new(),
      key_li: Vec::new(),
      start_li: Vec::new(),
      acked: false,
    };
    while pipeline
      .emit(&mut sink, TimeoutBudget::empty())
      .await?
      .is_some()
    {}
    assert_eq!(sink.table_li, vec![TableId::new(42), TableId::new(77)]);
    assert_eq!(
      sink.key_li,
      vec![row_key(42, b"h1"), colocated_row_key(9, 77, b"h2")]
    );
    assert_eq!(
      sink.start_li,
      vec![
        CommitTs::new(HlcTs::new(45, 0)),
        CommitTs::new(HlcTs::new(45, 0)),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_31_emit_and_ack_enforce_expired_timeout_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.old_value = false;
    let mut pipeline = CdcPipeline::new(
      MixedKeySource {
        keyspace: keyspace.clone(),
        delivered: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let mut sink = CaptureSink {
      table_li: Vec::new(),
      key_li: Vec::new(),
      start_li: Vec::new(),
      acked: false,
    };
    let expired = TimeoutBudget::new(
      Instant::now().checked_sub(Duration::from_secs(1)),
      None,
      None,
    );

    let emit_err = pipeline.emit(&mut sink, expired).await.unwrap_err();
    assert!(matches!(
      emit_err,
      Error::Base(BaseError::Timeout(TimeoutKind::Statement))
    ));
    assert!(sink.table_li.is_empty());

    let abort = pipeline.abort_token();
    let ack_err = pipeline
      .ack_watermark(&mut sink, expired, &abort)
      .await
      .unwrap_err();
    assert!(matches!(
      ack_err,
      Error::Base(BaseError::Timeout(TimeoutKind::Statement))
    ));
    assert!(!sink.acked);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_31_batch_projection_preserves_table_id_and_start_ts() -> TestResult {
  let start_a = Tso::new(100);
  let commit_a = Tso::new(150);
  let start_b = Tso::new(200);
  let commit_b = Tso::new(250);
  let batch = CdcChangeBatch {
    slot: KeyspaceSlot::Engine(EngineId::PG),
    resolved_ts: Tso::new(300),
    change_li: vec![
      CdcChange::put(row_key(42, b"h1"), b"v1".to_vec(), start_a, commit_a),
      CdcChange::delete(colocated_row_key(9, 77, b"h2"), start_b, commit_b),
    ],
  };
  let mut mutation_li = Vec::new();
  batch.write_mutations(&mut mutation_li);
  assert_eq!(mutation_li.len(), 2);
  assert_eq!(mutation_li[0].table_id, TableId::new(42));
  assert_eq!(mutation_li[0].start_ts, CommitTs::new(tso_to_hlc(start_a)));
  assert_eq!(
    mutation_li[0].commit_ts,
    CommitTs::new(tso_to_hlc(commit_a))
  );
  assert_eq!(mutation_li[1].table_id, TableId::new(77));
  assert_eq!(mutation_li[1].start_ts, CommitTs::new(tso_to_hlc(start_b)));
  assert_eq!(
    mutation_li[1].commit_ts,
    CommitTs::new(tso_to_hlc(commit_b))
  );
  Ok(())
}

struct ScopedLogicalSource {
  keyspace: KeyspaceCodec,
  delivered: Cell<bool>,
}

impl CdcSource for ScopedLogicalSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    if self.delivered.replace(true) {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let commit_ts = HlcTs::new(60, 0);
    let start_ts = HlcTs::new(55, 0);
    let event_li = vec![
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 1,
        txn_source: 0,
        op: CdcOp::Put,
        // Logical key beginning with `b'x'` must NOT be guessed as foreign physical keyspace bytes.
        key: b"x_logical_meta".to_vec(),
        val: Some(b"meta".to_vec()),
      },
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 2,
        txn_source: 0,
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&row_key(42, b"h1")),
        val: Some(b"v1".to_vec()),
      },
    ];
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

struct UnscopedForeignSource {
  keyspace: KeyspaceCodec,
  foreign: KeyspaceCodec,
  delivered: Cell<bool>,
}

impl CdcSource for UnscopedForeignSource {
  fn is_keyspace_scoped(&self) -> bool {
    false
  }

  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    if self.delivered.replace(true) {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let commit_ts = HlcTs::new(65, 0);
    let start_ts = HlcTs::new(61, 0);
    let event_li = vec![
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 1,
        txn_source: 0,
        op: CdcOp::Put,
        key: self.foreign.pack_key(&row_key(99, b"foreign")),
        val: Some(b"ignored".to_vec()),
      },
      CdcEvent {
        start_ts,
        commit_ts,
        seq: 2,
        txn_source: 0,
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&row_key(42, b"h2")),
        val: Some(b"v2".to_vec()),
      },
    ];
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn gv1_31_scoped_source_keeps_logical_keys_and_drops_foreign_physical_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let foreign = KeyspaceCodec::new(KeyspaceId::new(2)?, "foreign");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.old_value = false;
    let mut scoped_pipe = CdcPipeline::new(
      ScopedLogicalSource {
        keyspace: keyspace.clone(),
        delivered: Cell::new(false),
      },
      keyspace.clone(),
      cfg.clone(),
    );
    let mut scoped_sink = CaptureSink {
      table_li: Vec::new(),
      key_li: Vec::new(),
      start_li: Vec::new(),
      acked: false,
    };
    while scoped_pipe
      .emit(&mut scoped_sink, TimeoutBudget::empty())
      .await?
      .is_some()
    {}
    assert_eq!(
      scoped_sink.table_li,
      vec![TableId::new(0), TableId::new(42)]
    );
    assert_eq!(
      scoped_sink.key_li,
      vec![b"x_logical_meta".to_vec(), row_key(42, b"h1")]
    );

    let mut unscoped_pipe = CdcPipeline::new(
      UnscopedForeignSource {
        keyspace,
        foreign,
        delivered: Cell::new(false),
      },
      KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb"),
      cfg,
    );
    let mut unscoped_sink = CaptureSink {
      table_li: Vec::new(),
      key_li: Vec::new(),
      start_li: Vec::new(),
      acked: false,
    };
    while unscoped_pipe
      .emit(&mut unscoped_sink, TimeoutBudget::empty())
      .await?
      .is_some()
    {}
    assert_eq!(unscoped_sink.table_li, vec![TableId::new(42)]);
    assert_eq!(unscoped_sink.key_li, vec![row_key(42, b"h2")]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv7_89_try_table_id_rejects_corrupt_table_and_shard_keys() -> TestResult {
  let ts = Tso::new(100);
  let non_table = CdcChange::put(b"x_logical_meta".to_vec(), Vec::new(), ts, ts);
  assert_eq!(non_table.try_table_id()?, None);
  assert_eq!(non_table.table_id(), None);

  for bad_key in [
    b"t123".to_vec(),
    b"t12345678z".to_vec(),
    b"s\x0012345678r".to_vec(),
    b"s\x04abcd12345678z".to_vec(),
    b"s\x04abcd1234".to_vec(),
  ] {
    let change = CdcChange::delete(bad_key, ts, ts);
    assert!(matches!(
      change.try_table_id(),
      Err(Error::CorruptLogicalKey)
    ));
    let batch = CdcChangeBatch {
      slot: KeyspaceSlot::Engine(EngineId::PG),
      resolved_ts: ts,
      change_li: vec![change],
    };
    let mut buf = Vec::new();
    assert!(matches!(
      batch.try_write_mutations(&mut buf),
      Err(Error::CorruptLogicalKey)
    ));
    assert!(matches!(
      batch.logical_with(&mut buf, |_| ()),
      Err(Error::CorruptLogicalKey)
    ));
  }
  Ok(())
}

#[test]
fn gv1_31_fetch_enforces_timeout_budget_on_stalled_source() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut pipeline = CdcPipeline::new(
      StallSource,
      keyspace,
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut sink = CaptureSink {
      table_li: Vec::new(),
      key_li: Vec::new(),
      start_li: Vec::new(),
      acked: false,
    };
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(10)), None, None);
    let err = match pipeline.emit(&mut sink, budget).await {
      Err(err) => err,
      Ok(_) => return Err("stalled source emit must time out".into()),
    };
    assert!(matches!(
      err,
      Error::Base(BaseError::Timeout(TimeoutKind::Statement))
    ));
    assert!(sink.table_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
