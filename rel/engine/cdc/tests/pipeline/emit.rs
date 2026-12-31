//! Sink emission, oversized frame streaming and watermark ack tests.

use std::{cell::Cell, error};

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcPipeline, Error, LogicalBatch, LogicalMutation, MutationChange,
  PipelineCfg, ReplSinkSpi, Result as CdcResult, hlc_to_tso,
};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KvErr, KvStore, KvTxn};
use anydb_spi_type::{CommitTs, DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::{
  CollectSink, EmptySource, TestResult,
  support::{commit_put, commit_tso, default_store, row_key},
};

#[test]
fn emit_forwards_ordered_logical_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let local = row_key(b"emit-local");
    commit_put(&store, &local, b"v").await?;

    let mut pipeline = CdcPipeline::new(
      cluster.store(),
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut sink = CollectSink {
      key_li: Vec::new(),
      ts_li: Vec::new(),
    };
    while let Some((_ts, _frame)) = pipeline.emit(&mut sink, TimeoutBudget::empty()).await? {}
    assert_eq!(sink.key_li, vec![local]);
    assert!(sink.ts_li.windows(2).all(|pair| pair[0] <= pair[1]));

    let abort = pipeline.abort_token();
    assert!(!abort.is_aborted());
    pipeline.abort();
    assert!(abort.is_aborted());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Sink whose frame borrows the sink itself, proving the pipeline borrow ends.
struct BorrowSink {
  data: Vec<u8>,
}

impl ReplSinkSpi for BorrowSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = &'a [u8];

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    Ok(Some(self.data.as_slice()))
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    Ok(())
  }
}

/// Sink bound to another engine so the slot guard is exercised.
struct MariaSink;

impl ReplSinkSpi for MariaSink {
  const ENGINE: EngineId = EngineId::MARIADB;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    Ok(None)
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    Ok(())
  }
}

/// Sink recording the confirmed watermark handed to `ack_watermark`.
struct AckSink {
  confirmed: Option<Tso>,
}

impl ReplSinkSpi for AckSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    Ok(None)
  }

  async fn ack_watermark(&mut self, confirmed_ts: CommitTs) -> CdcResult<()> {
    self.confirmed = Some(hlc_to_tso(confirmed_ts.get()).unwrap());
    Ok(())
  }
}

#[test]
fn a_single_frame_above_the_spill_cap_is_streamed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let mut txn = store.begin(None).await?;
    let mut fence_li = Vec::with_capacity(5);
    for idx in 0..5_u8 {
      let key = row_key(&[idx]);
      fence_li.push(store.shard_fence(&key)?);
      txn.put(key, b"v".to_vec())?;
    }
    let commit_ts = commit_tso(txn.commit(&fence_li, None).await?.commit_ts);
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);

    let first = pipeline.poll().await?;
    assert_eq!(first.len(), 2);
    assert_eq!(first.resolved_ts, Tso::ZERO);
    let second = pipeline.poll().await?;
    assert_eq!(second.len(), 2);
    assert_eq!(second.resolved_ts, Tso::ZERO);
    let third = pipeline.poll().await?;
    assert_eq!(third.len(), 1);
    assert_eq!(third.resolved_ts, commit_ts);
    assert!(pipeline.poll().await?.is_empty());
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn a_frame_above_the_spill_cap_makes_progress_every_poll() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    for idx in 0..3_u8 {
      commit_put(&store, &row_key(&[idx]), b"v").await?;
    }
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);
    let mut emitted = 0_usize;
    let mut prev_ts = Tso::ZERO;
    loop {
      let batch = pipeline.poll().await?;
      assert!(batch.resolved_ts >= prev_ts);
      prev_ts = batch.resolved_ts;
      if batch.is_empty() {
        break;
      }
      emitted += batch.len();
    }
    assert_eq!(emitted, 3);
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn emit_rejects_a_control_plane_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_cluster, store) = default_store();
    let cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::ZERO);
    let mut pipeline = CdcPipeline::new(EmptySource, store.codec().clone(), cfg);
    assert_eq!(pipeline.engine(), None);
    let mut sink = CollectSink {
      key_li: Vec::new(),
      ts_li: Vec::new(),
    };
    assert!(matches!(
      pipeline.emit(&mut sink, TimeoutBudget::empty()).await,
      Err(Error::SysSlotForSink)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn emit_rejects_a_sink_of_another_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_cluster, store) = default_store();
    let mut pipeline = CdcPipeline::new(
      EmptySource,
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let abort = pipeline.abort_token();
    assert!(matches!(
      pipeline
        .emit_with(&mut MariaSink, TimeoutBudget::empty(), &abort)
        .await,
      Err(Error::SlotEngineMismatch {
        pipeline: EngineId::PG,
        sink: EngineId::MARIADB
      })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn emitted_frame_borrows_only_the_sink() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    commit_put(&store, &row_key(b"first"), b"1").await?;
    let mut pipeline = CdcPipeline::new(
      cluster.store(),
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut sink_a = BorrowSink {
      data: b"first".to_vec(),
    };
    let mut sink_b = BorrowSink {
      data: b"second".to_vec(),
    };
    let (_, frame_a) = pipeline
      .emit(&mut sink_a, TimeoutBudget::empty())
      .await?
      .ok_or("first frame")?;
    let _ = pipeline.resolved_ts();
    commit_put(&store, &row_key(b"second"), b"2").await?;
    let (_, frame_b) = pipeline
      .emit(&mut sink_b, TimeoutBudget::empty())
      .await?
      .ok_or("second frame")?;
    assert_eq!(frame_a, Some(b"first".as_slice()));
    assert_eq!(frame_b, Some(b"second".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn emitted_watermark_is_acknowledged_to_the_sink() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    commit_put(&store, &row_key(b"ack"), b"v").await?;
    let mut pipeline = CdcPipeline::new(
      cluster.store(),
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut sink = AckSink { confirmed: None };
    let (watermark, _) = pipeline
      .emit(&mut sink, TimeoutBudget::empty())
      .await?
      .ok_or("emitted batch")?;
    pipeline
      .ack_watermark(&mut sink, TimeoutBudget::empty(), &pipeline.abort_token())
      .await?;
    assert_eq!(sink.confirmed, Some(watermark));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

struct InvalidEventSource {
  keyspace: KeyspaceCodec,
  op: CdcOp,
  val: Option<Vec<u8>>,
}

impl CdcSource for InvalidEventSource {
  async fn poll_cdc(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let ev = CdcEvent {
      start_ts: HlcTs::new(30, 0),
      commit_ts: HlcTs::new(30, 0),
      seq: 1,
      txn_source: 0,
      op: self.op,
      key: self.keyspace.pack_key(b"bad"),
      val: self.val.clone(),
    };
    let next_cursor = ev.cursor();
    Ok(CdcPage {
      event_li: vec![ev],
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn invalid_kv_cdc_op_value_pairs_are_rejected_without_silent_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");

    let mut put_no_val = CdcPipeline::new(
      InvalidEventSource {
        keyspace: keyspace.clone(),
        op: CdcOp::Put,
        val: None,
      },
      keyspace.clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    assert!(matches!(
      put_no_val.poll().await,
      Err(Error::InboundPutWithoutValue)
    ));

    let mut del_with_val = CdcPipeline::new(
      InvalidEventSource {
        keyspace: keyspace.clone(),
        op: CdcOp::Delete,
        val: Some(b"extra".to_vec()),
      },
      keyspace,
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    assert!(matches!(
      del_with_val.poll().await,
      Err(Error::InboundDeleteWithValue)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn logical_with_reuses_buffer_across_1000_batches_without_reallocation() -> TestResult {
  let batches: Vec<CdcChangeBatch> = (1..=1000_u64)
    .map(|seq| {
      let ts = Tso::new(seq);
      CdcChangeBatch {
        slot: KeyspaceSlot::Engine(EngineId::PG),
        resolved_ts: ts,
        change_li: vec![
          CdcChange::put(format!("k{seq}").into_bytes(), b"val".to_vec(), ts, ts),
          CdcChange::delete(format!("d{seq}").into_bytes(), ts, ts),
        ],
      }
    })
    .collect();

  let mut buf: Vec<LogicalMutation<'_>> = Vec::with_capacity(4);
  let initial_ptr = buf.as_ptr().addr();
  let initial_cap = buf.capacity();
  let mut observed_cnt = 0_usize;

  for (idx, batch) in batches.iter().enumerate() {
    batch.logical_with(&mut buf, |logical| {
      assert_eq!(logical.engine, EngineId::PG);
      assert_eq!(logical.mutation_li.len(), 2);
      assert_eq!(logical.mutation_li[0].change, MutationChange::Put(b"val"));
      assert_eq!(logical.mutation_li[1].change, MutationChange::Delete);
      observed_cnt += logical.mutation_li.len();
    })?;
    assert!(
      buf.is_empty(),
      "batch {idx}: buf must be cleared after logical_with"
    );
    assert_eq!(
      buf.as_ptr().addr(),
      initial_ptr,
      "batch {idx}: buf pointer reallocated"
    );
    assert_eq!(
      buf.capacity(),
      initial_cap,
      "batch {idx}: buf capacity grew"
    );
  }
  assert_eq!(observed_cnt, 2000);
  Ok(())
}

#[test]
fn rv42_02_logical_projection_clears_empty_and_rejected_batches() -> TestResult {
  let ts = Tso::new(42);
  let batch = |slot, change_li| CdcChangeBatch {
    slot,
    resolved_ts: ts,
    change_li,
  };
  let pg = KeyspaceSlot::Engine(EngineId::PG);
  let data = batch(
    pg,
    vec![
      CdcChange::put(b"a".to_vec(), b"v".to_vec(), ts, ts),
      CdcChange::put(b"b".to_vec(), Vec::new(), ts, ts),
      CdcChange::delete(b"c".to_vec(), ts, ts),
    ],
  );
  let empty = batch(pg, Vec::new());
  let sys = batch(KeyspaceSlot::Sys, Vec::new());
  let mut buf = Vec::new();
  data.write_mutations(&mut buf);
  let cap = buf.capacity();
  for _ in 0..2 {
    data.logical_with(&mut buf, |logical| {
      let row = logical.mutation_li;
      assert_eq!(row.len(), 3);
      assert_eq!(
        (row[0].key, row[0].change),
        (&b"a"[..], MutationChange::Put(b"v"))
      );
      assert_eq!(
        (row[1].key, row[1].change),
        (&b"b"[..], MutationChange::Put(b""))
      );
      assert_eq!(
        (row[2].key, row[2].change),
        (&b"c"[..], MutationChange::Delete)
      );
    })?;
    assert!(buf.is_empty());
    empty.logical_with(&mut buf, |logical| assert!(logical.mutation_li.is_empty()))?;
    data.write_mutations(&mut buf);
    assert!(matches!(
      sys.logical_with(&mut buf, |_| ()),
      Err(Error::SysSlotForSink)
    ));
    assert!(buf.is_empty());
    assert_eq!(buf.capacity(), cap);
  }
  Ok(())
}

struct ThousandBatchSource {
  keyspace: KeyspaceCodec,
  remaining: Cell<u64>,
}

impl CdcSource for ThousandBatchSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let rem = self.remaining.get();
    if rem == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let next_ms = 1001_u64.saturating_sub(rem);
    self.remaining.set(rem - 1);
    let ev = CdcEvent {
      start_ts: HlcTs::new(next_ms, 0),
      commit_ts: HlcTs::new(next_ms, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: self.keyspace.pack_key(&next_ms.to_be_bytes()),
      val: Some(b"ok".to_vec()),
    };
    let next_cursor = ev.cursor();
    Ok(CdcPage {
      event_li: vec![ev],
      next_cursor,
      has_more: rem > 1,
    })
  }
}

#[test]
fn emit_streams_1000_batches_in_timestamp_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 1;
    cfg.old_value = false;
    let mut pipeline = CdcPipeline::new(
      ThousandBatchSource {
        keyspace: keyspace.clone(),
        remaining: Cell::new(1000),
      },
      keyspace,
      cfg,
    );
    let mut sink = CollectSink {
      key_li: Vec::new(),
      ts_li: Vec::new(),
    };
    while let Some((_ts, _frame)) = pipeline.emit(&mut sink, TimeoutBudget::empty()).await? {}
    assert_eq!(sink.key_li.len(), 1000);
    assert_eq!(sink.ts_li.len(), 1000);
    assert!(sink.ts_li.windows(2).all(|pair| pair[0] < pair[1]));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
