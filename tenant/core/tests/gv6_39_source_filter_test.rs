//! Targeted regression tests for `GV6_39`: structured `SourceFilter` routing,
//! strict `s3k/` validation, collision-free event/error IDs, and `ELOC` payload locators.

use core::{
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{CONTROL_PLANE_SCHEMA_LI, OUTBOX_SCHEMA, OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{AuthSession, CapMask, EventInputRef, EventScope, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceId, PrincipalId, RowScratch, TenantId};
use anydb_store::{KvRelEngine, rel_table_range};
use anydb_tenant::{Error, RuleArgs, TenantPlane};

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

#[derive(Default)]
struct CaptureSink {
  pairs: Vec<(Vec<u8>, Vec<u8>)>,
}

impl EventTxnSink for CaptureSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.pairs.push((key, value));
    Ok(())
  }
}

fn session(tenant_id: TenantId, engine_id: EngineId) -> TestResult<AuthSession> {
  Ok(AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(1).ok_or("non-zero principal")?,
    engine_id,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  })
}

fn decode_staged_outbox(sink: &CaptureSink) -> TestResult<Vec<OutboxEntry>> {
  let mut scratch = RowScratch::new();
  let mut out = Vec::with_capacity(sink.pairs.len());
  for (key, val) in &sink.pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), key);
    let decoded = SpiRowCodec.decode_row_with_aad(&[], val, &[], &mut scratch, aad)?;
    out.push(OutboxEntry::decode(&decoded)?);
  }
  Ok(out)
}

#[test]
fn gv6_39_rejects_malformed_s3k_rules_and_handles_binary_delimiters() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv6-s3k", None)
      .await?;
    let tid = TenantId::new(meta.tenant_id).ok_or("tid")?;
    let caller = session(tid, EngineId::S3)?;

    // Malformed `s3k/` patterns that previously slipped past `validate.rs:194` must fail closed.
    for bad_s3k in [
      "s3k/",
      "s3k/bkt",
      "s3k/bkt#evil/61:62#put",
      "s3k/bkt/6:62#put",
      "s3k/bkt/zz:62#put",
      "s3k/bkt/61:62#",
      "s3k/bkt/61:62#put#extra",
      "s3k/bkt/61:62#put/slash",
      "s3k/bkt/6162#put",
    ] {
      let res = plane
        .register_rule(&RuleArgs {
          caller: &caller,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::S3,
          source_pattern: bad_s3k,
          target_fn_path: "/ops/handle",
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await;
      assert!(
        matches!(res, Err(Error::InvalidRow(_))),
        "malformed s3k rule `{bad_s3k}` must be rejected"
      );
    }

    // Hex-encoded `#`, `:`, `//`, and `\0` in object key prefix/suffix match bijectively.
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3k/assets/6123622f:2e6a7067#PUT",
        target_fn_path: "/ops/photos",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await?;
    assert_eq!(rule.source_prefix, "s3k/assets/6123622f:2e6a7067#PUT");
    plane.prepare_tenant(tid).await?;

    let mut sink = CaptureSink::default();
    let matched = plane.stage_in_txn(
      &mut sink,
      &TriggerCtx::new(7),
      &EventStageReq {
        origin_tenant_id: tid,
        occurred_ms: 100,
        occurrence_id: 1,
        input: EventInputRef {
          engine_id: EngineId::S3,
          source_path: "s3/assets/a#b/nested:file.jpg",
          event_kind: "put",
          payload: b"ok",
        },
      },
    )?;
    assert_eq!(matched, 1);

    let mut wrong_bucket_sink = CaptureSink::default();
    let miss = plane.stage_in_txn(
      &mut wrong_bucket_sink,
      &TriggerCtx::new(8),
      &EventStageReq {
        origin_tenant_id: tid,
        occurred_ms: 100,
        occurrence_id: 2,
        input: EventInputRef {
          engine_id: EngineId::S3,
          source_path: "s3/assets-other/a#b/nested:file.jpg",
          event_kind: "put",
          payload: b"ok",
        },
      },
    )?;
    assert_eq!(miss, 0);

    // Oversized payload uses canonical `ELOC` locator frame instead of 8-byte `hash64`.
    let big_payload = vec![0x5a_u8; 20_000];
    let mut big_sink = CaptureSink::default();
    let staged_big = plane.stage_in_txn(
      &mut big_sink,
      &TriggerCtx::new(9),
      &EventStageReq {
        origin_tenant_id: tid,
        occurred_ms: 200,
        occurrence_id: 3,
        input: EventInputRef {
          engine_id: EngineId::S3,
          source_path: "s3/assets/a#b/big.jpg",
          event_kind: "put",
          payload: &big_payload,
        },
      },
    )?;
    assert_eq!(staged_big, 1);
    let entries = decode_staged_outbox(&big_sink)?;
    assert_eq!(entries.len(), 1);
    let env = entries[0].decode_envelope()?;
    assert!(entries[0].truncated);
    assert!(env.inline_payload.is_empty());
    assert!(env.locator.starts_with(b"ELOC\x01"));
    assert!(env.locator.len() > 32);

    // Replay of an S3 dead-letter error preserves S3 engine_id and decoded prefix path without `#` truncation.
    let rel = KvRelEngine::new(kv.clone());
    for schema in CONTROL_PLANE_SCHEMA_LI {
      rel.register_static_table(schema);
      rel.register_table(schema.to_table_meta());
    }
    let table = rel.table_handle(TriggerErrorRecord::TABLE)?;
    let err_rec = TriggerErrorRecord {
      error_id: 777,
      tenant_id: tid.get(),
      rule_id: rule.rule_id,
      event_id: 99,
      hop_depth: 1,
      code: 500,
      message: String::from("transient"),
      occurred_ms: 250,
    };
    let pk = err_rec.key();
    let key = table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec();
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &key);
    err_rec.encode(&mut RowBuilder::new_with_aad(&mut val, aad))?;
    let mut txn = kv.begin(None).await?;
    let fence = kv.shard_fence(&key)?;
    txn.put(key, val)?;
    txn.commit(&[fence], None).await?;

    let replayed_id = plane.replay_trigger_error(&caller, 777, None).await?;
    let (start, end) = rel_table_range(true, &tid.get().to_be_bytes(), OUTBOX_SCHEMA.table_id)?;
    let rows = kv
      .scan(&KeyRange::forward(start, end, 16), None, None)
      .await?;
    assert_eq!(rows.len(), 1);
    let mut scratch = RowScratch::new();
    let row_aad = RowKeyAad::new(KeyspaceId::default(), &rows[0].key);
    let raw_row = SpiRowCodec.decode_row_with_aad(&[], &rows[0].val, &[], &mut scratch, row_aad)?;
    let replayed_entry = OutboxEntry::decode(&raw_row)?;
    assert_eq!(replayed_entry.event_id, replayed_id);
    let replayed_env = replayed_entry.decode_envelope()?;
    assert_eq!(replayed_env.engine_id, EngineId::S3.get());
    assert_eq!(replayed_env.source_path, "s3/assets/a#b/");
    assert_eq!(replayed_env.event_kind, "PUT");
    Ok::<(), Box<dyn CoreError>>(())
  }))
}
