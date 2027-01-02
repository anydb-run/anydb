//! Integration tests for SO1_06: cert control-plane events, self-service
//! trigger rule management, `trigger_error` inspection/replay, and isolation.

use core::{
  cmp::Reverse,
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::Pin,
  slice::from_ref,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, OUTBOX_SCHEMA, OutboxEntry, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{
  RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, SpiRowCodec, StaticHandleLayout,
  non_unique_index_key, try_encode_spi_key_col,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, DEFAULT_MAX_DEPTH, EventScope, HARD_MAX_DEPTH, TriggerCtx,
};
use anydb_spi_type::{
  Datum, EngineId, EngineMask, IndexId, KeyspaceId, PrincipalId, RowScratch, TenantId,
};
use anydb_store::{KvRelEngine, rel_table_range};
use anydb_tenant::{
  CertEventKind, CertEventPayload, ERR_LOOP_DEPTH_EXCEEDED, Error, RuleArgs, TenantPlane,
};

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

async fn scan_outbox_entries(kv: &MemKvStore, tenant_id: TenantId) -> TestResult<Vec<OutboxEntry>> {
  let (start, end) = rel_table_range(true, &tenant_id.get().to_be_bytes(), OUTBOX_SCHEMA.table_id)?;
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await?;
  let mut scratch = RowScratch::new();
  let mut entries = Vec::with_capacity(pairs.len());
  for pair in pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
    let decoded = SpiRowCodec.decode_row_with_aad(&[], &pair.val, &[], &mut scratch, aad)?;
    entries.push(OutboxEntry::decode(&decoded)?);
  }
  Ok(entries)
}

async fn seed_trigger_error(kv: &MemKvStore, rec: &TriggerErrorRecord) -> TestResult {
  seed_trigger_errors(kv, from_ref(rec)).await
}

async fn seed_trigger_errors(kv: &MemKvStore, recs: &[TriggerErrorRecord]) -> TestResult {
  let rel = KvRelEngine::new(kv.clone());
  for schema in CONTROL_PLANE_SCHEMA_LI {
    rel.register_static_table(schema);
    rel.register_table(schema.to_table_meta());
  }
  let table = rel.table_handle(TRIGGER_ERROR_SCHEMA.table_id)?;
  let fixed8 = matches!(TRIGGER_ERROR_SCHEMA.handle, StaticHandleLayout::IntPk(_));
  let mut txn = kv.begin(None).await?;
  let mut fences = Vec::with_capacity(recs.len());
  let mut idx_bytes = Vec::new();
  for rec in recs {
    let pk = rec.key();
    let shard = pk.shard_key();
    let handle = pk.to_handle();
    let key = table.row_key(&shard, &handle)?.into_vec();
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    rec.encode(&mut builder)?;
    fences.push(kv.shard_fence(&key)?);
    txn.put(key, val)?;

    idx_bytes.clear();
    try_encode_spi_key_col(
      &[Datum::Uint8(rec.tenant_id), Datum::Uint8(rec.occurred_ms)],
      &mut idx_bytes,
    )?;
    let idx_key = non_unique_index_key(
      true,
      shard.as_slice(),
      TRIGGER_ERROR_SCHEMA.table_id,
      IndexId::new(1),
      fixed8,
      (&idx_bytes, handle.as_slice()),
    )?
    .into_vec();
    txn.put(idx_key, Vec::new())?;
  }
  txn.commit(&fences, None).await?;
  Ok(())
}

#[test]
fn cert_event_subscription_sanitized_emit_and_rule_crud() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-a", None)
      .await?;
    let tid = TenantId::new(meta.tenant_id).ok_or("tid")?;
    let caller = session(tid, EngineId::SYS)?;

    let rule = plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/cert/Example.COM.#cert.issued",
        target_fn_path: "/my-cdn/deploy",
        max_attempts: 3,
        base_backoff_ms: 150,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await?;
    assert_eq!(rule.source_prefix, "sys/cert/example.com#cert.issued");
    assert_eq!(rule.target_path, "my-cdn/deploy");
    assert_eq!(rule.max_depth, DEFAULT_MAX_DEPTH);

    assert_eq!(plane.list_rules(tid).await?.len(), 1);
    assert_eq!(plane.get_rule(tid, rule.rule_id).await?, Some(rule.clone()));

    let cert = CertEventPayload {
      tenant_id: tid.get(),
      domain: String::from("Example.COM."),
      cert_version: 2,
      fingerprint_sha256: String::from("A1B2C3D4"),
      not_after_ms: 1_900_000_000_000,
      event_kind: CertEventKind::Issued,
    };
    let staged = plane.emit_cert_event(&caller, &cert, None).await?;
    assert_eq!(staged, 1);

    let entries = scan_outbox_entries(&kv, tid).await?;
    assert_eq!(entries.len(), 1);
    let env = entries[0].decode_envelope()?;
    assert_eq!(env.runner_tenant_id, tid.get());
    assert_eq!(env.source_path, "sys/cert/example.com");
    assert_eq!(env.event_kind, "cert.issued");
    assert_eq!(env.target_module, "my-cdn/deploy");
    let json = String::from_utf8(env.inline_payload)?;
    assert!(json.contains("\"domain\":\"example.com\""));
    assert!(json.contains("\"cert_version\":2"));
    assert!(json.contains("\"fingerprint_sha256\":\"a1b2c3d4\""));
    assert!(json.contains("\"not_after_ms\":1900000000000"));
    assert!(json.contains("\"event_kind\":\"cert.issued\""));
    assert!(!json.contains("key_pem"));
    assert!(!json.contains("key_enc"));
    assert!(!json.contains("PRIVATE KEY"));

    // Self-service toggle and delete clean up rule state.
    assert!(plane.set_rule_enabled(tid, rule.rule_id, false).await?);
    assert_eq!(plane.emit_cert_event(&caller, &cert, None).await?, 0);
    assert!(plane.remove_rule(tid, rule.rule_id).await?);
    assert!(plane.list_rules(tid).await?.is_empty());
    Ok::<(), Box<dyn CoreError>>(())
  }))
}

#[test]
fn cross_tenant_rule_or_emit_rejected_and_dlq_replay_enforces_depth_limits() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let meta_a = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-a", None)
      .await?;
    let meta_b = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-b", None)
      .await?;
    let tid_a = TenantId::new(meta_a.tenant_id).ok_or("tid a")?;
    let tid_b = TenantId::new(meta_b.tenant_id).ok_or("tid b")?;
    let caller_a = session(tid_a, EngineId::SYS)?;
    let caller_b = session(tid_b, EngineId::SYS)?;

    // Cross-tenant target and wildcard cert escalation are rejected before id allocation.
    let cross_tenant_target = format!("tenant/{}/deploy", tid_b.get());
    for (src, dst) in [
      ("sys/cert/example.com", cross_tenant_target.as_str()),
      ("sys/cert/example.com", "@tenant-b/deploy"),
      ("sys/cert/*", "my-cdn/deploy"),
      ("sys/cert/../other", "my-cdn/deploy"),
      ("sys/cert/example.com", "cert/scan"),
    ] {
      let res = plane
        .register_rule(&RuleArgs {
          caller: &caller_a,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::SYS,
          source_pattern: src,
          target_fn_path: dst,
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await;
      let Err(err) = res else {
        return Err("escalated rule must fail".into());
      };
      assert!(matches!(err, Error::InvalidRow(_)));
    }

    // Tenant A cannot emit cert events claiming Tenant B's tenant_id.
    let spoofed = CertEventPayload {
      tenant_id: tid_b.get(),
      domain: String::from("victim.example.com"),
      cert_version: 1,
      fingerprint_sha256: String::from("deadbeef"),
      not_after_ms: 1_900_000_000_000,
      event_kind: CertEventKind::Renewed,
    };
    assert!(matches!(
      plane.emit_cert_event(&caller_a, &spoofed, None).await,
      Err(Error::PermissionDenied)
    ));

    // Valid rule on Tenant A with max_depth=4 (default).
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &caller_a,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/cert/app.example.com#cert.renewed",
        target_fn_path: "/my-cdn/renew",
        max_attempts: 3,
        base_backoff_ms: 200,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await?;

    // Seed two trigger_error rows: one replayable (hop=1), one loop-depth terminal (hop=4).
    let replayable = TriggerErrorRecord {
      error_id: 101,
      tenant_id: tid_a.get(),
      rule_id: rule.rule_id,
      event_id: 5001,
      hop_depth: 1,
      code: 500,
      message: String::from("transient worker timeout"),
      occurred_ms: 10_000,
    };
    let loop_terminal = TriggerErrorRecord {
      error_id: 102,
      tenant_id: tid_a.get(),
      rule_id: rule.rule_id,
      event_id: 5002,
      hop_depth: DEFAULT_MAX_DEPTH,
      code: ERR_LOOP_DEPTH_EXCEEDED,
      message: String::from("LOOP_DEPTH_EXCEEDED"),
      occurred_ms: 10_005,
    };
    let exhausted_depth = TriggerErrorRecord {
      error_id: 103,
      tenant_id: tid_a.get(),
      rule_id: rule.rule_id,
      event_id: 5003,
      hop_depth: HARD_MAX_DEPTH,
      code: 500,
      message: String::from("at hard depth limit"),
      occurred_ms: 10_003,
    };
    seed_trigger_error(&kv, &replayable).await?;
    seed_trigger_error(&kv, &loop_terminal).await?;
    seed_trigger_error(&kv, &exhausted_depth).await?;

    let listed = plane.list_trigger_errors(tid_a, 10).await?;
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].error_id, 102);

    // Tenant B cannot inspect or replay Tenant A's trigger_error rows.
    assert_eq!(plane.get_trigger_error(tid_b, 101).await?, None);
    assert!(matches!(
      plane.replay_trigger_error(&caller_b, 101, None).await,
      Err(Error::NotFound)
    ));

    // Loop-broken or depth-exhausted errors cannot be replayed past TriggerCtx ceiling.
    assert!(matches!(
      plane.replay_trigger_error(&caller_a, 102, None).await,
      Err(Error::InvalidRow(_))
    ));
    assert!(matches!(
      plane.replay_trigger_error(&caller_a, 103, None).await,
      Err(Error::InvalidRow(_))
    ));

    // Replayable error enqueues a fresh OutboxEntry with incremented hop_depth and deletes DLQ row.
    let replayed_event_id = plane
      .replay_trigger_error(&caller_a, 101, Some(b"{\"replay\":true}"))
      .await?;
    assert!(plane.get_trigger_error(tid_a, 101).await?.is_none());
    let outbox = scan_outbox_entries(&kv, tid_a).await?;
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].event_id, replayed_event_id);
    assert_eq!(outbox[0].hop_depth, 2);
    let env = outbox[0].decode_envelope()?;
    assert_eq!(env.source_path, "sys/cert/app.example.com");
    assert_eq!(env.event_kind, "cert.renewed");
    assert_eq!(env.inline_payload, b"{\"replay\":true}");
    Ok::<(), Box<dyn CoreError>>(())
  }))
}

#[test]
fn list_trigger_errors_reverse_index_scan_matches_top_k() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-topk", None)
      .await?;
    let tid = TenantId::new(meta.tenant_id).ok_or("tid")?;

    let total = 20_000_usize;
    let mut rows = Vec::with_capacity(total);
    for idx in 0..total {
      let idx64 = u64::try_from(idx).map_err(|_| "idx overflow")?;
      let error_id = idx64 + 1;
      let occurred_ms = (idx64 % 1000) * 10;
      rows.push(TriggerErrorRecord {
        error_id,
        tenant_id: tid.get(),
        rule_id: 1,
        event_id: error_id,
        hop_depth: 1,
        code: 500,
        message: format!("error-{error_id}"),
        occurred_ms,
      });
    }
    seed_trigger_errors(&kv, &rows).await?;

    let mut expected = rows.clone();
    expected.sort_unstable_by_key(|row| Reverse((row.occurred_ms, row.error_id)));
    expected.truncate(10);

    let listed = plane.list_trigger_errors(tid, 10).await?;
    assert_eq!(listed, expected);
    Ok::<(), Box<dyn CoreError>>(())
  }))
}

#[test]
fn cert_event_occurrence_ids_distinguish_xor_pair() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-cert", None)
      .await?;
    let tid = TenantId::new(meta.tenant_id).ok_or("tid")?;
    let caller = session(tid, EngineId::SYS)?;

    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/cert/collision.example.com#cert.issued",
        target_fn_path: "/my-cdn/deploy",
        max_attempts: 3,
        base_backoff_ms: 150,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await?;

    let mut cert = CertEventPayload {
      tenant_id: tid.get(),
      domain: String::from("collision.example.com"),
      cert_version: 2,
      fingerprint_sha256: String::from("a1b2c3d4"),
      not_after_ms: 1_900_000_000_000,
      event_kind: CertEventKind::Issued,
    };
    plane.set_clock_ms(Some(100));
    assert_eq!(plane.emit_cert_event(&caller, &cert, None).await?, 1);
    cert.cert_version = 3;
    plane.set_clock_ms(Some(101));
    assert_eq!(plane.emit_cert_event(&caller, &cert, None).await?, 1);

    let entries = scan_outbox_entries(&kv, tid).await?;
    assert_eq!(entries.len(), 2);
    let first = entries[0].decode_envelope()?.trace_id;
    let second = entries[1].decode_envelope()?.trace_id;
    assert_ne!(first, second);
    assert!(first > 0 && second > 0);
    Ok::<(), Box<dyn CoreError>>(())
  }))
}
