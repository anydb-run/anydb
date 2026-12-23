//! Trait-only contract conformance checks for `anydb_spi_proto`.

use anydb_spi_proto::{
  DestroyHost, EventEmitSpi, EventStageReq, EventTxnSink, ProtoEvent, ProtoEventEmitter,
  ServerModuleSet,
};
use anydb_spi_tenant::{EventInput, HARD_MAX_DEPTH, MAX_INLINE_PAYLOAD_BYTE, TriggerCtx};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, TenantId};
use ihash::{HashSet, HashSetExt};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

/// Verifies engine membership and descriptor/schema aggregation on [`ServerModuleSet`].
pub fn check_server_module_set<S>(
  set: &S,
  present: EngineId,
  absent: EngineId,
  expected_desc_cnt: usize,
  expected_schema_cnt: usize,
) -> Result<(), Box<str>>
where
  S: ServerModuleSet,
{
  check(
    set.contains_engine(present),
    "module set must report present engine",
  )?;
  check(
    !set.contains_engine(absent),
    "module set must not report absent engine",
  )?;

  let desc_li = set.desc_li();
  let mut collected_desc_li = Vec::new();
  set.collect_desc(&mut collected_desc_li);
  check(
    desc_li.len() == expected_desc_cnt,
    "desc_li count did not match expectation",
  )?;
  check(
    desc_li == collected_desc_li,
    "desc_li must match collect_desc output",
  )?;
  check(
    desc_li.iter().any(|desc| desc.engine == present),
    "desc_li must include present engine descriptor",
  )?;

  let mut engine_set = HashSet::with_capacity(desc_li.len());
  let mut port_set = HashSet::with_capacity(desc_li.len());
  for desc in &desc_li {
    check(
      engine_set.insert(desc.engine.get()),
      "duplicate EngineId detected in ServerModuleSet",
    )?;
    if desc.default_port != 0 {
      check(
        port_set.insert(desc.default_port),
        "duplicate default_port detected in ServerModuleSet",
      )?;
    }
  }

  let schema_li = set.static_schema_li();
  let mut collected_schema_li = Vec::new();
  set.collect_static_schema(&mut collected_schema_li);
  check(
    schema_li.len() == expected_schema_cnt,
    "static_schema_li count did not match expectation",
  )?;
  check(
    schema_li.len() == collected_schema_li.len(),
    "static_schema_li length must match collect_static_schema output",
  )?;
  let mut table_id_set = HashSet::with_capacity(schema_li.len());
  for schema in &schema_li {
    check(
      table_id_set.insert(schema.table_id.get()),
      "duplicate static TableId detected in ServerModuleSet",
    )?;
  }
  Ok(())
}

/// Verifies deadline enforcement, prepare/finish sequencing, and finish idempotency on [`DestroyHost`].
pub async fn check_destroy_host<H>(
  host: &mut H,
  tenant_id: TenantId,
  db_id: DatabaseId,
  deadline_ms: DeadlineMs,
) -> Result<u64, Box<str>>
where
  H: DestroyHost,
{
  check(
    host
      .prepare_destroy(tenant_id, db_id, DeadlineMs::new(0))
      .await
      .is_err(),
    "prepare_destroy with zero deadline must fail",
  )?;
  let token = host
    .prepare_destroy(tenant_id, db_id, deadline_ms)
    .await
    .map_err(|err| Box::<str>::from(format!("prepare_destroy failed: {err}")))?;
  check(
    host
      .finish_destroy(tenant_id, db_id, token, DeadlineMs::new(0))
      .await
      .is_err(),
    "finish_destroy with zero deadline must fail",
  )?;
  host
    .finish_destroy(tenant_id, db_id, token, deadline_ms)
    .await
    .map_err(|err| Box::<str>::from(format!("finish_destroy failed: {err}")))?;
  host
    .finish_destroy(tenant_id, db_id, token, deadline_ms)
    .await
    .map_err(|err| Box::<str>::from(format!("idempotent finish_destroy failed: {err}")))?;
  Ok(token)
}

/// Verifies sequential emission of valid protocol events on [`ProtoEventEmitter`].
pub async fn check_proto_event_emitter<E>(
  emitter: &mut E,
  event: ProtoEvent,
) -> Result<(), Box<str>>
where
  E: ProtoEventEmitter,
{
  let traced = event.clone().with_trace_id(event.trace_id.wrapping_add(1));
  emitter
    .emit(event)
    .await
    .map_err(|err| Box::<str>::from(format!("first emit failed: {err}")))?;
  emitter
    .emit(traced)
    .await
    .map_err(|err| Box::<str>::from(format!("second emit failed: {err}")))?;
  Ok(())
}

/// Verifies rule lookup, inline and truncated staging, and hop-limit checks on [`EventEmitSpi`].
pub fn check_event_emit_spi<E, S>(
  emitter: &E,
  sink: &mut S,
  present_tenant: TenantId,
  absent_tenant: TenantId,
  sample_input: &EventInput,
) -> Result<(), Box<str>>
where
  E: EventEmitSpi,
  S: EventTxnSink,
{
  let engine_id = sample_input.engine_id;
  let is_sys = engine_id.get() == EngineId::SYS.get();
  check(
    !emitter.has_rules(absent_tenant, engine_id, is_sys),
    "has_rules must return false when no rule is registered",
  )?;
  check(
    emitter.has_rules(present_tenant, engine_id, is_sys),
    "has_rules must return true for configured rule tuple",
  )?;

  let inline_input = EventInput {
    engine_id,
    source_path: sample_input.source_path.clone(),
    event_kind: sample_input.event_kind.clone(),
    payload: b"inline-body".to_vec(),
  };
  let root_ctx = TriggerCtx::new(42);

  let absent_req = EventStageReq {
    origin_tenant_id: absent_tenant,
    occurred_ms: 10,
    input: &inline_input,
  };
  let absent_staged = emitter
    .stage_in_txn(sink, &root_ctx, &absent_req)
    .map_err(|err| Box::<str>::from(format!("absent stage_in_txn failed: {err}")))?;
  check(absent_staged == 0, "absent tenant must stage zero events")?;

  let inline_req = EventStageReq {
    origin_tenant_id: present_tenant,
    occurred_ms: 11,
    input: &inline_input,
  };
  let inline_staged = emitter
    .stage_in_txn(sink, &root_ctx, &inline_req)
    .map_err(|err| Box::<str>::from(format!("inline stage_in_txn failed: {err}")))?;
  check(inline_staged >= 1, "inline event must stage at least one row")?;

  let large_input = EventInput {
    engine_id,
    source_path: sample_input.source_path.clone(),
    event_kind: sample_input.event_kind.clone(),
    payload: vec![0xabu8; MAX_INLINE_PAYLOAD_BYTE + 256],
  };
  let large_req = EventStageReq {
    origin_tenant_id: present_tenant,
    occurred_ms: 12,
    input: &large_input,
  };
  let large_staged = emitter
    .stage_in_txn(sink, &root_ctx, &large_req)
    .map_err(|err| Box::<str>::from(format!("large stage_in_txn failed: {err}")))?;
  check(
    large_staged >= 1,
    "oversized payload must truncate and stage cleanly",
  )?;

  let exhausted_ctx = TriggerCtx {
    trace_id: 42,
    hop_depth: HARD_MAX_DEPTH,
  };
  check(
    emitter
      .stage_in_txn(sink, &exhausted_ctx, &inline_req)
      .is_err(),
    "stage_in_txn must reject trigger context at HARD_MAX_DEPTH",
  )?;
  Ok(())
}
