//! Trait-only contract conformance checks for `anydb_spi_proto`.

use anydb_spi_proto::{DestroyHost, EventEmitSpi, ProtoEvent, ServerModuleSet};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, TenantId};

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

/// Verifies sequential emission of valid protocol events on [`EventEmitSpi`].
pub async fn check_event_emit<E>(emitter: &mut E, event: ProtoEvent) -> Result<(), Box<str>>
where
  E: EventEmitSpi,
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
