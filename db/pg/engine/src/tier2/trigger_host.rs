//! Trigger host adapter and row bridge helpers.

use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, ShardKey};
use anydb_spi_tenant::{
  DEFAULT_MAX_DEPTH, MAX_INLINE_PAYLOAD_BYTE, SessionIdentity, TenantPlaneSpi,
  TriggerCtx as SpiTriggerCtx,
};
use anydb_spi_type::{EngineId, KeyspaceId, TenantId};
use jsonb_doc::write_escaped_json_str;

use super::*;
use crate::sql::cold_boxed;

/// Tenant event error code for loop depth exceeded (matching `tenant/core`).
const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

/// Extracts the host failure from one trigger-runner failure.
pub(crate) fn trigger_host_error(err: TriggerError<Tier2Error>) -> Tier2Error {
  match err {
    TriggerError::Host(err) => err,
    // The trigger engine already classifies its faults, so the SQLSTATE of a
    // recursion or cancellation failure must reach the client unchanged.
    TriggerError::Engine(err) => Tier2Error::sql(err.sqlstate(), err.to_string()),
  }
}

/// Host bridging trigger dispatch to compiled PL/pgSQL functions and SQL execution.
pub(crate) struct TriggerHostImpl<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  /// Owning tier-2 state, resolving trigger functions through its index.
  pub(crate) state: &'a Tier2State<B>,
  /// Transactional SQL host.
  pub(crate) host: &'a mut EmbedRoutineHost<B, P>,
  /// Target relation metadata.
  pub(crate) meta: &'a TableMeta,
  /// Number of trigger functions invoked.
  pub(crate) fired: u64,
  /// Shared read-only `OLD TABLE` transition source for the active phase.
  pub(crate) transition_old: Option<Rc<SharedTransitionSource>>,
  /// Shared read-only `NEW TABLE` transition source for the active phase.
  pub(crate) transition_new: Option<Rc<SharedTransitionSource>>,
  /// Whether an outer phase guard owns clearing mounted transition tables.
  pub(crate) phase_mounted: bool,
  /// Cooperative cancellation token of the statement.
  pub(crate) abort: Option<AbortToken>,
  /// Deadline budget of the statement.
  pub(crate) budget: TimeoutBudget,
}

/// Scoped invoker state of one trigger invocation.
///
/// The guard owns transient mutations of the routine host: the
/// `SECURITY DEFINER` identity switch and (when not managed by an outer phase
/// guard) the mounted transition-table aliases. [`Drop`] always undoes them, so
/// cancelling or unwinding restores the invoker state cleanly.
struct InvokerGuard<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  /// Leased routine host the guarded invocation runs against.
  host: &'a mut EmbedRoutineHost<B, P>,
  /// Saved invoker identity of an active definer switch.
  saved: Option<(SessionIdentity, bool)>,
  /// Whether this guard must clear mounted transition tables on drop.
  unmount_on_drop: bool,
}

/// Transition table view passed into [`InvokerGuard::enter`].
struct SharedTransitionView<'a, S: TransitionSpill> {
  meta: &'a TableMeta,
  transition: Option<&'a TransitionTable<'a, S>>,
  old_src: Option<&'a Rc<SharedTransitionSource>>,
  new_src: Option<&'a Rc<SharedTransitionSource>>,
  phase_mounted: bool,
}

impl<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> InvokerGuard<'a, B, P> {
  /// Mounts the shared transition-table views and enters a definer routine's owner.
  async fn enter<S: TransitionSpill>(
    host: &'a mut EmbedRoutineHost<B, P>,
    view: SharedTransitionView<'_, S>,
    func: &CompiledFunction,
    sig_text: &str,
    budget: TimeoutBudget,
  ) -> Result<Self, Tier2Error> {
    let mut guard = Self {
      host,
      saved: None,
      unmount_on_drop: false,
    };
    guard.sync_transition_li(
      view.meta,
      view.transition,
      view.old_src,
      view.new_src,
      view.phase_mounted,
    );
    if func.security_definer {
      let saved = (
        guard.host.auth.borrow().clone(),
        guard.host.bypass_rls.get(),
      );
      let engine = Rc::clone(&guard.host.engine);
      let stmt_now_micro = guard.host.stmt_now_micro;
      let (auth, bypass) =
        definer_identity(engine.as_ref(), &saved.0, sig_text, stmt_now_micro, budget)
          .await
          .map_err(|diag| Tier2Error::sql(diag.sqlstate, diag.message))?;
      guard.saved = Some(saved);
      guard.host.switch_identity(&auth, bypass);
    }
    Ok(guard)
  }

  /// Syncs mounted transition-table aliases to the active trigger using shared
  /// O(1) `Rc<SharedTransitionSource>` views without draining rows.
  fn sync_transition_li<S: TransitionSpill>(
    &mut self,
    meta: &TableMeta,
    transition: Option<&TransitionTable<'_, S>>,
    old_src: Option<&Rc<SharedTransitionSource>>,
    new_src: Option<&Rc<SharedTransitionSource>>,
    phase_mounted: bool,
  ) {
    let old_pair = transition.and_then(|tbl| tbl.old_alias()).zip(old_src);
    let new_pair = transition.and_then(|tbl| tbl.new_alias()).zip(new_src);
    self.host.sync_transition_table_li(meta, old_pair, new_pair);
    if !phase_mounted && (old_pair.is_some() || new_pair.is_some()) {
      self.unmount_on_drop = true;
    }
  }

  /// Exclusive access to the leased host during the guarded invocation.
  fn host(&self) -> &EmbedRoutineHost<B, P> {
    self.host
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Drop for InvokerGuard<'_, B, P> {
  fn drop(&mut self) {
    if self.unmount_on_drop {
      self.host.clear_transition_table_li();
    }
    if let Some((auth, bypass)) = self.saved.take() {
      self.host.switch_identity(&auth, bypass);
    }
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> TriggerHostImpl<'_, B, P> {
  /// Builds the read-only `TG_*` context of one trigger invocation.
  fn trigger_ctx(&self, trigger: &TriggerMeta, event: Event) -> TriggerCtx {
    let schema = self
      .host
      .engine
      .catalog
      .dir
      .borrow()
      .schema_by_id(self.meta.org_id, self.meta.db_id, self.meta.schema_id)
      .map_or_else(String::new, |entry| entry.name.to_string());
    let when = match trigger.timing {
      Timing::Before => "BEFORE",
      Timing::After => "AFTER",
      Timing::InsteadOf => "INSTEAD OF",
    };
    let level = match trigger.level {
      Level::Row => "ROW",
      Level::Statement => "STATEMENT",
    };
    let arg_li: Vec<String> = trigger
      .arg_li
      .iter()
      .map(|raw| decode_arg(raw.as_str()))
      .collect();
    TriggerCtx {
      name: trigger.name.as_str().to_owned(),
      when,
      level,
      op: event_keyword(event),
      relid: self.meta.pg_oid,
      table_name: self.meta.name.as_str().to_owned(),
      table_schema: schema,
      arg_li,
    }
  }

  /// Stages an async `anydb.invoke('/path')` outbox item inside the active SQL transaction.
  async fn stage_anydb_invoke(
    &mut self,
    trigger: &TriggerMeta,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<(), Tier2Error> {
    if trigger.timing != Timing::After {
      return Err(Tier2Error::sql(
        "42P17",
        "anydb.invoke() triggers must be AFTER triggers",
      ));
    }
    let path = parse_invoke_path(&trigger.arg_li)
      .map_err(|err| Tier2Error::sql(err.sqlstate(), err.to_string()))?;
    let (target_module, target_sub_path) = split_invoke_target(&path);
    let schema = self
      .host
      .engine
      .catalog
      .dir
      .borrow()
      .schema_by_id(self.meta.org_id, self.meta.db_id, self.meta.schema_id)
      .map_or_else(String::new, |entry| entry.name.to_string());
    let source_path = format!("pg/{schema}/{}", self.meta.name.as_str());
    let event_kind = event_keyword(event).to_ascii_lowercase();
    let payload = encode_invoke_payload(self.meta, trigger, event, &schema, old, new);
    let seq = self.host.next_transition_id.get().wrapping_add(1);
    self.host.next_transition_id.set(seq);
    let event_id = self.host.txn_start_ts.wrapping_shl(16) | (seq & 0xffff);
    let ts_ms = u64::try_from((self.host.stmt_now_micro / 1_000).max(0)).unwrap_or(0);
    let tenant_id = self.meta.org_id.get();
    let ctx: SpiTriggerCtx = self.host.after_trigger.borrow().trigger_ctx();
    let trace_id = if ctx.trace_id != 0 {
      ctx.trace_id
    } else {
      event_id
    };
    let Some(next_ctx) = ctx.next(DEFAULT_MAX_DEPTH) else {
      let mut hash_buf = Vec::with_capacity(33);
      hash_buf.extend_from_slice(&0_u64.to_be_bytes());
      hash_buf.extend_from_slice(&trace_id.to_be_bytes());
      hash_buf.push(ctx.hop_depth);
      hash_buf.extend_from_slice(&ts_ms.to_be_bytes());
      hash_buf.extend_from_slice(&seq.to_be_bytes());
      let error_id = ihash::hash64(&hash_buf).max(1);
      let rec = TriggerErrorRecord {
        error_id,
        tenant_id,
        rule_id: 0,
        event_id: trace_id,
        hop_depth: ctx.hop_depth,
        code: ERR_LOOP_DEPTH_EXCEEDED,
        message: String::from("LOOP_DEPTH_EXCEEDED"),
        occurred_ms: ts_ms,
      };
      let table = KvRelTable::new(TRIGGER_ERROR_SCHEMA.to_table_meta());
      let key_parts = rec.key();
      let shard = key_parts.shard_key();
      let key = table
        .row_key(&shard, &key_parts.to_handle())
        .map_err(|err| Tier2Error::message(err.to_string()))?
        .into_vec();
      let mut val = Vec::new();
      let mut builder =
        RowBuilder::new_with_aad(&mut val, RowKeyAad::new(KeyspaceId::default(), &key));
      rec
        .encode(&mut builder)
        .map_err(|err| Tier2Error::message(err.to_string()))?;
      let mut txn = self
        .host
        .txn
        .lease()
        .map_err(|err| Tier2Error::message(err.to_string()))?;
      txn
        .put(&key, &val)
        .map_err(|err| Tier2Error::message(err.to_string()))?;
      txn
        .note_rel_write(
          table.meta().is_colocated(),
          shard.as_slice(),
          table.meta().table_id,
          &key,
        )
        .map_err(|err| Tier2Error::message(err.to_string()))?;
      drop(txn);
      return Ok(());
    };
    let origin =
      TenantId::new(tenant_id).ok_or_else(|| Tier2Error::message("trigger tenant id is zero"))?;
    let (truncated, locator, inline_payload) = if payload.len() > MAX_INLINE_PAYLOAD_BYTE {
      drop(payload);
      let pk_locator = encode_pk_locator(self.meta, new.or(old))?;
      if pk_locator.len() > MAX_INLINE_PAYLOAD_BYTE {
        return Err(Tier2Error::sql(
          "54000",
          format!(
            "anydb.invoke() locator size {} exceeds inline limit {MAX_INLINE_PAYLOAD_BYTE}",
            pk_locator.len()
          ),
        ));
      }
      (true, pk_locator, Vec::new())
    } else {
      (false, Vec::new(), payload)
    };
    let envelope = OutboxEnvelope {
      runner_tenant_id: tenant_id,
      engine_id: EngineId::PG.get(),
      source_path,
      event_kind,
      trace_id,
      inline_payload,
      locator,
      target_module,
      target_sub_path,
      target_version: None,
      max_depth: DEFAULT_MAX_DEPTH,
      max_attempts: DEFAULT_INVOKE_MAX_RETRY,
      base_backoff_ms: DEFAULT_INVOKE_BACKOFF_MS,
      is_alert_rule: false,
    };
    let entry = OutboxEntry {
      next_attempt_ms: ts_ms,
      event_id,
      tenant_id,
      rule_id: 0,
      hop_depth: next_ctx.hop_depth,
      attempt: 1,
      payload: Vec::new(),
      truncated,
      enqueued_ms: ts_ms,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&envelope);
    let table = KvRelTable::new(OUTBOX_SCHEMA.to_table_meta());
    let (key, val) = encode_outbox_row_with(&table, origin, &entry)
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    let shard = ShardKey::from_u64(origin.get());
    let mut txn = self
      .host
      .txn
      .lease()
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    txn
      .put(&key, &val)
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    txn
      .note_rel_write(
        table.meta().is_colocated(),
        shard.as_slice(),
        table.meta().table_id,
        &key,
      )
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    drop(txn);
    self.fired = self.fired.saturating_add(1);
    Ok(())
  }

  /// Resolves one trigger's compiled function by its registered name.
  fn find_func(&mut self, trigger: &TriggerMeta) -> Result<(String, CompiledFunction), Tier2Error> {
    find_trigger_func(
      self.state,
      self.meta.org_id,
      self.meta.db_id,
      trigger.function.as_str(),
    )
    .ok_or_else(|| {
      Tier2Error::message(format!(
        "trigger function \"{}\" does not exist",
        trigger.function
      ))
    })
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> TriggerHost
  for TriggerHostImpl<'_, B, P>
{
  type Error = Tier2Error;

  async fn checkpoint(&mut self) -> Result<(), Self::Error> {
    if self.abort.as_ref().is_some_and(AbortToken::is_aborted) {
      return Err(Tier2Error::message(
        "canceling statement due to user request",
      ));
    }
    if let Some(kind) = self.budget.expired_kind_now() {
      return Err(Tier2Error::message(kind.message()));
    }
    Ok(())
  }

  async fn eval_when(
    &mut self,
    expr: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<bool, Self::Error> {
    let val = self
      .host
      .eval_row_expr(self.meta, expr, old, new)
      .map_err(Tier2Error::from_pl)?;
    Ok(matches!(val, OwnedDatum::Bool(true)))
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    row: RowView<'_>,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, Self::Error> {
    if is_anydb_invoke_fn(trigger.function.as_str()) {
      self
        .stage_anydb_invoke(trigger, event, row.old, row.new)
        .await?;
      return Ok(None);
    }
    let (sig_text, func) = self.find_func(trigger)?;
    if func.ret != RetKind::Trigger {
      return Err(Tier2Error::sql(
        "42P17",
        format!("function \"{}\" must return type trigger", trigger.function),
      ));
    }
    let ctx = self.trigger_ctx(trigger, event);
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let guard = InvokerGuard::enter(
      &mut *self.host,
      SharedTransitionView {
        meta: self.meta,
        transition,
        old_src: self.transition_old.as_ref(),
        new_src: self.transition_new.as_ref(),
        phase_mounted: self.phase_mounted,
      },
      &func,
      &sig_text,
      self.budget,
    )
    .await?;
    let trampoline = guard.host().trampoline.clone();
    let mut host_owned = guard.host().clone_host();
    let old_rec = row.old.map(|img| row_image_to_record(self.meta, img));
    let new_rec = row.new.map(|img| row_image_to_record(self.meta, img));
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    let outcome = trampoline
      .run_boxed(cold_boxed(move || async move {
        invoke_trigger_async(&func, &mut host_owned, &ctx, old_rec, new_rec, cfg).await
      }))
      .await
      .map_err(Tier2Error::from_pl)
      .map(|invoked| {
        let image = invoked
          .record
          .map(|rec| record_image(self.meta, row.new.or(row.old), rec));
        self.fired = self.fired.saturating_add(1);
        image
      });
    drop(guard);
    outcome
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Self::Error> {
    if is_anydb_invoke_fn(trigger.function.as_str()) {
      self.stage_anydb_invoke(trigger, event, None, None).await?;
      return Ok(());
    }
    let (sig_text, func) = self.find_func(trigger)?;
    if func.ret != RetKind::Trigger {
      return Err(Tier2Error::sql(
        "42P17",
        format!("function \"{}\" must return type trigger", trigger.function),
      ));
    }
    let ctx = self.trigger_ctx(trigger, event);
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let guard = InvokerGuard::enter(
      &mut *self.host,
      SharedTransitionView {
        meta: self.meta,
        transition,
        old_src: self.transition_old.as_ref(),
        new_src: self.transition_new.as_ref(),
        phase_mounted: self.phase_mounted,
      },
      &func,
      &sig_text,
      self.budget,
    )
    .await?;
    let trampoline = guard.host().trampoline.clone();
    let mut host_owned = guard.host().clone_host();
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    let result = trampoline
      .run_boxed(cold_boxed(move || async move {
        invoke_trigger_async(&func, &mut host_owned, &ctx, None, None, cfg).await
      }))
      .await;
    let outcome = result.map_err(Tier2Error::from_pl).map(|_| {
      self.fired = self.fired.saturating_add(1);
    });
    drop(guard);
    outcome
  }
}

/// Encodes a compact JSON primary-key locator for oversized `anydb.invoke()` payloads.
fn encode_pk_locator(meta: &TableMeta, row: Option<&RowImage>) -> Result<Vec<u8>, Tier2Error> {
  let pk_col_li = meta
    .pk_col_li()
    .map_err(|err| Tier2Error::message(err.to_string()))?;
  let mut out = String::with_capacity(64);
  let (Some(pk_li), Some(img)) = (pk_col_li, row) else {
    out.push_str("{\"pk\":null}");
    return Ok(out.into_bytes());
  };
  out.push_str("{\"pk\":{");
  let mut first = true;
  for &pk_col_id in pk_li {
    let Some((ord, col)) = meta
      .column_li
      .iter()
      .enumerate()
      .find(|(_, col)| !col.dropped && col.col_id == pk_col_id)
    else {
      continue;
    };
    if !first {
      out.push(',');
    }
    first = false;
    write_escaped_json_str(col.name.as_str(), &mut out);
    out.push(':');
    let datum = img.val_li.get(ord).unwrap_or(&OwnedDatum::Null);
    push_datum_json(&mut out, datum);
  }
  out.push_str("}}");
  Ok(out.into_bytes())
}

/// Encodes row images into a compact JSON payload for `anydb.invoke()`.
fn encode_invoke_payload(
  meta: &TableMeta,
  trigger: &TriggerMeta,
  event: Event,
  schema: &str,
  old: Option<&RowImage>,
  new: Option<&RowImage>,
) -> Vec<u8> {
  let mut out = String::with_capacity(128);
  out.push_str("{\"schema\":");
  write_escaped_json_str(schema, &mut out);
  out.push_str(",\"table\":");
  write_escaped_json_str(meta.name.as_str(), &mut out);
  out.push_str(",\"trigger\":");
  write_escaped_json_str(trigger.name.as_str(), &mut out);
  out.push_str(",\"op\":");
  write_escaped_json_str(event_keyword(event), &mut out);
  out.push_str(",\"old\":");
  push_row_json(&mut out, meta, old);
  out.push_str(",\"new\":");
  push_row_json(&mut out, meta, new);
  out.push('}');
  out.into_bytes()
}

fn push_row_json(out: &mut String, meta: &TableMeta, row: Option<&RowImage>) {
  let Some(img) = row else {
    out.push_str("null");
    return;
  };
  out.push('{');
  let mut first = true;
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    if !first {
      out.push(',');
    }
    first = false;
    write_escaped_json_str(col.name.as_str(), out);
    out.push(':');
    let datum = img.val_li.get(ord).unwrap_or(&OwnedDatum::Null);
    push_datum_json(out, datum);
  }
  out.push('}');
}

fn push_datum_json(out: &mut String, datum: &OwnedDatum) {
  match datum {
    OwnedDatum::Null => out.push_str("null"),
    OwnedDatum::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
    OwnedDatum::Int1(v) => out.push_str(&v.to_string()),
    OwnedDatum::Uint1(v) => out.push_str(&v.to_string()),
    OwnedDatum::Int2(v) => out.push_str(&v.to_string()),
    OwnedDatum::Uint2(v) => out.push_str(&v.to_string()),
    OwnedDatum::Int4(v) => out.push_str(&v.to_string()),
    OwnedDatum::Uint4(v) => out.push_str(&v.to_string()),
    OwnedDatum::Int8(v) => out.push_str(&v.to_string()),
    OwnedDatum::Uint8(v) => out.push_str(&v.to_string()),
    OwnedDatum::Int128(v) => out.push_str(&v.get().to_string()),
    OwnedDatum::Uint128(v) => out.push_str(&v.get().to_string()),
    OwnedDatum::Oid(v) => out.push_str(&v.to_string()),
    OwnedDatum::Float4(v) => {
      if v.is_finite() {
        out.push_str(&v.to_string());
      } else {
        out.push_str("null");
      }
    }
    OwnedDatum::Float8(v) => {
      if v.is_finite() {
        out.push_str(&v.to_string());
      } else {
        out.push_str("null");
      }
    }
    OwnedDatum::Text(s) => write_escaped_json_str(s.as_str(), out),
    OwnedDatum::Uuid(u) => write_escaped_json_str(&u.to_string(), out),
    OwnedDatum::Timestamp(ts) => write_escaped_json_str(&ts.to_string(), out),
    OwnedDatum::Inet(ip) => write_escaped_json_str(&ip.to_string(), out),
    OwnedDatum::Numeric(n) => write_escaped_json_str(&n.to_string(), out),
    other => write_escaped_json_str(&format!("{other:?}"), out),
  }
}

/// Default base exponential backoff delay in milliseconds for async trigger outbox entries.
const DEFAULT_INVOKE_BACKOFF_MS: u64 = 1_000;

fn split_invoke_target(path: &str) -> (String, String) {
  (path.trim_start_matches('/').to_owned(), String::from("/"))
}

/// Uppercase trigger event keyword exposed as `TG_OP`.
fn event_keyword(event: Event) -> &'static str {
  match event {
    Event::Insert => "INSERT",
    Event::Update => "UPDATE",
    Event::Delete => "DELETE",
    Event::Truncate => "TRUNCATE",
  }
}

/// Decodes one `CREATE TRIGGER` argument literal into its `TG_ARGV` text.
fn decode_arg(raw: &str) -> String {
  let trimmed = raw.trim();
  let (quote, body) = if let Some(rest) = trimmed.strip_prefix('\'') {
    if !rest.ends_with('\'') {
      return trimmed.to_owned();
    }
    (false, &rest[..rest.len() - 1])
  } else if let Some(rest) = trimmed
    .strip_prefix("E'")
    .or_else(|| trimmed.strip_prefix("e'"))
  {
    if !rest.ends_with('\'') {
      return trimmed.to_owned();
    }
    (true, &rest[..rest.len() - 1])
  } else {
    return trimmed.to_owned();
  };
  let mut out = String::with_capacity(body.len());
  let mut chars = body.chars().peekable();
  while let Some(ch) = chars.next() {
    if quote && ch == '\\' {
      if let Some(next) = chars.next() {
        out.push(match next {
          'n' => '\n',
          't' => '\t',
          'r' => '\r',
          'b' => '\u{8}',
          'f' => '\u{c}',
          other => other,
        });
      }
    } else if ch == '\'' && chars.peek() == Some(&'\'') {
      chars.next();
      out.push('\'');
    } else {
      out.push(ch);
    }
  }
  out
}

pub(crate) fn row_image_to_record(meta: &TableMeta, img: &RowImage) -> Record {
  let mut col_li = Vec::new();
  let mut val_li = Vec::new();
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    col_li.push(col.name.as_str().to_ascii_lowercase());
    val_li.push(img.val_li.get(ord).cloned().unwrap_or(OwnedDatum::Null));
  }
  Record {
    col_li: Rc::new(col_li),
    val_li,
  }
}

pub(crate) fn record_image(meta: &TableMeta, base: Option<&RowImage>, rec: Record) -> RowImage {
  let mut val_li = base
    .map(|img| img.val_li.clone())
    .unwrap_or_else(|| vec![OwnedDatum::Null; meta.column_li.len()]);
  if val_li.len() < meta.column_li.len() {
    val_li.resize(meta.column_li.len(), OwnedDatum::Null);
  }
  let live_ord_li = meta
    .column_li
    .iter()
    .enumerate()
    .filter(|(_, col)| !col.dropped)
    .map(|(ord, _)| ord);
  for (ord, val) in live_ord_li.zip(rec.val_li) {
    val_li[ord] = val;
  }
  RowImage::new(val_li)
}

fn find_trigger_func<B: KvStore + Clone + 'static>(
  state: &Tier2State<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Option<(String, CompiledFunction)> {
  let (qual, routine) = match name.rsplit_once('.') {
    Some((s, r)) => (Some(s), r),
    None => (None, name),
  };
  let func_map = state.func_map.borrow();
  let mut best: Option<(FuncSigKey, &CompiledFunction)> = None;
  for key in state.func_sig_candidate_li(org_id, db_id, routine) {
    let Some(func) = func_map.get(&(org_id, db_id, key.clone())) else {
      continue;
    };
    if let Some(s) = qual
      && key.schema != s
    {
      continue;
    }
    let replace = match &best {
      None => true,
      Some((b_key, b_func)) => {
        let is_trig = func.ret == RetKind::Trigger && b_func.ret != RetKind::Trigger;
        let same_trig = (func.ret == RetKind::Trigger) == (b_func.ret == RetKind::Trigger);
        is_trig
          || (same_trig && qual.is_none() && key.schema == "public" && b_key.schema != "public")
          || (same_trig && key.arg_ty_li.is_empty() && !b_key.arg_ty_li.is_empty())
      }
    };
    if replace {
      best = Some((key, func));
    }
  }
  best.map(|(key, func)| (key.sig_text(), func.clone()))
}
