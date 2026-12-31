//! Self-service trigger rule queries, dead-letter inspection/replay, and
//! sanitized certificate control-plane event emission (`SO1_06`).

use core::{
  cmp::{Ordering, Reverse},
  fmt::Write as _,
};
use std::collections::BinaryHeap;

use anydb_base::write_escaped_json_str;
use anydb_rel_sys::{
  OutboxEntry, OutboxEnvelope, TenantRow, TenantRowKey, TriggerErrorRecord, TriggerErrorRecordKey,
  TriggerRuleRecord, TriggerRuleRecordKey, normalize_tls_host, validate_trigger_rule_row,
};
use anydb_spi_kv::{KvStore, KvTxn, ShardFence};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{
  RelAutoId, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::{
  AuthSession, DEFAULT_MAX_DEPTH, EventInputRef, HARD_MAX_DEPTH, MAX_INLINE_PAYLOAD_BYTE,
  TenantErr, TriggerCtx,
};
use anydb_spi_type::{ColId, EngineId, RowScratch, TenantId, normalize_fn_module_path};

use super::{
  RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, commit_rule_txn, compute_rule_flags,
  normalize_rule_source_pattern, rule_sets_subtree_sys, scan_rules_in_txn, sys_engine_bit,
  write_rule_gate_in_txn,
};
use crate::{
  error::{Error, Result},
  key::{decode_row_buf, insert_only},
  model::ERR_LOOP_DEPTH_EXCEEDED,
  plane::{TenantPlane, now_ms, push_unique_fence},
};

const MAX_FINGERPRINT_LEN: usize = 128;
const MAX_ERROR_PAGE: usize = 1024;

struct ErrorCandidate {
  row: TriggerErrorRecord,
}

impl ErrorCandidate {
  #[inline]
  fn key(&self) -> (u64, u64) {
    (self.row.occurred_ms, self.row.error_id)
  }
}

impl PartialEq for ErrorCandidate {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.key() == other.key()
  }
}

impl Eq for ErrorCandidate {}

impl PartialOrd for ErrorCandidate {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for ErrorCandidate {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.key().cmp(&other.key())
  }
}

/// Supported certificate lifecycle event kinds emitted under `sys/cert/<domain_norm>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CertEventKind {
  /// Initial certificate issuance succeeded.
  Issued,
  /// Existing certificate renewal succeeded.
  Renewed,
  /// Active certificate entered its renewal/expiry warning window.
  Expiring,
  /// Issuance or renewal failed.
  Failed,
}

impl CertEventKind {
  /// Canonical wire event name.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Issued => "cert.issued",
      Self::Renewed => "cert.renewed",
      Self::Expiring => "cert.expiring",
      Self::Failed => "cert.failed",
    }
  }

  /// Parses a canonical certificate event name.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    match raw.trim() {
      "cert.issued" => Some(Self::Issued),
      "cert.renewed" => Some(Self::Renewed),
      "cert.expiring" => Some(Self::Expiring),
      "cert.failed" => Some(Self::Failed),
      _ => None,
    }
  }
}

/// Sanitized certificate control-plane event payload (never carries private keys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertEventPayload {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized TLS host or wildcard domain (`example.com` or `*.example.com`).
  pub domain: String,
  /// Monotonic certificate version in `tls_cert_store`.
  pub cert_version: u64,
  /// Lowercase hex SHA-256 leaf certificate fingerprint.
  pub fingerprint_sha256: String,
  /// Leaf certificate expiration timestamp in Unix milliseconds.
  pub not_after_ms: u64,
  /// Lifecycle event discriminant.
  pub event_kind: CertEventKind,
}

impl CertEventPayload {
  /// Validates and canonicalizes the payload fields.
  pub fn normalized(&self) -> Result<Self> {
    if self.tenant_id == 0 {
      return Err(Error::InvalidRow("zero tenant_id in cert event"));
    }
    let Some(domain) = normalize_tls_host(&self.domain) else {
      return Err(Error::InvalidRow("invalid domain in cert event"));
    };
    let fp = self.fingerprint_sha256.trim();
    if fp.is_empty() || fp.len() > MAX_FINGERPRINT_LEN || !fp.bytes().all(|b| b.is_ascii_hexdigit())
    {
      return Err(Error::InvalidRow(
        "invalid fingerprint_sha256 in cert event",
      ));
    }
    Ok(Self {
      tenant_id: self.tenant_id,
      domain,
      cert_version: self.cert_version,
      fingerprint_sha256: fp.to_ascii_lowercase(),
      not_after_ms: self.not_after_ms,
      event_kind: self.event_kind,
    })
  }

  /// Canonical source path `sys/cert/<domain_norm>`.
  pub fn source_path(&self) -> Result<String> {
    let norm = self.normalized()?;
    Ok(format!("sys/cert/{}", norm.domain))
  }

  /// Serializes the compact, key-free JSON payload bounded well below 16 KiB.
  pub fn to_json_bytes(&self) -> Result<Vec<u8>> {
    let norm = self.normalized()?;
    let mut out = String::with_capacity(192 + norm.domain.len() + norm.fingerprint_sha256.len());
    let _ = write!(out, "{{\"tenant_id\":{},\"domain\":", norm.tenant_id);
    write_escaped_json_str(&norm.domain, &mut out);
    let _ = write!(
      out,
      ",\"cert_version\":{},\"fingerprint_sha256\":",
      norm.cert_version
    );
    write_escaped_json_str(&norm.fingerprint_sha256, &mut out);
    let _ = write!(
      out,
      ",\"not_after_ms\":{},\"event_kind\":",
      norm.not_after_ms
    );
    write_escaped_json_str(norm.event_kind.as_str(), &mut out);
    out.push('}');
    let bytes = out.into_bytes();
    if bytes.len() > MAX_INLINE_PAYLOAD_BYTE {
      return Err(Error::InvalidRow("cert event payload exceeds inline limit"));
    }
    Ok(bytes)
  }
}

struct FencedKvSink<'a, S: KvStore> {
  store: &'a S,
  txn: &'a mut S::Txn,
  fence_li: Vec<ShardFence>,
}

impl<S: KvStore> EventTxnSink for FencedKvSink<'_, S> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    push_unique_fence(self.store, &mut self.fence_li, &key)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Lists all trigger rules owned by `owner`.
  pub async fn list_rules(&self, owner: TenantId) -> Result<Vec<TriggerRuleRecord>> {
    let (_, rules) = self.fetch_rules_with_epoch_uncached(owner).await?;
    Ok(rules)
  }

  /// Loads one trigger rule owned by `owner`, if present.
  pub async fn get_rule(&self, owner: TenantId, rule_id: u64) -> Result<Option<TriggerRuleRecord>> {
    let txn = self.begin_rel(owner, TriggerRuleRecord::TABLE).await?;
    let row = TriggerRuleRecord::get(
      &txn,
      &TriggerRuleRecordKey {
        tenant_id: owner.get(),
        rule_id,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row)
  }

  /// Inserts or updates one trigger rule owned by `owner` and refreshes gate flags.
  pub async fn upsert_rule(
    &self,
    owner: TenantId,
    req: &TriggerRuleRecord,
  ) -> Result<TriggerRuleRecord> {
    if req.scope != RULE_SCOPE_SELF && req.scope != RULE_SCOPE_SUBTREE {
      return Err(Error::InvalidRow("invalid trigger rule scope"));
    }
    if req.scope == RULE_SCOPE_SUBTREE && (req.engine_mask & !sys_engine_bit()) != 0 {
      return Err(Error::Spi(TenantErr::PermissionDenied));
    }
    let target_path = normalize_fn_module_path(&req.target_path)
      .map_err(|_| Error::InvalidRow("invalid trigger target_path"))?;
    let source_prefix = normalize_rule_source_pattern(owner, &req.source_prefix)?;
    let rule_id = if req.rule_id == 0 {
      let id_range = self
        .rel()
        .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 1)
        .await?;
      if id_range.is_empty() {
        return Err(Error::InvalidRow(
          "auto-id allocator returned empty trigger rule range",
        ));
      }
      u64::try_from(id_range.start()).map_err(|_| Error::InvalidRow("negative trigger rule id"))?
    } else {
      req.rule_id
    };
    let mut rule = TriggerRuleRecord {
      rule_id,
      tenant_id: owner.get(),
      scope: req.scope,
      engine_mask: req.engine_mask,
      source_prefix,
      event_mask: req.event_mask,
      target_path,
      max_depth: req.max_depth,
      timeout_ms: req.timeout_ms,
      max_attempts: req.max_attempts,
      base_backoff_ms: req.base_backoff_ms,
      enabled: req.enabled,
      created_ms: req.created_ms,
      is_alert_rule: req.is_alert_rule,
    };
    validate_trigger_rule_row(&rule).map_err(|_| Error::InvalidRow("invalid trigger rule"))?;
    let mut txn = self.begin_rel(owner, TriggerRuleRecord::TABLE).await?;
    let Some(tenant_row) = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: owner.get(),
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    let prev_epoch = tenant_row.epoch;
    let old = TriggerRuleRecord::get(
      &txn,
      &TriggerRuleRecordKey {
        tenant_id: owner.get(),
        rule_id: rule.rule_id,
      },
    )
    .await?;
    rule.created_ms = old.as_ref().map_or_else(now_ms, |old| old.created_ms);
    TriggerRuleRecord::put(&mut txn, &rule).await?;
    let (local_mask, subtree_sys) = if old.as_ref().is_some_and(|old| {
      old.enabled
        && (!rule.enabled || old.engine_mask != rule.engine_mask || old.scope != rule.scope)
    }) {
      let rule_li = scan_rules_in_txn(&txn, owner).await?;
      compute_rule_flags(&rule_li)
    } else if rule.enabled {
      let sys_bit = sys_engine_bit();
      (
        tenant_row.has_local_rule_mask | rule.engine_mask,
        tenant_row.has_subtree_sys_rule | rule_sets_subtree_sys(&rule, sys_bit),
      )
    } else {
      (
        tenant_row.has_local_rule_mask,
        tenant_row.has_subtree_sys_rule,
      )
    };
    let meta = write_rule_gate_in_txn(&mut txn, tenant_row, local_mask, subtree_sys).await?;
    commit_rule_txn(txn).await?;
    self
      .commit_rule_mutation_caches(owner, prev_epoch, meta, |rule_li| {
        if let Some(existing) = rule_li.iter_mut().find(|r| r.rule_id == rule.rule_id) {
          *existing = rule.clone();
        } else {
          rule_li.push(rule.clone());
        }
        true
      })
      .await?;
    Ok(rule)
  }

  /// Loads one read-only `trigger_error` dead-letter row owned by `tenant_id`.
  pub async fn get_trigger_error(
    &self,
    tenant_id: TenantId,
    error_id: u64,
  ) -> Result<Option<TriggerErrorRecord>> {
    let txn = self.begin_rel(tenant_id, TriggerErrorRecord::TABLE).await?;
    let row = TriggerErrorRecord::get(
      &txn,
      &TriggerErrorRecordKey {
        tenant_id: tenant_id.get(),
        error_id,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row)
  }

  /// Scans read-only `trigger_error` dead-letter rows for `tenant_id`, ordered newest first.
  pub async fn list_trigger_errors(
    &self,
    tenant_id: TenantId,
    limit: usize,
  ) -> Result<Vec<TriggerErrorRecord>> {
    let (out, _) = self.list_trigger_errors_bounded(tenant_id, limit).await?;
    Ok(out)
  }

  /// Scans read-only `trigger_error` rows while retaining at most `limit + 1`
  /// heap candidates, returning the newest rows and the peak candidate count.
  #[doc(hidden)]
  pub async fn list_trigger_errors_bounded(
    &self,
    tenant_id: TenantId,
    limit: usize,
  ) -> Result<(Vec<TriggerErrorRecord>, usize)> {
    let max_rows = limit.clamp(1, MAX_ERROR_PAGE);
    let txn = self.begin_rel(tenant_id, TriggerErrorRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut heap: BinaryHeap<Reverse<ErrorCandidate>> = BinaryHeap::new();
    let mut peak_candidates = 0_usize;
    loop {
      let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), MAX_ERROR_PAGE);
      let mut scan = txn.scan(TriggerErrorRecord::TABLE, &range).await?;
      let mut page_rows = 0_usize;
      let mut last_handle: Option<Vec<u8>> = None;
      while scan.next_batch(&mut batch, MAX_ERROR_PAGE).await? > 0 {
        for raw in batch.iter() {
          page_rows += 1;
          last_handle = Some(raw.handle.to_vec());
          let row: TriggerErrorRecord = decode_row_buf(raw, &mut scratch)?;
          heap.push(Reverse(ErrorCandidate { row }));
          if heap.len() > peak_candidates {
            peak_candidates = heap.len();
          }
          if heap.len() > max_rows {
            heap.pop();
          }
        }
      }
      drop(scan);
      if page_rows < MAX_ERROR_PAGE {
        break;
      }
      let Some(mut next_start) = last_handle else {
        break;
      };
      next_start.push(0);
      start = next_start;
    }
    txn.rollback().await?;
    let mut out: Vec<TriggerErrorRecord> = heap
      .into_iter()
      .map(|Reverse(candidate)| candidate.row)
      .collect();
    out.sort_unstable_by_key(|row| Reverse((row.occurred_ms, row.error_id)));
    Ok((out, peak_candidates))
  }

  /// Stages a sanitized certificate lifecycle event inside an existing transaction sink.
  pub fn stage_cert_event_in_txn<T: EventTxnSink>(
    &self,
    sink: &mut T,
    cert: &CertEventPayload,
    ctx: &TriggerCtx,
    occurred_ms: u64,
    occurrence_id: u64,
  ) -> Result<usize> {
    let norm = cert.normalized()?;
    let origin = TenantId::new(norm.tenant_id).ok_or(Error::InvalidRow("zero tenant_id"))?;
    let source_path = format!("sys/cert/{}", norm.domain);
    let payload = norm.to_json_bytes()?;
    let req = EventStageReq {
      origin_tenant_id: origin,
      occurred_ms,
      occurrence_id,
      input: EventInputRef {
        engine_id: EngineId::SYS,
        source_path: &source_path,
        event_kind: norm.event_kind.as_str(),
        payload: &payload,
      },
    };
    self
      .stage_in_txn(sink, ctx, &req)
      .map_err(|_| Error::InvalidRow("failed to stage cert trigger event"))
  }

  /// Emits or simulates a sanitized certificate event (`cert.issued`, `cert.renewed`,
  /// `cert.expiring`, or `cert.failed`) for `caller`'s tenant.
  pub async fn emit_cert_event(
    &self,
    caller: &AuthSession,
    cert: &CertEventPayload,
    ctx: Option<TriggerCtx>,
  ) -> Result<usize> {
    let norm = cert.normalized()?;
    if caller.tenant_id.get() != norm.tenant_id && caller.tenant_id != TenantId::ROOT {
      return Err(Error::PermissionDenied);
    }
    let origin = TenantId::new(norm.tenant_id).ok_or(Error::InvalidRow("zero tenant_id"))?;
    self.prepare_tenant(origin).await?;
    let occurred_ms = self.current_ms().max(1);
    let kind_name = norm.event_kind.as_str();
    let mut key_buf = Vec::with_capacity(25 + norm.domain.len() + kind_name.len());
    key_buf.extend_from_slice(&norm.tenant_id.to_be_bytes());
    key_buf.extend_from_slice(norm.domain.as_bytes());
    key_buf.push(0);
    key_buf.extend_from_slice(&norm.cert_version.to_be_bytes());
    key_buf.extend_from_slice(&occurred_ms.to_be_bytes());
    key_buf.extend_from_slice(kind_name.as_bytes());
    let occurrence_id = ihash::hash64(&key_buf).max(1);
    let trigger_ctx = ctx.unwrap_or_else(|| TriggerCtx::new(occurrence_id.max(1)));
    let mut txn = self.store().begin(None).await?;
    let mut sink = FencedKvSink {
      store: self.store(),
      txn: &mut txn,
      fence_li: Vec::new(),
    };
    let staged = match self.stage_cert_event_in_txn(
      &mut sink,
      &norm,
      &trigger_ctx,
      occurred_ms,
      occurrence_id,
    ) {
      Ok(cnt) => cnt,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let fences = sink.fence_li;
    if staged == 0 && fences.is_empty() {
      txn.rollback().await?;
      return Ok(0);
    }
    txn.commit(&fences, None).await?;
    Ok(staged)
  }

  /// Replays one dead-letter row from `trigger_error` (table 8) into `outbox` (table 99)
  /// while enforcing `TriggerCtx` hop depth limits (`DEFAULT_MAX_DEPTH = 4`, `HARD_MAX_DEPTH = 8`).
  pub async fn replay_trigger_error(
    &self,
    caller: &AuthSession,
    error_id: u64,
    payload_override: Option<&[u8]>,
  ) -> Result<u64> {
    let owner = caller.tenant_id;
    let inline_payload = payload_override.unwrap_or_default();
    if inline_payload.len() > MAX_INLINE_PAYLOAD_BYTE {
      return Err(Error::InvalidRow("replay payload exceeds inline limit"));
    }
    let mut txn = self.begin_rel(owner, TriggerErrorRecord::TABLE).await?;
    let err_key = TriggerErrorRecordKey {
      tenant_id: owner.get(),
      error_id,
    };
    let Some(err_rec) = TriggerErrorRecord::get(&txn, &err_key).await? else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    if err_rec.code == ERR_LOOP_DEPTH_EXCEEDED {
      txn.rollback().await?;
      return Err(Error::InvalidRow("cannot replay loop-depth terminal error"));
    }
    let Some(rule) = TriggerRuleRecord::get(
      &txn,
      &TriggerRuleRecordKey {
        tenant_id: owner.get(),
        rule_id: err_rec.rule_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    if !rule.enabled {
      txn.rollback().await?;
      return Err(Error::InvalidRow("trigger rule is disabled"));
    }
    if validate_trigger_rule_row(&rule).is_err() {
      txn.rollback().await?;
      return Err(Error::InvalidRow(
        "trigger rule failed namespace validation",
      ));
    }
    let depth_limit = if rule.max_depth == 0 {
      DEFAULT_MAX_DEPTH
    } else {
      rule.max_depth.min(HARD_MAX_DEPTH)
    };
    let ctx = TriggerCtx {
      trace_id: err_rec.event_id.max(1),
      hop_depth: err_rec.hop_depth,
    };
    let Some(next_ctx) = ctx.next(depth_limit) else {
      txn.rollback().await?;
      return Err(Error::InvalidRow("trigger replay hop depth exceeded"));
    };

    let now = now_ms().max(1);
    let (source_raw, kind_raw) = match rule.source_prefix.split_once('#') {
      Some((src, kind)) => (src, Some(kind)),
      None => (rule.source_prefix.as_str(), None),
    };
    let source_path = source_raw.trim_end_matches('*').to_owned();
    let event_kind = kind_raw
      .filter(|k| !k.is_empty() && *k != "*")
      .unwrap_or("replay")
      .to_owned();
    let mut hash_buf = Vec::with_capacity(32);
    hash_buf.extend_from_slice(&error_id.to_be_bytes());
    hash_buf.extend_from_slice(&rule.rule_id.to_be_bytes());
    hash_buf.extend_from_slice(&now.to_be_bytes());
    hash_buf.push(next_ctx.hop_depth);
    let event_id = ihash::hash64(&hash_buf).max(1);

    let envelope = OutboxEnvelope {
      runner_tenant_id: owner.get(),
      engine_id: EngineId::SYS.get(),
      source_path,
      event_kind,
      trace_id: next_ctx.trace_id,
      inline_payload: inline_payload.to_vec(),
      locator: Vec::new(),
      target_module: rule.target_path,
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: depth_limit,
      max_attempts: rule.max_attempts,
      base_backoff_ms: rule.base_backoff_ms,
      is_alert_rule: rule.is_alert_rule,
    };
    let outbox_entry = OutboxEntry {
      next_attempt_ms: now,
      event_id,
      tenant_id: owner.get(),
      rule_id: rule.rule_id,
      hop_depth: next_ctx.hop_depth,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: now,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&envelope);

    insert_only(&mut txn, &outbox_entry).await?;
    TriggerErrorRecord::remove(&mut txn, &err_key).await?;
    commit_rule_txn(txn).await?;
    Ok(event_id)
  }
}
