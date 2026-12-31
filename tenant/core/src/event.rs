//! Trigger rules, loop-depth breaker, and tenant-shard transactional outbox over R03 tables.

use anydb_spi_tenant::TenantErr;
mod control;
mod stage;

use anydb_rel_sys::{
  TenantRow, TenantRowKey, TriggerRuleRecord, TriggerRuleRecordKey, normalize_tls_host,
  validate_trigger_rule_row,
};
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvStore};
use anydb_spi_rel::{
  RelAutoId, RelErr, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange,
  ShardKey,
};
use anydb_spi_tenant::{AuthSession, DEFAULT_MAX_DEPTH, EventScope, HARD_MAX_DEPTH};
use anydb_spi_type::{ColId, EngineId, EngineMask, RowScratch, TenantId, normalize_fn_module_path};
use anydb_store::KvRelTxn;
pub use control::{CertEventKind, CertEventPayload};
pub use stage::encode_outbox_row;
pub(crate) use stage::stage_tenant_created_in_txn;

pub(super) use crate::model::{RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE};
use crate::{
  error::{Error, Result},
  key::{decode_row_buf, decode_row_bytes, insert_only},
  model::{TenantMeta, tenant_meta_from_row},
  plane::{RuleCacheEntry, TenantPlane, now_ms},
};

const RULE_SCAN_PAGE: usize = 1024;
const RULE_EPOCH_RETRY_LIMIT: usize = 4;
const DEFAULT_RULE_TIMEOUT_MS: u32 = 5000;

/// Input used when registering one trigger rule.
pub struct RuleArgs<'a> {
  /// Calling authenticated session.
  pub caller: &'a AuthSession,
  /// Rule visibility scope.
  pub scope: EventScope,
  /// Target engine.
  pub engine_id: EngineId,
  /// Canonical source path pattern.
  pub source_pattern: &'a str,
  /// Worker function path.
  pub target_fn_path: &'a str,
  /// Maximum delivery attempts before terminal failure (must be >= 1).
  pub max_attempts: u32,
  /// Base backoff milliseconds.
  pub base_backoff_ms: u64,
  /// Maximum causal hop depth; `0` selects the default.
  pub max_depth: u8,
  /// Whether this is an error alert rule.
  pub is_alert_rule: bool,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Warms tenant metadata, trigger rules, and gate cache for `tenant_id` and its entire ancestor path.
  pub async fn prepare_tenant(&self, tenant_id: TenantId) -> Result<()> {
    let meta = self.load_tenant(tenant_id).await?.ok_or(Error::NotFound)?;
    let path = meta.ancestor_path()?;
    for &ancestor in path.as_slice() {
      let ancestor_epoch = if ancestor == tenant_id {
        meta.epoch
      } else {
        self
          .load_tenant(ancestor)
          .await?
          .ok_or(Error::InvalidRow("missing ancestor tenant"))?
          .epoch
      };
      let rules_fresh = self
        .rule_cache
        .borrow()
        .peek(ancestor.get())
        .is_some_and(|entry| entry.epoch == Some(ancestor_epoch));
      if !rules_fresh {
        let _ = self.load_rules(ancestor).await?;
      }
    }
    let _ = self.ensure_gate_slot(tenant_id).await?;
    Ok(())
  }

  /// Returns whether every tenant on the ancestor path of `tenant_id` has a cached
  /// metadata snapshot paired with a matching cached trigger-rule entry.
  pub fn has_prepared_rules(&self, tenant_id: TenantId) -> bool {
    let meta_cache = self.meta_cache.borrow();
    let rule_cache = self.rule_cache.borrow();
    let Some(meta) = meta_cache.peek(tenant_id.get()) else {
      return false;
    };
    let Ok(path) = meta.ancestor_path() else {
      return false;
    };
    for &ancestor in path.as_slice() {
      let Some(ancestor_meta) = meta_cache.peek(ancestor.get()) else {
        return false;
      };
      let Some(entry) = rule_cache.peek(ancestor.get()) else {
        return false;
      };
      if entry.epoch != Some(ancestor_meta.epoch) {
        return false;
      }
    }
    true
  }

  /// Scans all trigger rules of `tenant_id` with a direct `LATEST` read (no timestamped snapshot).
  async fn scan_rules_latest(&self, tenant_id: TenantId) -> Result<Vec<TriggerRuleRecord>> {
    let table = self.rel.table_handle(TriggerRuleRecord::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let bounds = table.row_range(&shard)?;
    let end = bounds.end;
    let mut start = bounds.start;
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    let mut scratch = RowScratch::new();
    loop {
      batch.clear();
      let range = KeyRange::forward(start.clone(), end.clone(), RULE_SCAN_PAGE);
      let status = self
        .store()
        .scan_into(&range, None, &mut batch, None)
        .await?;
      let mut last_key: Option<Vec<u8>> = None;
      for (key, val) in batch.iter() {
        last_key = Some(key.to_vec());
        let row: TriggerRuleRecord = decode_row_bytes(key, val, &mut scratch)?;
        out.push(row);
      }
      if !status.has_more() {
        break;
      }
      let Some(mut next) = last_key else {
        return Err(Error::InvalidRow("trigger rule scan made no progress"));
      };
      next.push(0);
      if !end.is_empty() && next >= end {
        break;
      }
      start = next;
    }
    Ok(out)
  }

  pub(crate) async fn fetch_rules_with_epoch_uncached(
    &self,
    tenant_id: TenantId,
  ) -> Result<(Option<u64>, Vec<TriggerRuleRecord>)> {
    let epoch = self
      .fetch_tenant_row_latest(tenant_id)
      .await?
      .map(|row| row.epoch);
    self.fetch_rules_from_epoch_uncached(tenant_id, epoch).await
  }

  /// Scans the rules of one owner and confirms the tenant epoch still matches
  /// `epoch`, which callers may take from a tenant row they already read.
  pub(crate) async fn fetch_rules_from_epoch_uncached(
    &self,
    tenant_id: TenantId,
    mut epoch: Option<u64>,
  ) -> Result<(Option<u64>, Vec<TriggerRuleRecord>)> {
    for _ in 0..RULE_EPOCH_RETRY_LIMIT {
      let out = self.scan_rules_latest(tenant_id).await?;
      let after = self
        .fetch_tenant_row_latest(tenant_id)
        .await?
        .map(|row| row.epoch);
      if after == epoch {
        return Ok((epoch, out));
      }
      epoch = after;
    }
    // Fall back to one snapshot transaction only if the epoch changes on every direct read.
    let txn = self.begin_rel(tenant_id, TriggerRuleRecord::TABLE).await?;
    let epoch = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: tenant_id.get(),
      },
    )
    .await?
    .map(|row| row.epoch);
    let out = scan_rules_in_txn(&txn, tenant_id).await?;
    txn.rollback().await?;
    Ok((epoch, out))
  }

  /// Loads all trigger rules of one owner tenant into the per-core cache.
  pub async fn load_rules(&self, tenant_id: TenantId) -> Result<Vec<TriggerRuleRecord>> {
    let (epoch, out) = self.fetch_rules_with_epoch_uncached(tenant_id).await?;
    self.rule_cache.borrow_mut().insert(
      tenant_id.get(),
      RuleCacheEntry {
        epoch,
        rules: out.clone(),
      },
    );
    Ok(out)
  }

  /// Registers one trigger rule and updates its owner gate bits atomically.
  pub async fn register_rule(&self, args: &RuleArgs<'_>) -> Result<TriggerRuleRecord> {
    let scope_raw = match args.scope {
      EventScope::SelfOnly => RULE_SCOPE_SELF,
      EventScope::Subtree => RULE_SCOPE_SUBTREE,
    };
    if args.scope == EventScope::Subtree && args.engine_id.get() != EngineId::SYS.get() {
      return Err(Error::Spi(TenantErr::PermissionDenied));
    }
    if args.max_attempts == 0 {
      return Err(Error::InvalidRow(
        "trigger rule max_attempts cannot be zero",
      ));
    }
    if args.max_depth > HARD_MAX_DEPTH {
      return Err(Error::InvalidRow(
        "trigger rule max_depth exceeds hard limit",
      ));
    }
    let canonical_target = normalize_fn_module_path(args.target_fn_path)
      .map_err(|_| Error::InvalidRow("invalid trigger target_fn_path"))?;
    let owner = args.caller.tenant_id;
    let source_prefix = normalize_rule_source_pattern(owner, args.source_pattern)?;
    let max_depth = if args.max_depth == 0 {
      DEFAULT_MAX_DEPTH
    } else {
      args.max_depth
    };
    let mut rule = TriggerRuleRecord {
      rule_id: 1,
      tenant_id: owner.get(),
      scope: scope_raw,
      engine_mask: EngineMask::one(args.engine_id)
        .unwrap_or(EngineMask::EMPTY)
        .raw(),
      source_prefix,
      event_mask: 0,
      target_path: canonical_target,
      max_depth,
      timeout_ms: DEFAULT_RULE_TIMEOUT_MS,
      max_attempts: args.max_attempts,
      base_backoff_ms: args.base_backoff_ms,
      enabled: true,
      created_ms: 0,
      is_alert_rule: args.is_alert_rule,
    };
    validate_trigger_rule_row(&rule).map_err(|_| Error::InvalidRow("invalid trigger rule"))?;
    if self.fetch_tenant_uncached(owner).await?.is_none() {
      return Err(Error::NotFound);
    }
    let id_range = self
      .rel()
      .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 1)
      .await?;
    if id_range.is_empty() {
      return Err(Error::InvalidRow(
        "auto-id allocator returned empty trigger rule range",
      ));
    }
    rule.rule_id =
      u64::try_from(id_range.start()).map_err(|_| Error::InvalidRow("negative trigger rule id"))?;
    rule.created_ms = now_ms();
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
    if let Err(err) = insert_only(&mut txn, &rule).await {
      let _ = txn.rollback().await;
      return Err(err);
    }
    let sys_bit = sys_engine_bit();
    let local_mask = tenant_row.has_local_rule_mask | rule.engine_mask;
    let subtree_sys = tenant_row.has_subtree_sys_rule || rule_sets_subtree_sys(&rule, sys_bit);
    let meta = write_rule_gate_in_txn(&mut txn, tenant_row, local_mask, subtree_sys).await?;
    commit_rule_txn(txn).await?;
    self
      .commit_rule_mutation_caches(owner, prev_epoch, meta, |rule_li| {
        rule_li.push(rule.clone());
        true
      })
      .await?;
    Ok(rule)
  }

  /// Enables or disables one existing trigger rule atomically with gate flags.
  pub async fn set_rule_enabled(
    &self,
    owner: TenantId,
    rule_id: u64,
    enabled: bool,
  ) -> Result<bool> {
    let mut txn = self.begin_rel(owner, TriggerRuleRecord::TABLE).await?;
    let Some(mut rule) = TriggerRuleRecord::get(
      &txn,
      &TriggerRuleRecordKey {
        tenant_id: owner.get(),
        rule_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Ok(false);
    };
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
    let was_enabled = rule.enabled;
    rule.enabled = enabled;
    TriggerRuleRecord::put(&mut txn, &rule).await?;
    let sys_bit = sys_engine_bit();
    let (local_mask, subtree_sys) = if enabled {
      (
        tenant_row.has_local_rule_mask | rule.engine_mask,
        tenant_row.has_subtree_sys_rule || rule_sets_subtree_sys(&rule, sys_bit),
      )
    } else if !was_enabled {
      (
        tenant_row.has_local_rule_mask,
        tenant_row.has_subtree_sys_rule,
      )
    } else {
      self
        .compute_flags_after_removal(&txn, owner, &tenant_row, &rule, prev_epoch)
        .await?
    };
    let meta = write_rule_gate_in_txn(&mut txn, tenant_row, local_mask, subtree_sys).await?;
    commit_rule_txn(txn).await?;
    self
      .commit_rule_mutation_caches(owner, prev_epoch, meta, |rule_li| {
        if let Some(existing) = rule_li.iter_mut().find(|r| r.rule_id == rule_id) {
          existing.enabled = enabled;
          true
        } else {
          false
        }
      })
      .await?;
    Ok(true)
  }

  /// Deletes one trigger rule and refreshes gate flags atomically.
  pub async fn remove_rule(&self, owner: TenantId, rule_id: u64) -> Result<bool> {
    let mut txn = self.begin_rel(owner, TriggerRuleRecord::TABLE).await?;
    let key = TriggerRuleRecordKey {
      tenant_id: owner.get(),
      rule_id,
    };
    let Some(rule) = TriggerRuleRecord::get(&txn, &key).await? else {
      txn.rollback().await?;
      return Ok(false);
    };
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
    TriggerRuleRecord::remove(&mut txn, &key).await?;
    let (local_mask, subtree_sys) = if !rule.enabled {
      (
        tenant_row.has_local_rule_mask,
        tenant_row.has_subtree_sys_rule,
      )
    } else {
      self
        .compute_flags_after_removal(&txn, owner, &tenant_row, &rule, prev_epoch)
        .await?
    };
    let meta = write_rule_gate_in_txn(&mut txn, tenant_row, local_mask, subtree_sys).await?;
    commit_rule_txn(txn).await?;
    self
      .commit_rule_mutation_caches(owner, prev_epoch, meta, |rule_li| {
        rule_li.retain(|r| r.rule_id != rule_id);
        true
      })
      .await?;
    Ok(true)
  }

  /// Recomputes `has_local_rule_mask` and `has_subtree_sys_rule` on the owner tenant gate inside one txn.
  pub async fn refresh_rule_flags(&self, owner: TenantId) -> Result<()> {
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
    let rule_li = scan_rules_in_txn(&txn, owner).await?;
    let (local_mask, subtree_sys) = compute_rule_flags(&rule_li);
    let meta = write_rule_gate_in_txn(&mut txn, tenant_row, local_mask, subtree_sys).await?;
    commit_rule_txn(txn).await?;
    self.rule_cache.borrow_mut().insert(
      owner.get(),
      RuleCacheEntry {
        epoch: Some(meta.epoch),
        rules: rule_li,
      },
    );
    self
      .meta_cache
      .borrow_mut()
      .insert(owner.get(), meta.clone());
    let slot = self.install_gate_chain(&meta).await?;
    slot.set_local(meta.gate());
    Ok(())
  }

  async fn compute_flags_after_removal(
    &self,
    txn: &KvRelTxn<S>,
    owner: TenantId,
    tenant_row: &TenantRow,
    removed_or_disabled: &TriggerRuleRecord,
    prev_epoch: u64,
  ) -> Result<(u64, bool)> {
    let sys_bit = sys_engine_bit();
    let need_mask = tenant_row.has_local_rule_mask & removed_or_disabled.engine_mask;
    let need_subtree_sys =
      tenant_row.has_subtree_sys_rule && rule_sets_subtree_sys(removed_or_disabled, sys_bit);
    if need_mask == 0 && !need_subtree_sys {
      return Ok((
        tenant_row.has_local_rule_mask,
        tenant_row.has_subtree_sys_rule,
      ));
    }

    let cached_hit = {
      let mut cache = self.rule_cache.borrow_mut();
      cache
        .get(owner.get())
        .filter(|entry| entry.epoch == Some(prev_epoch))
        .map(|entry| {
          let mut found_mask = 0u64;
          let mut found_subtree_sys = false;
          for r in &entry.rules {
            if !r.enabled || r.rule_id == removed_or_disabled.rule_id {
              continue;
            }
            found_mask |= r.engine_mask;
            if rule_sets_subtree_sys(r, sys_bit) {
              found_subtree_sys = true;
            }
            if (found_mask & need_mask) == need_mask && (!need_subtree_sys || found_subtree_sys) {
              break;
            }
          }
          (found_mask, found_subtree_sys)
        })
    };

    let (found_mask, found_subtree_sys) = match cached_hit {
      Some(pair) => pair,
      None => {
        scan_rule_coverage_in_txn(
          txn,
          owner,
          removed_or_disabled.rule_id,
          need_mask,
          need_subtree_sys,
        )
        .await?
      }
    };
    let local_mask = (tenant_row.has_local_rule_mask & !need_mask) | (found_mask & need_mask);
    let subtree_sys = (tenant_row.has_subtree_sys_rule && !need_subtree_sys) || found_subtree_sys;
    Ok((local_mask, subtree_sys))
  }

  async fn commit_rule_mutation_caches<F>(
    &self,
    owner: TenantId,
    prev_epoch: u64,
    meta: TenantMeta,
    apply: F,
  ) -> Result<()>
  where
    F: FnOnce(&mut Vec<TriggerRuleRecord>) -> bool,
  {
    let key = owner.get();
    let updated = {
      let mut cache = self.rule_cache.borrow_mut();
      if let Some(mut entry) = cache.peek(key).cloned()
        && entry.epoch == Some(prev_epoch)
        && apply(&mut entry.rules)
      {
        entry.epoch = Some(meta.epoch);
        cache.insert(key, entry);
        true
      } else {
        // Invalidate stale or missing rule cache instead of synthesizing a partial baseline.
        cache.remove(key);
        false
      }
    };
    let _ = updated;
    self.meta_cache.borrow_mut().insert(key, meta.clone());
    let slot = self.install_gate_chain(&meta).await?;
    slot.set_local(meta.gate());
    Ok(())
  }
}

#[inline]
pub(super) fn sys_engine_bit() -> u64 {
  EngineMask::one(EngineId::SYS)
    .unwrap_or(EngineMask::EMPTY)
    .raw()
}

#[inline]
pub(super) fn rule_sets_subtree_sys(rule: &TriggerRuleRecord, sys_bit: u64) -> bool {
  rule.scope == RULE_SCOPE_SUBTREE && (rule.engine_mask & sys_bit != 0)
}

async fn scan_rule_coverage_in_txn<S: KvStore + Clone>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  skip_rule_id: u64,
  need_mask: u64,
  need_subtree_sys: bool,
) -> Result<(u64, bool)> {
  let sys_bit = sys_engine_bit();
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut start = Vec::new();
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut found_mask = 0u64;
  let mut found_subtree_sys = false;
  let mut page_idx = 0usize;
  'outer: loop {
    let page_limit = match page_idx {
      0 => 8,
      1 => 64,
      _ => RULE_SCAN_PAGE,
    };
    page_idx += 1;
    let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), page_limit);
    let mut scan = txn.scan(TriggerRuleRecord::TABLE, &range).await?;
    let mut page_rows = 0usize;
    let mut last_handle: Option<Vec<u8>> = None;
    while scan.next_batch(&mut batch, page_limit).await? > 0 {
      for raw in batch.iter() {
        page_rows += 1;
        last_handle = Some(raw.handle.to_vec());
        let row: TriggerRuleRecord = decode_row_buf(raw, &mut scratch)?;
        if !row.enabled || row.rule_id == skip_rule_id {
          continue;
        }
        found_mask |= row.engine_mask;
        if rule_sets_subtree_sys(&row, sys_bit) {
          found_subtree_sys = true;
        }
        if (found_mask & need_mask) == need_mask && (!need_subtree_sys || found_subtree_sys) {
          break 'outer;
        }
      }
    }
    drop(scan);
    if page_rows < page_limit {
      break;
    }
    let Some(mut next_start) = last_handle else {
      break;
    };
    next_start.push(0);
    start = next_start;
  }
  Ok((found_mask, found_subtree_sys))
}

pub(super) async fn scan_rules_in_txn<S: KvStore + Clone>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
) -> Result<Vec<TriggerRuleRecord>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut start = Vec::new();
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  loop {
    let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), RULE_SCAN_PAGE);
    let mut scan = txn.scan(TriggerRuleRecord::TABLE, &range).await?;
    let mut page_rows = 0usize;
    let mut last_handle: Option<Vec<u8>> = None;
    while scan.next_batch(&mut batch, RULE_SCAN_PAGE).await? > 0 {
      for raw in batch.iter() {
        page_rows += 1;
        last_handle = Some(raw.handle.to_vec());
        let row: TriggerRuleRecord = decode_row_buf(raw, &mut scratch)?;
        out.push(row);
      }
    }
    drop(scan);
    if page_rows < RULE_SCAN_PAGE {
      break;
    }
    let Some(mut next_start) = last_handle else {
      break;
    };
    next_start.push(0);
    start = next_start;
  }
  Ok(out)
}

pub(super) fn compute_rule_flags(rule_li: &[TriggerRuleRecord]) -> (u64, bool) {
  let mut local_mask = EngineMask::EMPTY;
  let mut subtree_sys = false;
  let sys_bit = sys_engine_bit();
  for rule in rule_li {
    if !rule.enabled {
      continue;
    }
    local_mask = local_mask.union(EngineMask::from_raw(rule.engine_mask));
    if rule_sets_subtree_sys(rule, sys_bit) {
      subtree_sys = true;
    }
  }
  (local_mask.raw(), subtree_sys)
}

pub(super) async fn write_rule_gate_in_txn<S: KvStore + Clone>(
  txn: &mut KvRelTxn<S>,
  mut tenant_row: TenantRow,
  local_mask: u64,
  subtree_sys: bool,
) -> Result<TenantMeta> {
  tenant_row.has_local_rule_mask = local_mask;
  tenant_row.has_subtree_sys_rule = subtree_sys;
  tenant_row.epoch = tenant_row.epoch.saturating_add(1);
  tenant_row.updated_ms = now_ms();
  TenantRow::put(txn, &tenant_row).await?;
  Ok(tenant_meta_from_row(tenant_row))
}

pub(super) fn normalize_rule_source_pattern(owner: TenantId, raw: &str) -> Result<String> {
  let (path_part, kind_part) = match raw.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (raw, None),
  };
  let Some(domain_raw) = path_part.strip_prefix("sys/cert/") else {
    return Ok(raw.to_owned());
  };
  if owner == TenantId::ROOT && domain_raw == "*" {
    return Ok(raw.to_owned());
  }
  if domain_raw.contains('/') {
    return Err(Error::InvalidRow("invalid sys/cert source_pattern"));
  }
  let Some(domain_norm) = normalize_tls_host(domain_raw) else {
    return Err(Error::InvalidRow("invalid sys/cert domain"));
  };
  match kind_part {
    Some(kind) => Ok(format!("sys/cert/{domain_norm}#{kind}")),
    None => Ok(format!("sys/cert/{domain_norm}")),
  }
}

pub(super) async fn commit_rule_txn<S: KvStore + Clone>(txn: KvRelTxn<S>) -> Result<()> {
  match txn.commit().await {
    Ok(_) => Ok(()),
    Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict | KvErr::AlreadyExists) => {
      Err(Error::Conflict)
    }
    Err(err) => Err(Error::from(err)),
  }
}
