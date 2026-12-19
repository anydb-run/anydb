//! Authorized gap reconciliation against the existing source progress row.
//!
//! A crashed writer may have committed only some chunks of its last batch.
//! The interrupted batch identity stays in the single progress row, so an
//! authorized backend can compare a supplied original batch against the
//! persisted mask, fill only missing chunks, and confirm a new safe boundary.
//! Every write validates the current progress row so a stale repair task can
//! never overwrite a newer takeover.
use std::time::Instant;

use anydb_base::{EngineKind, RoleScope, TimeoutBudget};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  Error, FlushState, HOUR_MS, Progress, RecoveryAudit, Result, TiKvUsageStore, UsageRow,
  UsageTarget,
  cancel::{cold_fut, ensure_live},
  codec::decode_value,
  cpu,
  key::{
    InterruptedBatch, SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY,
    SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, UNBOUND_EVIDENCE_HASH, decode_engine_key,
    flush_seq_key, record_table_id,
  },
  owner::{usage_hour, validate_row},
  storage,
  tikv::{
    GapAnchor, MAX_CAS_ROUND, MERGE_CHUNK_CNT, REQUEST_SOURCE, decode_gap_anchor, gap_anchor_key,
    merged_row, sorted_chunks,
  },
};

/// Nonzero identity of the authorized backend operator that writes recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OperatorId(u64);

impl OperatorId {
  /// Builds an authorized operator identity. Zero is never a real operator.
  ///
  /// # Errors
  /// Rejects zero.
  pub fn new(id: u64) -> Result<Self> {
    if id == 0 {
      return Err(Error::InvalidUsage);
    }
    Ok(Self(id))
  }

  /// Raw operator identifier.
  #[inline]
  #[must_use]
  pub const fn get(self) -> u64 {
    self.0
  }
}

/// Authenticated operator principal presented to the privileged gap recovery
/// entry. Only the platform system organization administrator may recover a
/// gap; the derived audit identity binds the recovery record to that login.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorIdentity {
  /// Organization identifier of the authenticated login.
  pub org_id: u64,
  /// Organization routing name of the authenticated login.
  pub org_name: String,
  /// Authenticated role identifier.
  pub role_id: u64,
  /// Authenticated role name.
  pub role_name: String,
  /// Bound user identity, when the login owns one.
  pub user_id: Option<u64>,
  /// Role privilege tier.
  pub scope: RoleScope,
}

impl OperatorIdentity {
  /// Builds a recovery operator principal from one authenticated session.
  #[must_use]
  pub fn new(
    org_id: u64,
    org_name: &str,
    role_id: u64,
    role_name: &str,
    user_id: Option<u64>,
    scope: RoleScope,
  ) -> Self {
    Self {
      org_id,
      org_name: org_name.to_owned(),
      role_id,
      role_name: role_name.to_owned(),
      user_id,
      scope,
    }
  }

  /// Authorizes one platform system organization administrator and derives
  /// the persistent audit identity of that login.
  ///
  /// # Errors
  /// Rejects other organizations, narrower roles and malformed principals.
  pub fn authorize_platform(
    &self,
    platform_org_id: u64,
    platform_org_name: &str,
  ) -> Result<OperatorId> {
    if self.org_id == 0
      || self.org_id != platform_org_id
      || self.org_name != platform_org_name
      || self.role_id == 0
      || self.role_name.is_empty()
      || self.role_name.len() > 128
      || self.scope > RoleScope::OrgAdmin
    {
      return Err(Error::InvalidUsage);
    }
    // Hash every authenticated principal field so a role rename or binding
    // change never inherits an older operator identity.
    let mut raw = Vec::with_capacity(64 + self.org_name.len() + self.role_name.len());
    raw.extend_from_slice(b"anydb-usage-operator-v1");
    raw.extend_from_slice(&self.org_id.to_be_bytes());
    raw.extend_from_slice(&self.role_id.to_be_bytes());
    raw.push(u8::from(self.user_id.is_some()));
    if let Some(user_id) = self.user_id {
      raw.extend_from_slice(&user_id.to_be_bytes());
    }
    raw.extend_from_slice(&(self.org_name.len() as u32).to_be_bytes());
    raw.extend_from_slice(self.org_name.as_bytes());
    raw.extend_from_slice(&(self.role_name.len() as u32).to_be_bytes());
    raw.extend_from_slice(self.role_name.as_bytes());
    let digest = ihash::hash256(&raw);
    let raw_id = u64::from_be_bytes(digest[..8].try_into().map_err(|_| Error::InvalidUsage)?);
    OperatorId::new(raw_id)
  }
}

/// Trusted evidence of the original batch that an interrupted process wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GapEvidence {
  /// Engine keyspace that owns the interrupted source.
  pub engine: EngineKind,
  /// Source node identifier.
  pub node_id: u64,
  /// Process epoch of the interrupted batch.
  pub boot_epoch: u64,
  /// Original batch sequence allocated by that process.
  pub seq: u64,
  /// Exclusive hour proven safe after the original batch is applied.
  pub end_hour: u64,
  /// Original batch rows supplied by the authorized backend.
  pub row_li: Vec<UsageRow>,
}

/// Authorized recovery request bound to one operator identity and evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GapRecovery {
  /// Authorized backend operator.
  pub operator: OperatorId,
  /// Trusted original batch evidence.
  pub evidence: GapEvidence,
}

/// Result of one gap recovery or idempotent replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryReport {
  /// Engine keyspace repaired.
  pub engine: EngineKind,
  /// Source node repaired.
  pub node_id: u64,
  /// Progress before recovery.
  pub before: Progress,
  /// Progress after recovery.
  pub after: Progress,
  /// Chunks actually supplemented by this call.
  pub recovered_commit_chunk_cnt: u32,
  /// Total chunk count of the original batch.
  pub total_chunk_cnt: u32,
  /// Whether the same evidence had already been confirmed.
  pub already_confirmed: bool,
  /// Persisted audit record.
  pub audit: RecoveryAudit,
}

/// Immutable main progress guard captured when one repair starts.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StateGuard {
  progress: Progress,
  boot_epoch: u64,
  seq: u64,
  chunk_cnt: u32,
  chunk_mask: Vec<u8>,
  interrupted: Option<InterruptedBatch>,
  anchor: Option<GapAnchor>,
}

impl StateGuard {
  fn of(state: &FlushState, anchor: Option<GapAnchor>) -> Self {
    Self {
      progress: state.progress,
      boot_epoch: state.boot_epoch,
      seq: state.seq,
      chunk_cnt: state.chunk_cnt,
      chunk_mask: state.chunk_mask.clone(),
      interrupted: state.interrupted.clone(),
      anchor,
    }
  }

  fn matches(&self, state: &FlushState) -> bool {
    self.progress == state.progress
      && self.boot_epoch == state.boot_epoch
      && self.seq == state.seq
      && self.chunk_cnt == state.chunk_cnt
      && self.chunk_mask == state.chunk_mask
      && self.interrupted == state.interrupted
  }
}

fn evidence_hash(evidence: &GapEvidence, chunk_li: &[Vec<&UsageRow>]) -> [u8; 32] {
  let mut raw = Vec::new();
  raw.extend_from_slice(b"anydb-usage-gap-v1");
  raw.push(evidence.engine as u8);
  raw.extend_from_slice(&evidence.node_id.to_be_bytes());
  raw.extend_from_slice(&evidence.boot_epoch.to_be_bytes());
  raw.extend_from_slice(&evidence.seq.to_be_bytes());
  raw.extend_from_slice(&evidence.end_hour.to_be_bytes());
  raw.extend_from_slice(&(chunk_li.len() as u32).to_be_bytes());
  for chunk in chunk_li {
    for row in chunk {
      raw.extend_from_slice(&(row.key.len() as u64).to_be_bytes());
      raw.extend_from_slice(&row.key);
      raw.extend_from_slice(&(row.value.len() as u64).to_be_bytes());
      raw.extend_from_slice(&row.value);
    }
  }
  ihash::hash256(&raw)
}

fn validate_evidence_row(engine: EngineKind, row: &UsageRow, end_hour: u64) -> Result<()> {
  if row.target != UsageTarget::Engine(engine) {
    return Err(Error::InvalidUsage);
  }
  if row.value.is_empty() {
    // Empty values mark activity-directory rows in the sys keyspace, which
    // are not valid evidence for an engine keyspace.
    return Err(Error::InvalidUsage);
  }
  let table = record_table_id(&row.key).ok_or(Error::InvalidUsage)?;
  let hour = match table {
    SYS_USAGE_ENGINE_HOURLY | SYS_USAGE_ENGINE_DAILY => {
      let (_, key, bucket) = decode_engine_key(&row.key).ok_or(Error::InvalidUsage)?;
      let value = decode_value(&row.value).map_err(|_| Error::InvalidUsage)?;
      if key.engine != engine || value.engine() != Some(engine) {
        return Err(Error::InvalidUsage);
      }
      if table == SYS_USAGE_ENGINE_DAILY {
        bucket.checked_mul(24).ok_or(Error::InvalidUsage)?
      } else {
        bucket
      }
    }
    SYS_USAGE_CPU_HOURLY => {
      validate_row(row, SYS_USAGE_CPU_HOURLY).map_err(|_| Error::InvalidUsage)?;
      cpu::validate_value(&row.value).map_err(|_| Error::InvalidUsage)?;
      usage_hour(row, table).map_err(|_| Error::InvalidUsage)?
    }
    SYS_USAGE_STORAGE_HOURLY => {
      validate_row(row, SYS_USAGE_STORAGE_HOURLY).map_err(|_| Error::InvalidUsage)?;
      storage::validate_value(&row.value).map_err(|_| Error::InvalidUsage)?;
      usage_hour(row, table).map_err(|_| Error::InvalidUsage)?
    }
    SYS_USAGE_STORAGE_GAP => {
      validate_row(row, SYS_USAGE_STORAGE_GAP).map_err(|_| Error::InvalidUsage)?;
      storage::validate_gap_value(&row.value).map_err(|_| Error::InvalidUsage)?;
      usage_hour(row, table).map_err(|_| Error::InvalidUsage)?
    }
    _ => return Err(Error::InvalidUsage),
  };
  if hour >= end_hour {
    return Err(Error::InvalidUsage);
  }
  Ok(())
}

fn check_evidence(evidence: &GapEvidence, current_hour: u64) -> Result<usize> {
  if evidence.row_li.is_empty()
    || evidence.end_hour > u64::MAX / HOUR_MS
    || evidence.end_hour > current_hour
  {
    return Err(Error::InvalidUsage);
  }
  let mut seen = HashSet::with_capacity(evidence.row_li.len());
  for row in &evidence.row_li {
    validate_evidence_row(evidence.engine, row, evidence.end_hour)?;
    if !seen.insert(row.key.as_slice()) {
      return Err(Error::InvalidUsage);
    }
  }
  Ok(evidence.row_li.len().div_ceil(MERGE_CHUNK_CNT))
}

struct Prepared<'a> {
  evidence: &'a GapEvidence,
  chunks: Vec<Vec<&'a UsageRow>>,
  chunk_cnt: u32,
  hash: [u8; 32],
  /// Holder-hour tails of storage hourly rows that supplement gap evidence.
  resolved_tail: HashSet<Vec<u8>>,
}

impl<'a> Prepared<'a> {
  fn new(evidence: &'a GapEvidence, current_hour: u64) -> Result<Self> {
    let chunk_cnt = check_evidence(evidence, current_hour)?;
    let chunks = sorted_chunks(&evidence.row_li);
    if chunks.len() != chunk_cnt {
      return Err(Error::InvalidUsage);
    }
    let hash = evidence_hash(evidence, &chunks);
    let mut resolved_tail = HashSet::with_capacity(evidence.row_li.len());
    for row in &evidence.row_li {
      if record_table_id(&row.key) == Some(SYS_USAGE_STORAGE_HOURLY) {
        resolved_tail.insert(storage::StorageGap::key_tail(&row.key)?.to_vec());
      }
    }
    Ok(Self {
      evidence,
      chunks,
      chunk_cnt: u32::try_from(chunk_cnt).map_err(|_| Error::InvalidUsage)?,
      hash,
      resolved_tail,
    })
  }
}

enum StateCheck {
  Proceed,
  Already(RecoveryAudit),
}

fn check_state(
  state: &FlushState,
  guard: &StateGuard,
  evidence: &GapEvidence,
  chunk_cnt: u32,
  hash: &[u8; 32],
  operator: u64,
) -> Result<StateCheck> {
  if let Progress::Closed(after_hour) = state.progress {
    if let Some(audit) = &state.recovery
      && state.interrupted.is_none()
      && audit.operator == operator
      && audit.node_id == evidence.node_id
      && audit.boot_epoch == evidence.boot_epoch
      && audit.seq == evidence.seq
      && audit.chunk_cnt == chunk_cnt
      && audit.evidence_hash == *hash
      && audit.after == Progress::Closed(after_hour)
    {
      return Ok(StateCheck::Already(audit.clone()));
    }
    return Err(Error::InvalidUsage);
  }
  if !guard.matches(state) {
    return Err(Error::StaleWriter);
  }
  let Progress::Gap(last_hour) = state.progress else {
    return Err(Error::InvalidUsage);
  };
  if evidence.end_hour < last_hour {
    return Err(Error::InvalidUsage);
  }
  if let Some(batch) = &state.interrupted {
    if batch.boot_epoch != evidence.boot_epoch
      || batch.seq != evidence.seq
      || batch.chunk_cnt != chunk_cnt
    {
      return Err(Error::InvalidUsage);
    }
    if batch.evidence_hash != UNBOUND_EVIDENCE_HASH && batch.evidence_hash != *hash {
      return Err(Error::Conflict { attempt: 0 });
    }
  } else {
    let anchor = guard.anchor.ok_or(Error::InvalidUsage)?;
    if anchor.boot_epoch != evidence.boot_epoch || anchor.seq != evidence.seq {
      return Err(Error::InvalidUsage);
    }
  }
  Ok(StateCheck::Proceed)
}

async fn read_state<B: KvClient>(
  backend: &B,
  target: UsageTarget,
  node_id: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<FlushState>> {
  ensure_live(budget, abort)?;
  let ts = cold_fut(|| backend.tso()).await?;
  let key = flush_seq_key(target, node_id);
  let value_li = cold_fut(|| {
    backend.get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    })
  })
  .await?;
  match value_li.first() {
    None | Some(None) => Ok(None),
    Some(Some(raw)) => Ok(Some(crate::decode_flush_state(raw)?)),
  }
}

async fn read_gap_anchor<B: KvClient>(
  backend: &B,
  target: UsageTarget,
  node_id: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<GapAnchor>> {
  ensure_live(budget, abort)?;
  let ts = cold_fut(|| backend.tso()).await?;
  let key = gap_anchor_key(target, node_id);
  let value_li = cold_fut(|| {
    backend.get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    })
  })
  .await?;
  match value_li.first() {
    None | Some(None) => Ok(None),
    Some(Some(raw)) => Ok(Some(decode_gap_anchor(raw)?)),
  }
}

struct RecoveryTx<'a, B: KvClient> {
  backend: &'a B,
  target: UsageTarget,
  evidence: &'a GapEvidence,
  guard: StateGuard,
  chunk_cnt: u32,
  hash: [u8; 32],
  resolved_tail: HashSet<Vec<u8>>,
  operator: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl<B: KvClient> RecoveryTx<'_, B> {
  async fn commit_chunk(&mut self, chunk_idx: u32, chunk: &[&UsageRow]) -> Result<bool> {
    let seq_key = flush_seq_key(self.target, self.evidence.node_id);
    for round in 0..MAX_CAS_ROUND {
      ensure_live(self.budget, self.abort)?;
      let start_ts = cold_fut(|| self.backend.tso()).await?;
      let mut key_li = Vec::with_capacity(chunk.len() + 1);
      key_li.push(seq_key.to_vec());
      for row in chunk {
        key_li.push(row.key.to_vec());
      }
      let value_li = cold_fut(|| {
        self.backend.get(GetReq {
          key_li,
          ts: start_ts,
          mode: ReadMode::Leader,
          budget: self.budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
      })
      .await?;
      let remote = match value_li.first() {
        Some(Some(raw)) => crate::decode_flush_state(raw)?,
        _ => return Err(Error::InvalidUsage),
      };
      match check_state(
        &remote,
        &self.guard,
        self.evidence,
        self.chunk_cnt,
        &self.hash,
        self.operator,
      )? {
        StateCheck::Proceed => {}
        StateCheck::Already(_) => return Ok(false),
      }
      let done = remote
        .interrupted
        .as_ref()
        .is_some_and(|batch| batch.is_done(chunk_idx));
      let need_bind = remote
        .interrupted
        .as_ref()
        .is_none_or(|batch| batch.evidence_hash == UNBOUND_EVIDENCE_HASH);
      if done && !need_bind {
        return Ok(false);
      }
      let mut state = remote;
      let mut mutation_li = Vec::with_capacity(chunk.len() + 1);
      for (row_idx, row) in chunk.iter().enumerate() {
        let existing = value_li
          .get(row_idx + 1)
          .ok_or(Error::CorruptValue)?
          .as_deref();
        let clear_gap = record_table_id(&row.key) == Some(SYS_USAGE_STORAGE_GAP)
          && self
            .resolved_tail
            .contains(storage::StorageGap::key_tail(&row.key)?);
        // A done chunk only accepts newly supplemented rows when binding
        // captured evidence, never a replay of already committed deltas.
        if done && !clear_gap && !(need_bind && existing.is_none()) {
          continue;
        }
        if clear_gap {
          if let Some(cleared) = storage::StorageGap::clear_evidence(row, existing)? {
            if cleared.is_empty() {
              mutation_li.push(MutationEntry::delete(row.key.as_slice()));
            } else {
              mutation_li.push(MutationEntry::put(row.key.as_slice(), &cleared));
            }
          }
        } else if let Some(merged) = merged_row(self.target, row, existing, state.progress)? {
          mutation_li.push(MutationEntry::put(row.key.as_slice(), &merged));
        }
      }
      let batch = match state.interrupted.as_mut() {
        Some(batch) => {
          if batch.evidence_hash == UNBOUND_EVIDENCE_HASH {
            batch.evidence_hash = self.hash;
          }
          batch
        }
        None => state.interrupted.insert(InterruptedBatch {
          boot_epoch: self.evidence.boot_epoch,
          seq: self.evidence.seq,
          chunk_cnt: self.chunk_cnt,
          chunk_mask: vec![0; FlushState::mask_len(self.chunk_cnt)],
          evidence_hash: self.hash,
        }),
      };
      batch.mark(chunk_idx);
      mutation_li.push(
        MutationEntry::put(seq_key.as_slice(), &state.encode()).with_assertion(Assertion::Exist),
      );
      match cold_fut(|| {
        commit_mutation_li_at(
          self.backend,
          start_ts,
          mutation_li,
          seq_key.as_slice(),
          self.budget,
          REQUEST_SOURCE,
        )
      })
      .await
      {
        Ok(_) => {
          self.guard = StateGuard::of(&state, self.guard.anchor);
          return Ok(!done);
        }
        Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
          cold_fut(|| anydb_base::cas_backoff_wait(round.saturating_add(1), self.budget)).await?;
        }
        Err(err) if is_cas_conflict(&err) => {
          return Err(Error::Conflict {
            attempt: MAX_CAS_ROUND,
          });
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn confirm(&self) -> Result<RecoveryAudit> {
    let seq_key = flush_seq_key(self.target, self.evidence.node_id);
    for round in 0..MAX_CAS_ROUND {
      ensure_live(self.budget, self.abort)?;
      let start_ts = cold_fut(|| self.backend.tso()).await?;
      let value_li = cold_fut(|| {
        self.backend.get(GetReq {
          key_li: vec![seq_key.to_vec()],
          ts: start_ts,
          mode: ReadMode::Leader,
          budget: self.budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
      })
      .await?;
      let mut state = match value_li.first() {
        Some(Some(raw)) => crate::decode_flush_state(raw)?,
        _ => return Err(Error::InvalidUsage),
      };
      match check_state(
        &state,
        &self.guard,
        self.evidence,
        self.chunk_cnt,
        &self.hash,
        self.operator,
      )? {
        StateCheck::Proceed => {}
        StateCheck::Already(audit) => return Ok(audit),
      }
      let batch = state.interrupted.as_ref().ok_or(Error::InvalidUsage)?;
      if !batch.complete() {
        return Err(Error::InvalidUsage);
      }
      let before = state.progress;
      let after = Progress::Closed(self.evidence.end_hour);
      let audit = RecoveryAudit {
        operator: self.operator,
        node_id: self.evidence.node_id,
        boot_epoch: self.evidence.boot_epoch,
        seq: self.evidence.seq,
        chunk_cnt: self.chunk_cnt,
        evidence_hash: self.hash,
        before,
        after,
      };
      state.progress = after;
      state.interrupted = None;
      state.recovery = Some(audit.clone());
      let mut mutation_li = vec![
        MutationEntry::put(seq_key.as_slice(), &state.encode()).with_assertion(Assertion::Exist),
      ];
      if self.guard.anchor.is_some() {
        mutation_li.push(MutationEntry::delete(
          gap_anchor_key(self.target, self.evidence.node_id).as_slice(),
        ));
      }
      match cold_fut(|| {
        commit_mutation_li_at(
          self.backend,
          start_ts,
          mutation_li,
          seq_key.as_slice(),
          self.budget,
          REQUEST_SOURCE,
        )
      })
      .await
      {
        Ok(_) => return Ok(audit),
        Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
          cold_fut(|| anydb_base::cas_backoff_wait(round.saturating_add(1), self.budget)).await?;
        }
        Err(err) if is_cas_conflict(&err) => {
          return Err(Error::Conflict {
            attempt: MAX_CAS_ROUND,
          });
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }
}

async fn noop_chunk_hook(_chunk_idx: u32) -> Result<()> {
  Ok(())
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Reconciles one interrupted source from authorized original-batch
  /// evidence. Missing chunks are supplemented in the same keyspace as the
  /// progress row, then the gap is confirmed as a closed boundary only after
  /// validating the current progress row.
  ///
  /// # Errors
  /// Rejects missing or mismatched evidence, stale repairs after a takeover,
  /// cancellation, timeouts and store failures. A failed call leaves the gap.
  pub async fn recover_gap(
    &self,
    recovery: &GapRecovery,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<RecoveryReport> {
    self
      .recover_gap_with_hook(recovery, budget, abort, noop_chunk_hook)
      .await
  }

  /// Reconciles one interrupted source and invokes `on_chunk` after each chunk
  /// step of the bounded loop.
  ///
  /// The hook is the deterministic scheduling boundary for tests and embedded
  /// callers that need to interleave takeover or cancellation between chunks.
  ///
  /// # Errors
  /// Propagates hook errors together with the failures of [`Self::recover_gap`].
  pub async fn recover_gap_with_hook(
    &self,
    recovery: &GapRecovery,
    budget: TimeoutBudget,
    abort: &AbortToken,
    mut on_chunk: impl AsyncFnMut(u32) -> Result<()>,
  ) -> Result<RecoveryReport> {
    let Prepared {
      evidence,
      chunks,
      chunk_cnt,
      hash,
      resolved_tail,
    } = Prepared::new(&recovery.evidence, {
      let now_ms = self.physical_now_ms(budget, abort).await?;
      now_ms / HOUR_MS
    })?;
    let operator = recovery.operator.get();
    let target = UsageTarget::Engine(evidence.engine);
    let backend = self.client(target)?;
    ensure_live(budget, abort)?;
    let initial = read_state(backend, target, evidence.node_id, budget, abort)
      .await?
      .ok_or(Error::InvalidUsage)?;
    let initial_anchor = read_gap_anchor(backend, target, evidence.node_id, budget, abort).await?;
    let guard = StateGuard::of(&initial, initial_anchor);
    let gap_last = match check_state(&initial, &guard, evidence, chunk_cnt, &hash, operator)? {
      StateCheck::Proceed => {
        let Progress::Gap(last) = initial.progress else {
          return Err(Error::InvalidUsage);
        };
        last
      }
      StateCheck::Already(audit) => {
        return Ok(RecoveryReport {
          engine: evidence.engine,
          node_id: evidence.node_id,
          before: audit.before,
          after: audit.after,
          recovered_commit_chunk_cnt: 0,
          total_chunk_cnt: chunk_cnt,
          already_confirmed: true,
          audit,
        });
      }
    };
    let mut tx = RecoveryTx {
      backend,
      target,
      evidence,
      guard,
      chunk_cnt,
      hash,
      resolved_tail,
      operator,
      budget,
      abort,
    };
    let mut recovered_chunk_cnt = 0_u32;
    for (idx, chunk) in chunks.iter().enumerate() {
      ensure_live(budget, abort)?;
      let idx = u32::try_from(idx).map_err(|_| Error::InvalidUsage)?;
      if tx.commit_chunk(idx, chunk).await? {
        recovered_chunk_cnt = recovered_chunk_cnt.saturating_add(1);
      }
      on_chunk(idx).await?;
    }
    ensure_live(budget, abort)?;
    let audit = tx.confirm().await?;
    Ok(RecoveryReport {
      engine: evidence.engine,
      node_id: evidence.node_id,
      before: Progress::Gap(gap_last),
      after: audit.after,
      recovered_commit_chunk_cnt: recovered_chunk_cnt,
      total_chunk_cnt: chunk_cnt,
      already_confirmed: false,
      audit,
    })
  }
}
