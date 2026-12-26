//! Durable shard-local 2PC participant storing intents, primary refs, and txn decisions in LSM WAL.

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine, LsmErr};
use anydb_spi_kv::{CommitRes, KeyVersion, KvErr, KvResult, WriteCond, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcErr, HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use crate::{
  mvcc::{
    decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, encode_intent_key,
    encode_mvcc_key, encode_mvcc_val_owned, encode_txn_key, encode_user_end, encode_user_prefix,
  },
  participant_codec::{
    decode_intent_record_with_flag, decode_txn_record, encode_intent_from_write_op,
    encode_txn_record,
  },
  store::KeyGateMgr,
};

/// Operation stored inside a durable 2PC [`IntentRecord`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentOp {
  /// Pessimistic lock with no staged mutation.
  LockOnly,
  /// Prewritten `Put` mutation waiting for commit decision.
  Put(Vec<u8>),
  /// Prewritten `Delete` tombstone waiting for commit decision.
  Delete,
}

/// Durable prewrite lock/intent persisted in the participant shard's LSM/WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key identifying the coordinator's commit-point shard.
  pub primary_key: Vec<u8>,
  /// Staged mutation or lock-only marker.
  pub op: IntentOp,
  /// Low-byte CDC anti-loop origin tag.
  pub txn_source: u8,
  /// Wall-clock expiration deadline in milliseconds for stale lock cleanup.
  pub expire_ms: u64,
}

/// Authoritative per-shard transaction lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnDecision {
  /// Prepared on this participant; awaiting primary commit or abort.
  Pending,
  /// Atomically committed at `commit_ts`.
  Committed {
    /// Authoritative HLC commit timestamp.
    commit_ts: HlcTs,
  },
  /// Atomically aborted and rolled back.
  Aborted,
}

/// Durable transaction decision record persisted in the participant shard's LSM/WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key identifying the commit-point shard.
  pub primary_key: Vec<u8>,
  /// Whether this shard hosts `primary_key`.
  pub is_primary: bool,
  /// Durable decision state.
  pub decision: TxnDecision,
  /// Sorted keys locked/prepared by this transaction on this shard.
  pub key_li: Vec<Vec<u8>>,
}

/// Single key mutation submitted in a 2PC `prepare` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareItem {
  /// User key bytes.
  pub key: Vec<u8>,
  /// Mutation payload.
  pub op: WriteOp,
  /// Optional CAS precondition verified under lock before persisting the intent.
  pub cond: WriteCond,
  /// Low-byte CDC origin tag.
  pub txn_source: u8,
  /// Effective conflict-check timestamp (`start_ts` or pessimistic `lock_ts`).
  pub conflict_ts: HlcTs,
}

/// 2PC `prepare` (prewrite) request for one participant shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareReq {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key used as single atomic commit point.
  pub primary_key: Vec<u8>,
  /// Whether this shard owns `primary_key`.
  pub is_primary: bool,
  /// Lock time-to-live in milliseconds anchored on participant HLC clock.
  pub lock_ttl_ms: u64,
  /// Mutations targeting this shard.
  pub item_li: Vec<PrepareItem>,
}

/// Result returned by querying a participant or primary shard for transaction status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnStatus {
  /// No durable transaction record exists for `(txn_id, start_ts)`.
  Unknown,
  /// Prepared and still awaiting final commit/abort resolution.
  Pending {
    /// Lock expiration deadline in milliseconds from the primary/participant intent.
    expire_ms: u64,
    /// Primary key recorded on the transaction.
    primary_key: Vec<u8>,
  },
  /// Committed at `commit_ts`.
  Committed {
    /// Authoritative HLC commit timestamp.
    commit_ts: HlcTs,
  },
  /// Explicitly aborted.
  Aborted,
}

/// Outcome of inspecting a durable intent during an MVCC read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentReadAction {
  /// No conflicting intent affects `read_ts`.
  Clear,
  /// Active intent found at `start_ts <= read_ts`; caller must resolve `intent.primary_key`.
  Resolve(IntentRecord),
}

pub(crate) fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch { expected, actual },
    other => KvErr::Internal(other.to_string().into()),
  }
}

pub(crate) fn map_hlc_err(err: HlcErr) -> KvErr {
  KvErr::Internal(err.to_string().into())
}

pub(crate) async fn read_intent_raw_only<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<(IntentRecord, bool)>> {
  let ikey = encode_intent_key(key);
  let Some(raw) = engine.get(&ikey).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_intent_record_with_flag(&raw).map(Some)
}

pub(crate) async fn read_intent_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<IntentRecord>> {
  let Some((mut rec, pk_in_txn)) = read_intent_raw_only(engine, key).await? else {
    return Ok(None);
  };
  if pk_in_txn
    && rec.primary_key.is_empty()
    && let Some(txn) = read_txn_raw(engine, rec.start_ts, rec.txn_id).await?
  {
    rec.primary_key = txn.primary_key;
  }
  Ok(Some(rec))
}

pub(crate) async fn read_txn_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_ts: HlcTs,
  txn_id: u64,
) -> KvResult<Option<TxnRecord>> {
  let tkey = encode_txn_key(start_ts, txn_id);
  let Some(raw) = engine.get(&tkey).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_txn_record(&raw).map(Some)
}

pub(crate) type LatestMvccEntry = (HlcTs, Option<Vec<u8>>);
pub(crate) type IntentAndLatest = (Option<(IntentRecord, bool)>, Option<LatestMvccEntry>);

pub(crate) async fn read_intent_and_latest<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<IntentAndLatest> {
  let start = encode_user_prefix(key);
  let end = encode_user_end(key);
  let rows = cold_stack(engine.scan(&start, &end, false, 2))
    .await
    .map_err(map_lsm_err)?;
  let mut iter = rows.into_iter();
  let Some((k0, v0)) = iter.next() else {
    return Ok((None, None));
  };
  if decode_intent_key_slice(&k0) == Some(key) {
    let intent = decode_intent_record_with_flag(&v0)?;
    let latest = match iter.next() {
      Some((k1, v1)) => {
        let (uk, ts) = decode_mvcc_key_slice(&k1)
          .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
        if uk == key {
          let val = decode_mvcc_val(&v1)
            .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
            .map(<[u8]>::to_vec);
          Some((ts, val))
        } else {
          None
        }
      }
      None => None,
    };
    return Ok((Some(intent), latest));
  }
  let (uk, ts) =
    decode_mvcc_key_slice(&k0).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
  if uk != key {
    return Ok((None, None));
  }
  let val = decode_mvcc_val(&v0)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
    .map(<[u8]>::to_vec);
  Ok((None, Some((ts, val))))
}

fn check_write_cond(cond: WriteCond, latest: Option<&LatestMvccEntry>) -> KvResult<()> {
  match cond {
    WriteCond::None => Ok(()),
    WriteCond::IfAbsent => {
      if matches!(latest, Some((_, Some(_)))) {
        Err(KvErr::AlreadyExists)
      } else {
        Ok(())
      }
    }
    WriteCond::IfPresent => {
      if matches!(latest, Some((_, Some(_)))) {
        Ok(())
      } else {
        Err(KvErr::KeyNotFound)
      }
    }
    WriteCond::IfVersion(expected) => match latest {
      Some((ts, Some(_))) if KeyVersion::from_hlc(*ts) == expected => Ok(()),
      _ => Err(KvErr::VersionMismatch),
    },
  }
}

fn intent_matches_item(intent: &IntentRecord, item: &PrepareItem) -> bool {
  if intent.txn_source != item.txn_source {
    return false;
  }
  match (&intent.op, &item.op) {
    (IntentOp::Put(a), WriteOp::Put(b)) => a == b,
    (IntentOp::Delete, WriteOp::Delete) => true,
    _ => false,
  }
}

/// Reads any active durable intent on `key` for a reader at `read_ts`.
pub async fn check_intent_for_read<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  read_ts: HlcTs,
) -> KvResult<IntentReadAction> {
  let Some(intent) = read_intent_raw(engine, key).await? else {
    return Ok(IntentReadAction::Clear);
  };
  if intent.start_ts > read_ts {
    return Ok(IntentReadAction::Clear);
  }
  Ok(IntentReadAction::Resolve(intent))
}

const INTENT_SCAN_PAGE_MIN: usize = 16;
const INTENT_SCAN_PAGE_MAX: usize = 256;

type IntentEntry = (Vec<u8>, IntentRecord);
type TxnPkKey = (u64, u64, u32);
type PrimaryKeyCache = HashMap<TxnPkKey, Vec<u8>>;

/// Scans at most `limit` active durable intents in `[start_key, end_key)` in scan order,
/// returning `(items, has_more)`.
pub async fn scan_intents_page<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
  reverse: bool,
  limit: usize,
) -> KvResult<(Vec<IntentEntry>, bool)> {
  if !end_key.is_empty() && start_key > end_key {
    return Err(KvErr::InvalidRange);
  }
  if limit == 0 || (!end_key.is_empty() && start_key == end_key) {
    return Ok((Vec::new(), false));
  }
  let mut cur_start = if start_key.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(start_key)
  };
  let mut cur_end = if end_key.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end_key)
  };
  let mut out = Vec::with_capacity(limit.min(INTENT_SCAN_PAGE_MAX));
  let mut pk_cache: PrimaryKeyCache = HashMap::new();
  loop {
    let fetch_lim = limit
      .saturating_sub(out.len())
      .saturating_add(1)
      .clamp(INTENT_SCAN_PAGE_MIN, INTENT_SCAN_PAGE_MAX);
    let rows = cold_stack(engine.scan(&cur_start, &cur_end, reverse, fetch_lim))
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, false));
    }
    let mut last_raw_key = Vec::new();
    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      let Some(user_slice) = decode_intent_key_slice(&last_raw_key) else {
        continue;
      };
      if user_slice < start_key || (!end_key.is_empty() && user_slice >= end_key) {
        continue;
      }
      if out.len() >= limit {
        return Ok((out, true));
      }
      let user_k = user_slice.to_vec();
      let (mut rec, pk_in_txn) = decode_intent_record_with_flag(&raw_v)?;
      if pk_in_txn && rec.primary_key.is_empty() {
        let cache_k = (rec.txn_id, rec.start_ts.physical_ms, rec.start_ts.logical);
        if let Some(pk) = pk_cache.get(&cache_k) {
          rec.primary_key.clone_from(pk);
        } else if let Some(txn) = read_txn_raw(engine, rec.start_ts, rec.txn_id).await? {
          pk_cache.insert(cache_k, txn.primary_key.clone());
          rec.primary_key = txn.primary_key;
        }
      }
      out.push((user_k, rec));
    }
    if row_cnt < fetch_lim {
      return Ok((out, false));
    }
    if reverse {
      if last_raw_key <= cur_start {
        return Ok((out, false));
      }
      cur_end = last_raw_key;
    } else {
      cur_start = if let Some(uk) = decode_intent_key_slice(&last_raw_key) {
        encode_user_end(uk)
      } else if let Some((uk, _)) = decode_mvcc_key_slice(&last_raw_key) {
        encode_user_end(uk)
      } else {
        last_raw_key.push(0);
        last_raw_key
      };
      if !cur_end.is_empty() && cur_start >= cur_end {
        return Ok((out, false));
      }
    }
  }
}

/// Narrows `[start_key, end_key)` to cover up to a full page bounded by `boundary_key`.
pub fn bound_intent_window(
  start_key: &[u8],
  end_key: &[u8],
  boundary_key: Option<&[u8]>,
  reverse: bool,
) -> (Vec<u8>, Vec<u8>) {
  let Some(bound_k) = boundary_key else {
    return (start_key.to_vec(), end_key.to_vec());
  };
  if reverse {
    let bounded_start = if bound_k > start_key {
      bound_k.to_vec()
    } else {
      start_key.to_vec()
    };
    (bounded_start, end_key.to_vec())
  } else {
    let mut next = bound_k.to_vec();
    next.push(0);
    let bounded_end = if end_key.is_empty() || next.as_slice() < end_key {
      next
    } else {
      end_key.to_vec()
    };
    (start_key.to_vec(), bounded_end)
  }
}

/// Finds the first active intent in `[start_key, end_key)` with `intent.start_ts <= read_ts`
/// along scan direction `reverse`, scanning bounded pages rather than loading the full range.
pub async fn find_blocking_intent_in_window<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
  read_ts: HlcTs,
  reverse: bool,
  page_hint: usize,
) -> KvResult<Option<(Vec<u8>, IntentRecord)>> {
  if !end_key.is_empty() && start_key >= end_key {
    return Ok(None);
  }
  let mut cur_start = start_key.to_vec();
  let mut cur_end = end_key.to_vec();
  let mut page_lim = page_hint.clamp(1, INTENT_SCAN_PAGE_MAX);
  loop {
    let (items, has_more) =
      scan_intents_page(engine, &cur_start, &cur_end, reverse, page_lim).await?;
    for (user_k, intent) in &items {
      if intent.start_ts <= read_ts {
        return Ok(Some((user_k.clone(), intent.clone())));
      }
    }
    if !has_more {
      return Ok(None);
    }
    let Some((last_k, _)) = items.last() else {
      return Ok(None);
    };
    if reverse {
      cur_end = last_k.clone();
    } else {
      let mut next = last_k.clone();
      next.push(0);
      cur_start = next;
    }
    if !cur_end.is_empty() && cur_start >= cur_end {
      return Ok(None);
    }
    page_lim = page_lim
      .saturating_mul(2)
      .clamp(INTENT_SCAN_PAGE_MIN, INTENT_SCAN_PAGE_MAX);
  }
}

/// Scans all active durable intents falling inside user range `[start_key, end_key)`.
pub async fn scan_intents_in_range<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
) -> KvResult<Vec<(Vec<u8>, IntentRecord)>> {
  if !end_key.is_empty() && start_key >= end_key {
    return Ok(Vec::new());
  }
  let mut cur_start = start_key.to_vec();
  let mut out = Vec::new();
  loop {
    let (page, has_more) =
      scan_intents_page(engine, &cur_start, end_key, false, INTENT_SCAN_PAGE_MAX).await?;
    let last_key = page.last().map(|(k, _)| k.clone());
    out.extend(page);
    if !has_more {
      break;
    }
    let Some(mut next) = last_key else {
      break;
    };
    next.push(0);
    if !end_key.is_empty() && next.as_slice() >= end_key {
      break;
    }
    cur_start = next;
  }
  Ok(out)
}

/// Input batch and timestamps for a single-shard atomic MVCC commit.
pub struct SingleCommitSpec {
  /// Transaction start timestamp used to validate write preconditions.
  pub start_ts: HlcTs,
  /// Assigned commit timestamp written to MVCC keys.
  pub commit_ts: HlcTs,
  /// Write items staged for atomic commit.
  pub item_li: Vec<PrepareItem>,
}

impl PrepareReq {
  /// Atomically commits a single-shard batch under an explicit [`KeyGateMgr`].
  pub async fn single_commit_with_gate<
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
  >(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    start_ts: HlcTs,
    commit_ts: HlcTs,
    item_li: Vec<PrepareItem>,
    gate: &KeyGateMgr,
  ) -> KvResult<CommitRes> {
    let spec = SingleCommitSpec {
      start_ts,
      commit_ts,
      item_li,
    };
    Self::single_commit_with_observer(engine, clock, gate, spec, |_| Ok(()), |_, _, _| {}).await
  }

  /// Atomically commits a single-shard batch under an explicit [`KeyGateMgr`],
  /// running `pre_write_check` inside the key gate.
  pub async fn single_commit_with_guard<O, D, W, F>(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    gate: &KeyGateMgr,
    spec: SingleCommitSpec,
    pre_write_check: F,
  ) -> KvResult<CommitRes>
  where
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
    F: FnMut(&[PrepareItem]) -> KvResult<()>,
  {
    Self::single_commit_with_observer(engine, clock, gate, spec, pre_write_check, |_, _, _| {})
      .await
  }

  pub(crate) async fn single_commit_with_observer<O, D, W, F, M>(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    gate: &KeyGateMgr,
    spec: SingleCommitSpec,
    mut pre_write_check: F,
    mut on_checked_item: M,
  ) -> KvResult<CommitRes>
  where
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
    F: FnMut(&[PrepareItem]) -> KvResult<()>,
    M: FnMut(&[u8], &WriteOp, Option<&[u8]>),
  {
    let SingleCommitSpec {
      start_ts,
      commit_ts,
      mut item_li,
    } = spec;
    if commit_ts <= start_ts {
      return Err(KvErr::Conflict);
    }
    let _commit_guard = engine.begin_commit_ts(commit_ts.physical_ms, commit_ts.logical);
    let _ = clock.observe(commit_ts).map_err(map_hlc_err)?;
    if item_li.is_empty() {
      return Ok(CommitRes { commit_ts });
    }
    item_li.sort_by(|a, b| a.key.cmp(&b.key));
    for pair in item_li.windows(2) {
      if pair[0].key == pair[1].key {
        return Err(KvErr::Conflict);
      }
    }
    let key_li: Vec<Vec<u8>> = item_li.iter().map(|i| i.key.clone()).collect();
    let _key_guard_li = gate.acquire_key_gate_li(engine.shard_id(), &key_li).await;
    pre_write_check(&item_li)?;

    for item in &item_li {
      let (intent_opt, latest) = read_intent_and_latest(engine, &item.key).await?;
      if intent_opt.is_some() {
        return Err(KvErr::KeyLocked);
      }
      if let Some((latest_ts, _)) = &latest
        && *latest_ts > item.conflict_ts
      {
        return Err(KvErr::Conflict);
      }
      check_write_cond(item.cond, latest.as_ref())?;
      on_checked_item(
        &item.key,
        &item.op,
        latest.as_ref().and_then(|(_, v)| v.as_deref()),
      );
    }
    let mut wal_op_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(&item.key, commit_ts),
        encode_mvcc_val_owned(item.op, item.txn_source),
      ));
    }
    engine
      .write_batch(wal_op_li, Some(DurabilityMode::SyncWal))
      .await
      .map_err(map_lsm_err)?;
    Ok(CommitRes { commit_ts })
  }
}

/// Atomically prewrites intents, primary key refs, and `Pending` txn record under an explicit [`KeyGateMgr`].
///
/// Idempotent across retries and restarts; merges `req.start_ts` into `clock` and returns a
/// strictly larger observed timestamp.
pub async fn participant_prepare_with_gate<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: PrepareReq,
  gate: &KeyGateMgr,
) -> KvResult<HlcTs> {
  participant_prepare_inner(engine, clock, gate, req, |_| Ok(())).await
}

/// Atomically prewrites intents under an explicit [`KeyGateMgr`], running `pre_write_check`
/// inside the txn and key gates.
pub async fn participant_prepare_with_guard<O, D, W, F>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  gate: &KeyGateMgr,
  req: PrepareReq,
  pre_write_check: F,
) -> KvResult<HlcTs>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
  F: FnMut(&[PrepareItem]) -> KvResult<()>,
{
  participant_prepare_inner(engine, clock, gate, req, pre_write_check).await
}

async fn participant_prepare_inner<O, D, W, F>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  gate: &KeyGateMgr,
  mut req: PrepareReq,
  mut pre_write_check: F,
) -> KvResult<HlcTs>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
  F: FnMut(&[PrepareItem]) -> KvResult<()>,
{
  if req.item_li.is_empty() || req.primary_key.is_empty() {
    return Err(KvErr::InvalidRange);
  }
  let observed_ts = clock.observe(req.start_ts).map_err(map_hlc_err)?;
  req.item_li.sort_by(|a, b| a.key.cmp(&b.key));
  for pair in req.item_li.windows(2) {
    if pair[0].key == pair[1].key {
      return Err(KvErr::Conflict);
    }
  }

  let shard_id = engine.shard_id();
  let key_li: Vec<Vec<u8>> = req.item_li.iter().map(|i| i.key.clone()).collect();
  let _txn_guard = gate
    .acquire_txn_gate(shard_id, req.txn_id, req.start_ts)
    .await;
  let _key_guard_li = gate.acquire_key_gate_li(shard_id, &key_li).await;
  pre_write_check(&req.item_li)?;

  if let Some(existing) = read_txn_raw(engine, req.start_ts, req.txn_id).await? {
    return match existing.decision {
      TxnDecision::Aborted | TxnDecision::Committed { .. } => Err(KvErr::Conflict),
      TxnDecision::Pending => {
        if existing.primary_key != req.primary_key
          || existing.is_primary != req.is_primary
          || existing.key_li != key_li
        {
          return Err(KvErr::Conflict);
        }
        for item in &req.item_li {
          let Some((intent, _)) = read_intent_raw_only(engine, &item.key).await? else {
            return Err(KvErr::Conflict);
          };
          if intent.txn_id != req.txn_id
            || intent.start_ts != req.start_ts
            || (!intent.primary_key.is_empty() && intent.primary_key != req.primary_key)
            || !intent_matches_item(&intent, item)
          {
            return Err(KvErr::Conflict);
          }
        }
        Ok(observed_ts)
      }
    };
  }

  let mut wal_op_li = Vec::with_capacity(req.item_li.len() + 1);
  let expire_ms = observed_ts.physical_ms.saturating_add(req.lock_ttl_ms);
  for item in &req.item_li {
    let (intent_opt, latest) = read_intent_and_latest(engine, &item.key).await?;
    if let Some((intent, _)) = intent_opt
      && (intent.txn_id != req.txn_id || intent.start_ts != req.start_ts)
    {
      return Err(KvErr::KeyLocked);
    }
    if let Some((latest_ts, _)) = &latest
      && *latest_ts > item.conflict_ts
    {
      return Err(KvErr::Conflict);
    }
    check_write_cond(item.cond, latest.as_ref())?;

    wal_op_li.push(WalOp::put(
      encode_intent_key(&item.key),
      encode_intent_from_write_op(
        req.txn_id,
        req.start_ts,
        expire_ms,
        item.txn_source,
        &item.op,
      )?,
    ));
  }

  let txn_rec = TxnRecord {
    txn_id: req.txn_id,
    start_ts: req.start_ts,
    primary_key: req.primary_key,
    is_primary: req.is_primary,
    decision: TxnDecision::Pending,
    key_li,
  };
  wal_op_li.push(WalOp::put(
    encode_txn_key(req.start_ts, req.txn_id),
    encode_txn_record(&txn_rec)?,
  ));
  engine
    .write_batch(wal_op_li, Some(DurabilityMode::SyncWal))
    .await
    .map_err(map_lsm_err)?;
  Ok(observed_ts)
}
