//! Low-level KV snapshot scans, epoch CAS loops, and sparse database directory operations.

use core::cell::{Cell, RefCell};
use std::time::Instant;

use anydb_base::{DatabaseId, Error as BaseError, TenantId, TimeoutBudget, cas_backoff_wait};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use anydb_valkey_store::{
  Error as StoreError, Result as StoreResult, db_end, parse_db_id_from_user_key, tenant_end,
  tenant_prefix,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  backend::{StoreHandle, ValkeyBackend, ValkeyDataStore},
  error::{Error, Result},
  meta_codec::{
    DBM_PREFIX, META_PREFIX_LEN, db_map_key, decode_db_map_key, decode_epoch, encode_epoch,
    epoch_key, strip_entry_name, tenant_prefix_range,
  },
};

pub(crate) const META_SCAN_PAGE: u32 = 1_024;
pub(crate) const META_CAS_MAX_RETRY: u32 = 8;
pub(crate) const SESSION_ACL_COOLDOWN_MS: u64 = 1_000;
const NEG_CACHE_TTL_MS: u64 = 500;
const NEG_CACHE_CAP: usize = 256;

macro_rules! with_kv_client {
  ($store:expr, $client:ident => $body:expr) => {
    match $store {
      ValkeyDataStore::TiKv($client) => $body,
      #[cfg(feature = "mock")]
      ValkeyDataStore::Mock($client) => $body,
    }
  };
}

pub(crate) enum CasOutcome {
  Committed { prev_epoch: u64, next_epoch: u64 },
  StaleEpoch,
}

#[derive(Default)]
struct TenantAclState {
  epoch: u64,
  last_sync_ms: u64,
  neg_user_map: HashMap<LocalHipStr<'static>, (u64, u64)>,
}

/// Core-local cached ACL sync epoch and negative login cache indexed by tenant id.
#[derive(Default)]
pub(crate) struct AclEpochMap {
  tenant_map: RefCell<HashMap<TenantId, TenantAclState>>,
  cooldown_ms: Cell<u64>,
}

impl AclEpochMap {
  /// Updates the optional minimum interval between KV ACL epoch probes.
  pub(crate) fn set_cooldown_ms(&self, ms: u64) {
    self.cooldown_ms.set(ms);
  }

  pub(crate) fn cooldown_ms(&self) -> u64 {
    self.cooldown_ms.get()
  }

  pub(crate) fn epoch_and_last(&self, tenant_id: TenantId) -> (u64, u64) {
    self
      .tenant_map
      .borrow()
      .get(&tenant_id)
      .map_or((0, 0), |state| (state.epoch, state.last_sync_ms))
  }

  pub(crate) fn record_sync(
    &self,
    tenant_id: TenantId,
    epoch: u64,
    synced_at_ms: u64,
    reset_neg: bool,
  ) {
    let mut map = self.tenant_map.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    if state.epoch != epoch || reset_neg {
      state.neg_user_map.clear();
    }
    state.epoch = epoch;
    state.last_sync_ms = synced_at_ms;
  }

  pub(crate) fn is_neg_cached(&self, tenant_id: TenantId, user: &str, now: u64) -> bool {
    let map = self.tenant_map.borrow();
    let Some(state) = map.get(&tenant_id) else {
      return false;
    };
    state
      .neg_user_map
      .get(user)
      .is_some_and(|&(ep, until_ms)| ep == state.epoch && now < until_ms)
  }

  pub(crate) fn record_neg_user(&self, tenant_id: TenantId, user: &str, now: u64) {
    let mut map = self.tenant_map.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    if state.neg_user_map.len() >= NEG_CACHE_CAP {
      state
        .neg_user_map
        .retain(|_, &mut (ep, until)| ep == state.epoch && now < until);
      if state.neg_user_map.len() >= NEG_CACHE_CAP {
        state.neg_user_map.clear();
      }
    }
    state.neg_user_map.insert(
      LocalHipStr::from(user.to_owned()),
      (state.epoch, now.saturating_add(NEG_CACHE_TTL_MS)),
    );
  }
}

pub(crate) fn within_cooldown(last_sync_ms: u64, cooldown_ms: u64, now: u64) -> bool {
  last_sync_ms != 0 && cooldown_ms > 0 && now.saturating_sub(last_sync_ms) < cooldown_ms
}

fn next_scan_key(key: &[u8]) -> Vec<u8> {
  let mut next = Vec::with_capacity(key.len().saturating_add(1));
  next.extend_from_slice(key);
  next.push(0);
  next
}

fn map_kv_err(msg: &'static str, err: KvError) -> Error {
  match BaseError::from(err) {
    BaseError::Canceled => Error::Base(BaseError::Canceled),
    BaseError::Timeout(kind) => Error::Base(BaseError::Timeout(kind)),
    _ => Error::Protocol(msg),
  }
}

async fn kv_scan_at_ts<B: KvClient + 'static>(
  client: &B,
  begin: Vec<u8>,
  end: &[u8],
  ts: u64,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut cursor = begin;
  let mut out = Vec::new();
  while cursor.as_slice() < end {
    let page = client
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.to_vec(),
        limit: META_SCAN_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: "internal_valkey_meta".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|err| map_kv_err("valkey metadata scan failed", err))?;
    let page_len = page.len();
    if page_len == 0 {
      break;
    }
    if let Some((last_key, _)) = page.last() {
      cursor = next_scan_key(last_key);
    }
    out.extend(page);
    if page_len < META_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}

async fn kv_sync_snapshot<B: KvClient + 'static>(
  client: &B,
  epoch_k: Vec<u8>,
  begin: Vec<u8>,
  end: &[u8],
  local_epoch: u64,
) -> Result<Option<(u64, Vec<(Vec<u8>, Vec<u8>)>)>> {
  let ts = client
    .tso()
    .await
    .map_err(|err| map_kv_err("valkey metadata tso failed", err))?;
  let mut li = client
    .get(GetReq {
      key_li: vec![epoch_k],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| map_kv_err("valkey metadata epoch read failed", err))?;
  let remote_epoch = decode_epoch(li.pop().flatten().as_deref())?;
  if remote_epoch == local_epoch {
    return Ok(None);
  }
  let pair_li = kv_scan_at_ts(client, begin, end, ts).await?;
  Ok(Some((remote_epoch, pair_li)))
}

enum CasOp<'a> {
  MutationLi(&'a [MutationEntry]),
  DeletePrefix { begin: &'a [u8], end: &'a [u8] },
}

async fn run_cas_epoch_txn<B: KvClient + 'static>(
  client: &B,
  epoch_k: &[u8],
  expected_epoch: Option<u64>,
  op: CasOp<'_>,
) -> Result<CasOutcome> {
  for attempt in 0..META_CAS_MAX_RETRY {
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .map_err(|err| map_kv_err("valkey metadata txn begin failed", err))?;
    let cur_raw = txn
      .get(epoch_k)
      .await
      .map_err(|err| map_kv_err("valkey metadata epoch read failed", err))?;
    let cur_epoch = decode_epoch(cur_raw.as_deref())?;
    if expected_epoch.is_some_and(|expected| cur_epoch != expected) {
      return Ok(CasOutcome::StaleEpoch);
    }
    let next_epoch = cur_epoch
      .checked_add(1)
      .ok_or(Error::Protocol("valkey metadata epoch overflow"))?;
    let mut mutation_li = match op {
      CasOp::MutationLi(entries) => entries.to_vec(),
      CasOp::DeletePrefix { begin, end } => {
        let pair_li = txn_scan_prefix(&txn, begin, end).await?;
        pair_li
          .into_iter()
          .map(|(k, _)| MutationEntry::delete(&k))
          .collect()
      }
    };
    mutation_li.push(MutationEntry::put(epoch_k, &encode_epoch(next_epoch)));
    txn
      .record_mutation_li(mutation_li, epoch_k)
      .map_err(|err| map_kv_err("valkey metadata record failed", err))?;
    match txn.commit().await {
      Ok(_) => {
        return Ok(CasOutcome::Committed {
          prev_epoch: cur_epoch,
          next_epoch,
        });
      }
      Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
        cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
      }
      Err(err) => return Err(map_kv_err("valkey metadata commit failed", err)),
    }
  }
  Err(Error::Protocol("valkey metadata CAS retry exhausted"))
}

async fn txn_scan_prefix<B: KvClient + 'static>(
  txn: &TiKvTxn<B>,
  begin: &[u8],
  end: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut cursor = begin.to_vec();
  let mut out = Vec::new();
  while cursor.as_slice() < end {
    let page = txn
      .scan(&cursor, end, META_SCAN_PAGE)
      .await
      .map_err(|err| map_kv_err("valkey metadata scan failed", err))?;
    let page_len = page.len();
    if page_len == 0 {
      break;
    }
    if let Some((last_key, _)) = page.last() {
      cursor = next_scan_key(last_key);
    }
    out.extend(page);
    if page_len < META_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}

impl ValkeyBackend {
  /// Scans all `(name_suffix, value)` pairs for `tenant_id` if `remote_epoch != local_epoch`.
  pub(crate) async fn sync_tenant_entry_li(
    &self,
    epoch_prefix: &[u8; META_PREFIX_LEN],
    entry_prefix: &[u8; META_PREFIX_LEN],
    tenant_id: TenantId,
    local_epoch: u64,
  ) -> Result<Option<(u64, Vec<(Vec<u8>, Vec<u8>)>)>> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    let (begin, end) = tenant_prefix_range(entry_prefix, tenant_id);
    let Some((remote_epoch, raw_li)) = with_kv_client!(
      self.data_store(),
      client => kv_sync_snapshot(client, ep_key, begin, &end, local_epoch).await?
    ) else {
      return Ok(None);
    };
    let mut out = Vec::with_capacity(raw_li.len());
    for (k, v) in raw_li {
      let name = strip_entry_name(entry_prefix, tenant_id, &k)?;
      out.push((name.to_vec(), v));
    }
    Ok(Some((remote_epoch, out)))
  }

  pub(crate) async fn cas_mutate_epoch(
    &self,
    epoch_prefix: &[u8; META_PREFIX_LEN],
    tenant_id: TenantId,
    expected_epoch: Option<u64>,
    mutation_li: &[MutationEntry],
  ) -> Result<CasOutcome> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    with_kv_client!(
      self.data_store(),
      client => run_cas_epoch_txn(client, &ep_key, expected_epoch, CasOp::MutationLi(mutation_li)).await
    )
  }

  pub(crate) async fn cas_clear_entry_li(
    &self,
    epoch_prefix: &[u8; META_PREFIX_LEN],
    entry_prefix: &[u8; META_PREFIX_LEN],
    tenant_id: TenantId,
  ) -> Result<u64> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    let (begin, end) = tenant_prefix_range(entry_prefix, tenant_id);
    let outcome = with_kv_client!(
      self.data_store(),
      client => run_cas_epoch_txn(
        client,
        &ep_key,
        None,
        CasOp::DeletePrefix { begin: &begin, end: &end },
      )
      .await?
    );
    match outcome {
      CasOutcome::Committed { next_epoch, .. } => Ok(next_epoch),
      CasOutcome::StaleEpoch => Err(Error::Protocol("valkey flush encountered unexpected epoch")),
    }
  }

  /// Records a sparse non-zero database locally and in `SYS_VALKEY_DBM` when first visited.
  pub(crate) async fn record_db_kv(&self, tenant_id: TenantId, db_id: DatabaseId) {
    let is_new = self.record_db(tenant_id, db_id);
    if !is_new || db_id.get() == 0 {
      return;
    }
    let key = db_map_key(tenant_id, db_id.get());
    let res: Result<()> = with_kv_client!(self.data_store(), client => {
      async {
        for attempt in 0..META_CAS_MAX_RETRY {
          let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
            .await
            .map_err(|err| map_kv_err("valkey db map begin failed", err))?;
          txn
            .record_mutation_li(vec![MutationEntry::put(&key, &[])], &key)
            .map_err(|err| map_kv_err("valkey db map record failed", err))?;
          match txn.commit().await {
            Ok(_) => return Ok(()),
            Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
              cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
            }
            Err(err) => return Err(map_kv_err("valkey db map commit failed", err)),
          }
        }
        Ok(())
      }
      .await
    });
    let _ = res;
  }

  /// Flushes every logical database belonging to `tenant_id` across all nodes.
  pub(crate) async fn flush_all(&self, tenant_id: TenantId) -> StoreResult<()> {
    let mut db_set = HashSet::new();
    for id in self.db_id_li(tenant_id) {
      db_set.insert(id);
    }
    let (dbm_begin, dbm_end) = tenant_prefix_range(DBM_PREFIX, tenant_id);
    let (dbm_key_li, discovered_li) = match with_kv_client!(self.data_store(), client => {
      async {
        let ts = client.tso().await?;
        let dbm_li = kv_scan_at_ts(client, dbm_begin.clone(), &dbm_end, ts)
          .await
          .unwrap_or_default();
        let mut extra = Vec::new();
        let tenant_stop = tenant_end(tenant_id);
        let mut cursor = tenant_prefix(tenant_id);
        while cursor < tenant_stop {
          let page = client
            .scan(ScanReq {
              begin: cursor.clone(),
              end: tenant_stop.clone(),
              limit: 1,
              ts,
              mode: ReadMode::Leader,
              busy_threshold_ms: 0,
              not_fill_cache: false,
              request_source: "internal_valkey_meta".into(),
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            })
            .await?;
          let Some((key, _)) = page.into_iter().next() else {
            break;
          };
          if let Some(found_db) = parse_db_id_from_user_key(tenant_id, &key) {
            extra.push(found_db);
            if found_db == u64::MAX {
              break;
            }
            cursor = db_end(tenant_id, DatabaseId::new(found_db));
          } else {
            cursor = next_scan_key(&key);
          }
        }
        Ok::<_, KvError>((dbm_li, extra))
      }
      .await
    }) {
      Ok(pair) => pair,
      Err(err) => return Err(StoreError::Kv(err)),
    };
    let mut delete_key_li = Vec::with_capacity(dbm_key_li.len());
    for (raw_key, _) in dbm_key_li {
      if let Ok(db_id) = decode_db_map_key(tenant_id, &raw_key) {
        db_set.insert(db_id);
      }
      delete_key_li.push(raw_key);
    }
    for db_id in discovered_li {
      db_set.insert(db_id);
    }
    let mut db_id_li: Vec<u64> = db_set.into_iter().collect();
    db_id_li.sort_unstable();
    for id in db_id_li {
      let res = match self.open(tenant_id, DatabaseId::new(id))? {
        StoreHandle::TiKv(store) => store.flush_db().await,
        #[cfg(feature = "mock")]
        StoreHandle::Mock(store) => store.flush_db().await,
      };
      res?;
    }
    if !delete_key_li.is_empty() {
      let _ = with_kv_client!(self.data_store(), client => {
        async {
          let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
            .await?;
          let mutation_li: Vec<MutationEntry> = delete_key_li
            .iter()
            .map(|k| MutationEntry::delete(k))
            .collect();
          if let Some(primary) = delete_key_li.first() {
            txn.record_mutation_li(mutation_li, primary)?;
            txn.commit().await?;
          }
          Ok::<_, KvError>(())
        }
        .await
      });
    }
    self.clear_tenant_db(tenant_id);
    Ok(())
  }
}
