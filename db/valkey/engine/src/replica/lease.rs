//! Single-writer lease for one tenant's replica stream.
//!
//! The lease payload is a 24-byte little-endian `owner || epoch || expire_ms`
//! record sealed inside an `AnyFrame v1` (`VKWL`) envelope under the `b'w'`
//! control key followed by the resource id. Every mutation locks the lease key
//! and commits with its shard fence so a stale holder cannot write after a
//! newer epoch wins.
use anydb_base::OrgId;
use anydb_spi_kv::{
  KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, push_unique_fence,
};
use anydb_valkey_repl::{Error, Result};

use super::{control_key, open_control_frame_raw, seal_control_frame_raw, storage};

const LEASE_TAG: u8 = b'w';
const LEASE_MAGIC: [u8; 4] = *b"VKWL";
const LEASE_LEN: usize = 24;

/// Identity of one replica-stream lease holder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseToken {
  /// Stable node identifier of the holder.
  pub owner: u64,
  /// Monotonic fencing epoch incremented on every takeover.
  pub epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LeaseState {
  token: LeaseToken,
  expire_ms: u64,
}

/// Control key storing the single-writer lease of one tenant resource.
pub fn lease_key(org: OrgId, resource: u64) -> Vec<u8> {
  let mut key = control_key(org, LEASE_TAG);
  key.extend_from_slice(&resource.to_be_bytes());
  key
}

fn validate_org(org: OrgId) -> Result<()> {
  (org.get() != 0).then_some(()).ok_or(Error::Corrupt)
}

fn encode(token: LeaseToken, expire_ms: u64) -> Result<Vec<u8>> {
  if token.epoch == 0 {
    return Err(Error::Corrupt);
  }
  let mut body = Vec::with_capacity(LEASE_LEN);
  body.extend_from_slice(&token.owner.to_le_bytes());
  body.extend_from_slice(&token.epoch.to_le_bytes());
  body.extend_from_slice(&expire_ms.to_le_bytes());
  seal_control_frame_raw(LEASE_MAGIC, &body).map_err(|()| Error::Corrupt)
}

fn decode(raw: &[u8]) -> Result<LeaseState> {
  let payload = open_control_frame_raw(LEASE_MAGIC, raw).map_err(|()| Error::Corrupt)?;
  let body: [u8; LEASE_LEN] = payload.try_into().map_err(|_| Error::Corrupt)?;
  let word = |start: usize| -> Result<u64> {
    Ok(u64::from_le_bytes(
      body[start..start + 8]
        .try_into()
        .map_err(|_| Error::Corrupt)?,
    ))
  };
  let token = LeaseToken {
    owner: word(0)?,
    epoch: word(8)?,
  };
  if token.epoch == 0 {
    return Err(Error::Corrupt);
  }
  Ok(LeaseState {
    token,
    expire_ms: word(16)?,
  })
}

fn deadline(now_ms: u64, ttl_ms: u64) -> Result<u64> {
  now_ms
    .checked_add(ttl_ms)
    .ok_or(Error::Link("replica lease deadline overflow"))
}

async fn lock_lease<T: KvTxn>(txn: &mut T, key: &[u8]) -> Result<bool> {
  let key_li: [&[u8]; 1] = [key];
  match txn
    .lock_keys(&key_li, LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
  {
    Ok(()) => Ok(true),
    Err(KvErr::KeyLocked) => Ok(false),
    Err(err) => Err(storage(err)),
  }
}

async fn commit_lock<K: KvStore, T: KvTxn>(
  store: &K,
  txn: T,
  fences: &mut Vec<ShardFence>,
  key: &[u8],
) -> Result<()> {
  if let Err(err) = push_unique_fence(store, fences, key) {
    let _ = txn.rollback().await;
    return Err(storage(err));
  }
  txn.commit(fences.as_slice(), None).await.map_err(storage)?;
  Ok(())
}

/// Attempts to claim the single-writer lease for `org`.
///
/// An absent or expired lease is taken over with `epoch + 1`. A live lease or a
/// concurrently locked lease returns `Ok(None)`.
pub async fn try_acquire_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  owner: u64,
  ttl_ms: u64,
  now_ms: u64,
) -> Result<Option<LeaseToken>> {
  validate_org(org)?;
  if ttl_ms == 0 {
    return Err(Error::Link("replica lease ttl must be positive"));
  }
  let expire_ms = deadline(now_ms, ttl_ms)?;
  let key = lease_key(org, resource);
  let mut txn = store.begin(None).await.map_err(storage)?;
  match lock_lease(&mut txn, &key).await {
    Ok(true) => {}
    Ok(false) => {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let claim: Result<Option<LeaseToken>> = async {
    let current = txn.get(&key, None).await.map_err(storage)?;
    let epoch = match current.as_deref() {
      None => 1,
      Some(raw) => {
        let state = decode(raw)?;
        if state.expire_ms > now_ms {
          return Ok(None);
        }
        state
          .token
          .epoch
          .checked_add(1)
          .filter(|epoch| *epoch != 0)
          .ok_or(Error::Corrupt)?
      }
    };
    let token = LeaseToken { owner, epoch };
    txn
      .put(key.clone(), encode(token, expire_ms)?)
      .map_err(storage)?;
    Ok(Some(token))
  }
  .await;
  let token = match claim {
    Ok(Some(token)) => token,
    Ok(None) => {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };
  let mut fences = Vec::new();
  commit_lock(store, txn, &mut fences, &key).await?;
  Ok(Some(token))
}

/// Extends a live lease only when `owner` and `epoch` still match.
pub async fn renew_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  token: LeaseToken,
  ttl_ms: u64,
  now_ms: u64,
) -> Result<bool> {
  validate_org(org)?;
  if ttl_ms == 0 {
    return Err(Error::Link("replica lease ttl must be positive"));
  }
  let expire_ms = deadline(now_ms, ttl_ms)?;
  let key = lease_key(org, resource);
  let mut txn = store.begin(None).await.map_err(storage)?;
  match lock_lease(&mut txn, &key).await {
    Ok(true) => {}
    Ok(false) => {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let renewed: Result<bool> = async {
    let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
      return Ok(false);
    };
    let state = decode(&raw)?;
    if state.token != token || state.expire_ms <= now_ms {
      return Ok(false);
    }
    txn
      .put(key.clone(), encode(token, expire_ms)?)
      .map_err(storage)?;
    Ok(true)
  }
  .await;
  match renewed {
    Ok(true) => {}
    Ok(false) => {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let mut fences = Vec::new();
  commit_lock(store, txn, &mut fences, &key).await?;
  Ok(true)
}

/// Releases a lease only when `owner` and `epoch` still match.
///
/// The released lease is kept as an expired tombstone so the next takeover
/// still advances the fencing epoch instead of restarting from one.
pub async fn release_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  token: LeaseToken,
) -> Result<bool> {
  validate_org(org)?;
  let key = lease_key(org, resource);
  let mut txn = store.begin(None).await.map_err(storage)?;
  match lock_lease(&mut txn, &key).await {
    Ok(true) => {}
    Ok(false) => {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let released: Result<bool> = async {
    let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
      return Ok(false);
    };
    let state = decode(&raw)?;
    if state.token != token || state.expire_ms == 0 {
      return Ok(false);
    }
    txn.put(key.clone(), encode(token, 0)?).map_err(storage)?;
    Ok(true)
  }
  .await;
  match released {
    Ok(true) => {}
    Ok(false) => {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let mut fences = Vec::new();
  commit_lock(store, txn, &mut fences, &key).await?;
  Ok(true)
}

/// Inputs needed to verify one lease holder inside an existing transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseCheck {
  /// Tenant owning the leased resource.
  pub org: OrgId,
  /// Resource identifier inside the tenant.
  pub resource: u64,
  /// Lease token expected to hold the write right.
  pub token: LeaseToken,
  /// Wall-clock comparison instant in milliseconds.
  pub now_ms: u64,
}

/// Verifies `check.token` inside an existing transaction and fences its commit.
///
/// The lease key is locked exclusively for the rest of the transaction. Missing,
/// mismatched or expired leases fail before any buffered mutation can commit.
pub async fn verify_lease_in_txn<K: KvStore, T: KvTxn>(
  store: &K,
  txn: &mut T,
  fences: &mut Vec<ShardFence>,
  check: LeaseCheck,
) -> Result<()> {
  validate_org(check.org)?;
  let key = lease_key(check.org, check.resource);
  if !lock_lease(txn, &key).await? {
    return Err(Error::Link("replica lease is locked"));
  }
  let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
    return Err(Error::Link("replica lease is missing"));
  };
  let state = decode(&raw)?;
  if state.token != check.token {
    return Err(Error::Link("replica lease holder changed"));
  }
  if state.expire_ms <= check.now_ms {
    return Err(Error::Link("replica lease expired"));
  }
  push_unique_fence(store, fences, &key).map_err(storage)?;
  Ok(())
}

/// Whether a live single-writer lease currently protects `resource`.
///
/// A missing, released or expired lease means no receiver owns the stream, so
/// staging generations of the resource are orphans.
pub(super) async fn lease_live_in_txn<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  now_ms: u64,
) -> Result<bool> {
  validate_org(org)?;
  let key = lease_key(org, resource);
  let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
    return Ok(false);
  };
  let state = decode(&raw)?;
  Ok(state.expire_ms > now_ms)
}
