//! Durable `<prefix>_sys` org loader and write-skew-free quota slices.
//!
//! [`OrgStore`] reads the org control-plane tables at one
//! snapshot timestamp and rebuilds an [`OrgSnapshot`]. Quota reservation runs
//! an optimistic read/prewrite/commit loop on `SYS_CONN_LEASE`: every node
//! scans its scope, sums the live slices of the other nodes and writes its own
//! slice together with a shared fence row, so two nodes under snapshot
//! isolation can never both oversell the same cap. The commit itself is
//! delegated to the single catalog transaction kernel.

mod crud;
mod directory;
mod lease;
mod node_lease;
pub(crate) mod provision;
pub(crate) mod reserve;
mod write;

use anydb_base::{
  DatabaseId, EngineKind, LeaseOwnerId, MetaUsageCtx, MetaUsageDelta, NodeId, OrgId, PrefixRange,
  RoleId, TimeoutBudget, Tso, cas_backoff_wait,
};
use anydb_catalog::{CatalogMutation, commit_txn_mutations, is_cas_conflict};
use anydb_kv_spi::{KeyRange, KvStore, KvTxn};
pub use directory::{DB_RESOURCE_PAGE_MAX, DbRename, DbRetirePage};
use hlc_clock::HlcTs;
use ordkey::next_key;
pub use write::OrgDestroyPage;

/// Raw `(key, value)` pair returned by internal prefix scans.
type RawPair = (Vec<u8>, Vec<u8>);

use crate::{
  auth::{IdentityFuture, IdentityLoader},
  error::{Error, Result, budget_deadline, check_budget, map_kv_err},
  key::{
    ConnLeaseScope, acl_key, acl_prefix, decode_u64_be, engine_alloc_key, engine_alloc_prefix,
    grant_org_prefix, grant_rev_org_prefix, grant_user_prefix, org_key, org_name_key,
    org_role_key, org_role_name_key, org_role_prefix, parse_grant_rev_key, platform_binding_key,
    platform_binding_prefix, user_key, user_name_org_prefix, user_org_prefix,
  },
  lookup::OrgLoader,
  model::{ConnLeaseSlice, DbGrant, OrgMetaRow, OrgRole, OrgSnapshot, UserRecord},
};

/// Conditional-update attempts before a lease conflict is reported.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows read by one snapshot scan round trip.
const SCAN_LIMIT: u32 = 512;

/// Rows read by one identity-closure ACL scan round trip.
const IDENTITY_SCAN_LIMIT: u32 = 128;

/// One connection-quota reservation request.
#[derive(Debug, Clone, Copy)]
pub struct LeaseReq {
  /// Quota dimension being reserved.
  pub scope: ConnLeaseScope,
  /// Compute node asking for the slice.
  pub node_id: NodeId,
  /// Process-incarnation nonce of the asking node.
  pub owner_id: LeaseOwnerId,
  /// Absolute minimum grant required by the caller (existing base plus need).
  pub min_granted: u32,
  /// Maximum additional credits requested on top of the current grant.
  pub max_granted: u32,
  /// Lease time-to-live in PD TSO physical milliseconds.
  pub ttl_ms: u64,
  /// Cluster-wide cap of the whole scope.
  pub global_cap: u32,
}

/// Durable connection-quota store used by the authentication plane.
///
/// The trait is statically dispatched so a protocol engine binds its own
/// storage seam without a trait object, lock or `Send` requirement.
pub trait ConnLeaseStore {
  /// Current PD TSO physical millisecond.
  fn now_ms(&self) -> impl Future<Output = Result<u64>>;

  /// Reserves or extends one node slice, or reports that the cap is exhausted.
  fn reserve_slice(
    &self,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<ConnLeaseSlice>>>;

  /// Extends the expiry of one owned slice.
  fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<ConnLeaseSlice>>;

  /// Deletes one slice only while the stored row still matches the caller's
  /// copy, so a renewal or re-fence that replaced it is never erased.
  fn release_slice(
    &self,
    slice: &ConnLeaseSlice,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes every expired slice of one scope and returns the count.
  fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u32>>;
}

/// Destination receiving committed org control-plane metadata deltas.
pub trait OrgMetaRecorder: Clone {
  /// Whether this recorder collects committed metadata deltas.
  #[inline]
  fn is_enabled(&self) -> bool {
    true
  }

  /// Records one committed org-wide metadata delta.
  fn record_org_meta(&self, org_id: OrgId, delta: MetaUsageDelta);
}

impl OrgMetaRecorder for () {
  #[inline]
  fn is_enabled(&self) -> bool {
    false
  }

  #[inline]
  fn record_org_meta(&self, _org_id: OrgId, _delta: MetaUsageDelta) {}
}

impl OrgMetaRecorder for MetaUsageCtx {
  fn record_org_meta(&self, org_id: OrgId, delta: MetaUsageDelta) {
    self.record(org_id, DatabaseId::new(0), delta);
  }
}

/// Converts a storage [`HlcTs`] into a packed 64-bit `Tso` value.
#[inline]
pub(super) fn hlc_to_tso_u64(ts: HlcTs) -> Result<u64> {
  Ok(Tso::compose(ts.physical_ms, u64::from(ts.logical))?.get())
}

/// `KvStore`-backed org loader and quota store.
#[derive(Clone)]
pub struct OrgStore<B: KvStore, R: OrgMetaRecorder = ()> {
  backend: B,
  meta_usage: R,
}

/// Whether one control-plane error is an optimistic CAS conflict.
#[inline]
pub(super) fn is_conflict(err: &Error) -> bool {
  matches!(err, Error::Kv(kv) if is_cas_conflict(kv))
}

/// Waits one bounded CAS backoff when `err` is retryable within `MAX_CAS_ROUND`.
pub(super) async fn retry_cas(attempt: &mut u32, err: Error, budget: TimeoutBudget) -> Result<()> {
  if is_conflict(&err) {
    if *attempt < MAX_CAS_ROUND {
      cas_backoff_wait(*attempt, budget).await?;
      *attempt += 1;
      return Ok(());
    }
    return Err(Error::Conflict { attempt: *attempt });
  }
  Err(err)
}

/// One decoded peer slice row: its durable key, node and slice payload.
type PeerSlice = (Vec<u8>, NodeId, ConnLeaseSlice);

impl<B: KvStore> OrgStore<B, ()> {
  /// Creates a store without metadata usage recording.
  ///
  /// Prefer [`Self::with_meta_usage`] for production writers. The explicit
  /// `without_metering` name documents callers that intentionally skip billing.
  #[inline]
  pub fn new(backend: B) -> Self {
    Self::without_metering(backend)
  }

  /// Binds the store to one transaction client with no metadata recorder.
  #[inline]
  pub fn without_metering(backend: B) -> Self {
    Self {
      backend,
      meta_usage: (),
    }
  }
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Binds the store to an explicit metadata usage recorder.
  #[inline]
  pub fn with_meta_usage(backend: B, meta_usage: R) -> Self {
    Self {
      backend,
      meta_usage,
    }
  }

  /// Borrows the metadata usage recorder receiving committed org deltas.
  #[inline]
  pub fn meta_usage(&self) -> &R {
    &self.meta_usage
  }

  /// Opens one storage transaction under `budget`.
  pub(super) async fn begin_txn(&self, budget: TimeoutBudget) -> Result<B::Txn> {
    let deadline = budget_deadline(budget)?;
    self
      .backend
      .begin(deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))
  }

  /// Reads one committed key directly from the backend.
  async fn get_one(&self, key: &[u8], budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let deadline = budget_deadline(budget)?;
    self
      .backend
      .get(key, None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))
  }

  /// Reads one key at the transaction snapshot.
  async fn get_one_txn(
    &self,
    txn: &B::Txn,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = budget_deadline(budget)?;
    txn
      .get(key, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))
  }

  /// Batch-reads keys at the transaction snapshot.
  async fn get_many_txn(
    &self,
    txn: &B::Txn,
    key_li: &[&[u8]],
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let deadline = budget_deadline(budget)?;
    txn
      .batch_get(key_li, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))
  }

  /// Scans one prefix within `txn` until it is exhausted.
  async fn scan_all_txn(
    &self,
    txn: &B::Txn,
    begin: Vec<u8>,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    self
      .scan_prefix_paged_txn(txn, begin, SCAN_LIMIT, budget, |page| {
        out.extend(page);
      })
      .await?;
    Ok(out)
  }

  /// Scans one prefix page by page within `txn` and hands every page to `on_page`.
  ///
  /// The caller consumes a page before the next request starts, so one request
  /// stays in flight and a cancelled or budget-expired load never publishes a
  /// partial result.
  async fn scan_prefix_paged_txn(
    &self,
    txn: &B::Txn,
    begin: Vec<u8>,
    limit: u32,
    budget: TimeoutBudget,
    mut on_page: impl FnMut(Vec<(Vec<u8>, Vec<u8>)>),
  ) -> Result<()> {
    let end = PrefixRange::new(&begin)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    let mut cursor = begin;
    loop {
      let deadline = budget_deadline(budget)?;
      let range = KeyRange::forward(cursor, end.clone(), limit as usize);
      let pair_li: Vec<RawPair> = txn
        .scan(&range, deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect();
      let full = pair_li.len() == limit as usize;
      let Some(last) = pair_li.last() else {
        break;
      };
      cursor = next_key(&last.0);
      on_page(pair_li);
      if !full {
        break;
      }
    }
    Ok(())
  }

  /// Scans one bounded prefix page within `txn` and returns the continuation
  /// key when the page has more rows.
  async fn scan_prefix_page_txn(
    &self,
    txn: &B::Txn,
    prefix: &[u8],
    cursor: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>)> {
    let end = PrefixRange::new(prefix)
      .end()
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptKey)?;
    let begin = if cursor.is_empty() {
      prefix.to_vec()
    } else {
      cursor.to_vec()
    };
    if !begin.starts_with(prefix) || begin >= end {
      return Err(Error::CorruptKey);
    }
    let limit = limit.max(1);
    let deadline = budget_deadline(budget)?;
    let range = KeyRange::forward(begin, end, limit as usize);
    let pair_li: Vec<RawPair> = txn
      .scan(&range, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?
      .into_iter()
      .map(|pair| (pair.key, pair.val))
      .collect();
    let next_cursor = if pair_li.len() == limit as usize {
      pair_li.last().map(|(key, _)| next_key(key))
    } else {
      None
    };
    Ok((pair_li, next_cursor))
  }

  /// Applies and commits `mutation_li` on an already-open transaction `txn`.
  async fn mutate_txn(
    &self,
    txn: B::Txn,
    mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    check_budget(&budget)?;
    Ok(commit_txn_mutations(&self.backend, txn, mutation_li, budget).await?)
  }

  /// Current storage HLC physical time in microseconds.
  pub async fn tso_us(&self) -> Result<u64> {
    let txn = self.backend.begin(None).await?;
    let ms = txn.start_ts().physical_ms;
    let _ = txn.rollback().await;
    Ok(ms.saturating_mul(1_000))
  }

  /// Loads one org at an explicit transaction snapshot.
  ///
  /// `known_name_raw` carries the routing-name row when the caller already read
  /// it, so a name-keyed load never reads and decodes the same index row twice.
  async fn load_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    expect_name: Option<&str>,
    known_name_raw: Option<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let read_ts = hlc_to_tso_u64(txn.start_ts())?;
    let main_key = org_key(org_id);
    let Some(main_raw) = self.get_one_txn(txn, &main_key, budget).await? else {
      return Ok(None);
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    if let Some(name) = expect_name
      && meta_row.meta.name.as_str() != name
    {
      return Err(Error::CorruptKey);
    }
    let name_key = org_name_key(meta_row.meta.name.as_str());
    let name_raw = match known_name_raw {
      Some(raw) => raw,
      None => self
        .get_one_txn(txn, &name_key, budget)
        .await?
        .ok_or(Error::CorruptKey)?,
    };
    if decode_u64_be(&name_raw)? != org_id.get() {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    // The eight child directories are independent prefixes, so one cold load
    // scans all of them concurrently in a single round trip.
    let (
      ((alloc_pair, role_pair), (acl_pair, binding_pair)),
      ((user_pair, user_name_pair), (grant_pair, grant_rev_pair)),
    ) = hio::try_join(
      hio::try_join(
        hio::try_join(
          self.scan_all_txn(txn, engine_alloc_prefix(org_id), budget),
          self.scan_all_txn(txn, org_role_prefix(org_id), budget),
        ),
        hio::try_join(
          self.scan_all_txn(txn, acl_prefix(org_id), budget),
          self.scan_all_txn(txn, platform_binding_prefix(org_id), budget),
        ),
      ),
      hio::try_join(
        hio::try_join(
          self.scan_all_txn(txn, user_org_prefix(org_id), budget),
          self.scan_all_txn(txn, user_name_org_prefix(org_id), budget),
        ),
        hio::try_join(
          self.scan_all_txn(txn, grant_org_prefix(org_id), budget),
          self.scan_all_txn(txn, grant_rev_org_prefix(org_id), budget),
        ),
      ),
    )
    .await?;
    row_li.extend(alloc_pair);
    row_li.extend(role_pair);
    row_li.extend(acl_pair);
    row_li.extend(binding_pair);
    row_li.extend(user_pair);
    row_li.extend(user_name_pair);
    row_li.extend(grant_pair);
    row_li.extend(grant_rev_pair);
    let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
    Ok(Some(snapshot))
  }

  /// Loads the identity closure of one login at an explicit transaction snapshot.
  ///
  /// The org and role resolve by point reads, the engine allocation and
  /// platform binding are point reads of their own keys, and the ACL scan stays
  /// under the authenticated role prefix. Unrelated roles and their ACLs are
  /// therefore never read, decoded or retained.
  async fn load_identity_txn(
    &self,
    txn: &B::Txn,
    org_name: &str,
    engine: EngineKind,
    role_name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let read_ts = hlc_to_tso_u64(txn.start_ts())?;
    let name_key = org_name_key(org_name);
    let Some(name_raw) = self.get_one_txn(txn, &name_key, budget).await? else {
      return Ok(None);
    };
    let org_id = OrgId::new(decode_u64_be(&name_raw)?);
    let main_key = org_key(org_id);
    let alloc_key = engine_alloc_key(org_id, engine);
    let role_name_key = org_role_name_key(org_id, engine, role_name);
    let mut head_li = self
      .get_many_txn(
        txn,
        &[&main_key, &alloc_key, &role_name_key],
        budget,
      )
      .await?
      .into_iter();
    let Some(main_raw) = head_li.next().flatten() else {
      return Ok(None);
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != org_name {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    if let Some(raw) = head_li.next().flatten() {
      row_li.push((alloc_key, raw));
    }
    let Some(role_name_raw) = head_li.next().flatten() else {
      // The org exists but the role does not. A scoped snapshot without a
      // role keeps that difference from an unknown org visible to the caller.
      let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
      snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
      return Ok(Some(snapshot));
    };
    let role_id = RoleId::new(decode_u64_be(&role_name_raw)?);
    let role_key = org_role_key(org_id, engine, role_id);
    let binding_key = platform_binding_key(org_id, engine, role_id);
    let mut role_li = self
      .get_many_txn(txn, &[&role_key, &binding_key], budget)
      .await?
      .into_iter();
    let Some(role_raw) = role_li.next().flatten() else {
      return Err(Error::CorruptKey);
    };
    let binding_raw = role_li.next().flatten();
    row_li.push((role_name_key, role_name_raw));
    row_li.push((role_key, role_raw.clone()));
    if let Some(raw) = binding_raw {
      row_li.push((binding_key, raw));
    }
    let role = OrgRole::decode(&role_raw)?;
    if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
      return Err(Error::CorruptKey);
    }
    // The role-scoped ACL scan and the optional user record / reverse grant
    // scan are independent once the role is known, so they run concurrently.
    let acl_begin = acl_key(org_id, engine, role_id, "");
    let acl_fut = async {
      let mut acl_row_li = Vec::new();
      self
        .scan_prefix_paged_txn(txn, acl_begin, IDENTITY_SCAN_LIMIT, budget, |page| {
          acl_row_li.extend(page);
        })
        .await?;
      Ok::<_, Error>(acl_row_li)
    };
    let user_fut = async {
      let Some(user_id) = role.user_id else {
        return Ok::<_, Error>((None, Vec::new()));
      };
      let key = user_key(org_id, user_id);
      let (user_raw, rev_pair) = hio::try_join(
        self.get_one_txn(txn, &key, budget),
        self.scan_all_txn(txn, grant_user_prefix(org_id, user_id), budget),
      )
      .await?;
      let user = match user_raw {
        Some(raw) => {
          let user = UserRecord::decode(&raw)?;
          if user.org_id != org_id || user.user_id != user_id {
            return Err(Error::CorruptKey);
          }
          Some(user)
        }
        None => None,
      };
      let mut grant_li = Vec::with_capacity(rev_pair.len());
      for (rev_key, rev_raw) in rev_pair {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&rev_key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user_id || !rev_raw.is_empty() {
          return Err(Error::CorruptKey);
        }
        grant_li.push(DbGrant {
          org_id,
          db_id,
          user_id,
        });
      }
      Ok((user, grant_li))
    };
    let (acl_row_li, (user, grant_li)) = hio::try_join(acl_fut, user_fut).await?;
    row_li.extend(acl_row_li);
    let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    if let Some(user) = user {
      snapshot.user_li.push(user);
    }
    snapshot.grant_li = grant_li;
    snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
    Ok(Some(snapshot))
  }

  /// Loads the identity closure of one login at a fresh read timestamp.
  ///
  /// This is the scoped counterpart of [`OrgLoader::load_by_name`]: it
  /// returns the org metadata, the allocation and binding of `engine`, the
  /// named role and only that role's ACL rows.
  pub async fn load_identity(
    &self,
    org_name: &str,
    engine: EngineKind,
    role_name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let txn = self.begin_txn(budget).await?;
    let res = self
      .load_identity_txn(&txn, org_name, engine, role_name, budget)
      .await;
    let _ = txn.rollback().await;
    res
  }
}

impl<B: KvStore, R: OrgMetaRecorder> OrgLoader for OrgStore<B, R> {
  async fn load_by_name(&self, name: &str, budget: TimeoutBudget) -> Result<Option<OrgSnapshot>> {
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(raw) = self.get_one_txn(&txn, &org_name_key(name), budget).await? else {
        return Ok(None);
      };
      let org_id = OrgId::new(decode_u64_be(&raw)?);
      self
        .load_txn(&txn, org_id, Some(name), Some(raw), budget)
        .await
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  async fn load_by_id(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Option<OrgSnapshot>> {
    let txn = self.begin_txn(budget).await?;
    let res = self.load_txn(&txn, org_id, None, None, budget).await;
    let _ = txn.rollback().await;
    res
  }
}

impl<B: KvStore, R: OrgMetaRecorder> IdentityLoader for OrgStore<B, R> {
  fn load_identity<'a>(
    &'a self,
    org_name: &'a str,
    engine: EngineKind,
    role_name: &'a str,
    budget: TimeoutBudget,
  ) -> IdentityFuture<'a> {
    Box::pin(async move {
      let txn = self.begin_txn(budget).await?;
      let res = self
        .load_identity_txn(&txn, org_name, engine, role_name, budget)
        .await;
      let _ = txn.rollback().await;
      res
    })
  }
}
