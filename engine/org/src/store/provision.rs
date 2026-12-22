//! Idempotent handoff between the system directory and an engine keyspace.
//! An engine may commit before the worker dies. Only the final system
//! transaction publishes a login, user, allocation and completion marker.
use std::{future::Future, pin::Pin};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, RoleId, RoleScope, SHA256_LEN, TimeoutBudget,
  TimeoutCeiling, UserId, ct_eq, sha256, tso_physical_ms,
};
use anydb_catalog::{CatalogMutation, FIRST_USER_OID};
use anydb_kv_spi::{KvStore, KvTxn, WriteCond};
use anydb_tuple::ID_LEN;
use hipstr::LocalHipStr;
use ihash::hash64;

use super::{OrgMetaRecorder, OrgStore, hlc_to_tso_u64, retry_cas};
use crate::{
  DbRequest, DbReservation, DbResource, EngineAllocation, Error, OrgMeta, OrgRole, Result,
  UserRecord,
  error::check_budget,
  key::{
    db_install_key, db_name_key, db_org_index_key, db_request_key, db_resource_key, decode_u64_be,
    engine_alloc_key, org_binding_key, org_key, org_role_key, org_role_name_key, user_key,
    user_name_key, user_org_index_key,
  },
};

/// The IDs are allocated once before entering the engine. A completed
/// operation must only be checked, never repaired by recreating objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbInstall {
  pub reservation: DbReservation,
  pub db_id: DatabaseId,
  pub user_id: UserId,
  pub role_id: RoleId,
  pub ready: bool,
}

/// Authoritative routing information. The caller retains its own password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbReceipt {
  pub resource: DbInstall,
  pub org_name: LocalHipStr<'static>,
  pub login: LocalHipStr<'static>,
}

pub type InstallFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

/// One adapter per registered engine on a management listener. No callback
/// or directory lookup is needed on the business query path.
pub trait DbEngine {
  fn kind(&self) -> EngineKind;
  fn keyspace_id(&self) -> u32;
  fn credential(&self, verifier: &[u8]) -> Result<AuthCredential>;
  fn valid_login(&self, credential: &AuthCredential) -> bool {
    match credential {
      AuthCredential::ScramSha256(raw) if self.kind() == EngineKind::Pg => {
        self.credential(raw).is_ok()
      }
      AuthCredential::ValkeySha256(_) => self.kind() == EngineKind::Valkey,
      _ => false,
    }
  }
  /// Return DatabaseExists only after durably fencing this generation.
  /// Transient failures must preserve the reservation for the next retry.
  fn install<'a>(&'a self, job: &'a DbInstall, budget: TimeoutBudget) -> InstallFuture<'a>;
}

struct StoredInstall<'a> {
  job: DbInstall,
  space: &'a [u8],
  digest: &'a [u8],
}

impl DbInstall {
  pub fn physical_name(&self) -> LocalHipStr<'static> {
    format!("db_{}", self.db_id.get()).into()
  }

  fn encode(&self, space: u32, fingerprint: &[u8; SHA256_LEN]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(5 + 6 * ID_LEN + SHA256_LEN);
    raw.push(u8::from(self.ready));
    raw.extend_from_slice(&space.to_be_bytes());
    for id in [
      self.db_id.get(),
      self.user_id.get(),
      self.role_id.get(),
      self.reservation.source,
      self.reservation.binding,
      self.reservation.ticket,
    ] {
      raw.extend_from_slice(&id.to_be_bytes());
    }
    raw.extend_from_slice(fingerprint);
    raw
  }

  /// Parses the locator identity of one install record without checking its
  /// space or verifier fingerprint.
  pub(crate) fn parse_job(raw: &[u8], reservation: &DbReservation) -> Result<Self> {
    Ok(Self::parse(raw, reservation)?.job)
  }

  fn decode(
    raw: &[u8],
    reservation: &DbReservation,
    space: u32,
    fingerprint: &[u8; SHA256_LEN],
  ) -> Result<Self> {
    let StoredInstall {
      job,
      space: stored_space,
      digest,
    } = Self::parse(raw, reservation)?;
    if stored_space != space.to_be_bytes() {
      return Err(Error::EngineDisabled {
        org_id: reservation.org_id,
        engine: reservation.engine,
      });
    }
    if !ct_eq(digest, fingerprint) {
      return Err(Error::RequestConflict);
    }
    Ok(job)
  }

  fn parse<'a>(raw: &'a [u8], reservation: &DbReservation) -> Result<StoredInstall<'a>> {
    let [ready @ 0..=1, rest @ ..] = raw else {
      return Err(Error::CorruptValue);
    };
    let (stored_space, rest) = rest.split_at_checked(4).ok_or(Error::CorruptValue)?;
    let (ids, digest) = rest
      .split_at_checked(6 * ID_LEN)
      .ok_or(Error::CorruptValue)?;
    if digest.len() != SHA256_LEN {
      return Err(Error::CorruptValue);
    }
    let mut ids = ids.as_chunks::<ID_LEN>().0.iter();
    let mut next = || {
      decode_u64_be(ids.next().ok_or(Error::CorruptValue)?).and_then(|id| {
        if id == 0 {
          Err(Error::CorruptValue)
        } else {
          Ok(id)
        }
      })
    };
    let db_id = DatabaseId::new(next()?);
    let user_id = UserId::new(next()?);
    let role_id = RoleId::new(next()?);
    let source = next()?;
    let binding = next()?;
    let ticket = next()?;
    if source != reservation.source
      || binding != reservation.binding
      || ticket != reservation.ticket
    {
      return Err(Error::CorruptValue);
    }
    Ok(StoredInstall {
      job: Self {
        reservation: reservation.clone(),
        db_id,
        user_id,
        role_id,
        ready: *ready == 1,
      },
      space: stored_space,
      digest,
    })
  }

  fn role(&self, credential: AuthCredential) -> OrgRole {
    let name = self.physical_name();
    OrgRole {
      org_id: self.reservation.org_id,
      role_id: self.role_id,
      user_id: Some(self.user_id),
      engine: self.reservation.engine,
      pg_oid: FIRST_USER_OID.saturating_add((hash64(name.as_bytes()) & 0x3fff_ffff) as u32),
      name,
      credential,
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(self.db_id),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }
  }
}

/// Locator fields parsed from an install handoff without its reservation.
pub(crate) struct InstallLocator {
  pub db_id: DatabaseId,
  pub user_id: UserId,
  pub role_id: RoleId,
  pub source: u64,
  pub binding: u64,
  pub ticket: u64,
  pub ready: bool,
}

/// Parses the locator fields of one install handoff value.
pub(crate) fn parse_install_locator(raw: &[u8]) -> Result<InstallLocator> {
  let [ready @ 0..=1, rest @ ..] = raw else {
    return Err(Error::CorruptValue);
  };
  let (_space, rest) = rest.split_at_checked(4).ok_or(Error::CorruptValue)?;
  let (ids, digest) = rest
    .split_at_checked(6 * ID_LEN)
    .ok_or(Error::CorruptValue)?;
  if digest.len() != SHA256_LEN {
    return Err(Error::CorruptValue);
  }
  let mut ids = ids.as_chunks::<ID_LEN>().0.iter();
  let mut next = || {
    decode_u64_be(ids.next().ok_or(Error::CorruptValue)?).and_then(|id| {
      if id == 0 {
        Err(Error::CorruptValue)
      } else {
        Ok(id)
      }
    })
  };
  let db_id = DatabaseId::new(next()?);
  let user_id = UserId::new(next()?);
  let role_id = RoleId::new(next()?);
  let source = next()?;
  let binding = next()?;
  let ticket = next()?;
  Ok(InstallLocator {
    db_id,
    user_id,
    role_id,
    source,
    binding,
    ticket,
    ready: *ready == 1,
  })
}

struct Handoff<'a> {
  req: DbRequest,
  row: &'a DbReservation,
  adapter: &'a dyn DbEngine,
  space: u32,
  fingerprint: [u8; SHA256_LEN],
  key: Vec<u8>,
  budget: TimeoutBudget,
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Allocates a fresh monotonic identifier timestamp from the storage backend.
  async fn next_tso_u64(&self, budget: TimeoutBudget) -> Result<u64> {
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts());
    let _ = txn.rollback().await;
    ts
  }

  /// Read the published result of a ticket in one snapshot. A historical
  /// receipt never grants access or reactivates a revoked login.
  pub async fn lookup_db(
    &self,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> Result<Option<DbReceipt>> {
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some((row, meta)) = self.lookup_reservation_txn(&txn, req, budget).await? else {
        return Ok(None);
      };
      let key = db_install_key(row.org_id, row.token);
      let raw = self
        .get_one_txn(&txn, &key, budget)
        .await?
        .ok_or(Error::ProvisionPending)?;
      let mut job = DbInstall::parse_job(&raw, &row)?;
      if !job.ready {
        return Err(Error::ProvisionPending);
      }
      let resource_raw = self
        .get_one_txn(&txn, &db_resource_key(row.org_id, job.db_id), budget)
        .await?
        .ok_or(Error::CorruptKey)?;
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != row.org_id
        || resource.db_id != job.db_id
        || resource.engine != row.engine
        || resource.namespace != req.namespace
        || resource.generation != row.token
      {
        return Err(Error::CorruptKey);
      }
      if resource.is_retired() {
        return Err(Error::Retired);
      }
      // The ticket keeps the original receipt identity while the current display
      // name always comes from the resource directory.
      job.reservation.name = resource.name;
      Ok(Some(DbReceipt {
        login: job.physical_name(),
        org_name: meta.name,
        resource: job,
      }))
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Every retry checks the original binding, resource generation and live
  /// login. A stale request cannot restore a revoked credential.
  pub async fn create_db(
    &self,
    req: DbRequest,
    engine: &dyn DbEngine,
    name: &str,
    verifier: &[u8],
    budget: TimeoutBudget,
  ) -> Result<DbReceipt> {
    check_budget(&budget)?;
    if verifier.is_empty() || verifier.len() > 1024 {
      return Err(Error::InvalidReservation);
    }
    let credential = engine.credential(verifier)?;
    let row = self.reserve_db(req, engine.kind(), name, budget).await?;
    let handoff = Handoff {
      req,
      row: &row,
      adapter: engine,
      space: engine.keyspace_id(),
      fingerprint: sha256(verifier),
      key: db_install_key(row.org_id, row.token),
      budget,
    };
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let result = async {
        let job = self.prepare_install(&handoff).await?;
        if let Err(err) = engine.install(&job, budget).await {
          if !job.ready && matches!(err, Error::DatabaseExists) {
            self.release_rejected(&handoff, &job).await?;
          }
          return Err(err);
        }
        self.publish_install(&handoff, job, &credential).await
      }
      .await;
      match result {
        Ok(receipt) => return Ok(receipt),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  async fn install_org_txn(&self, txn: &B::Txn, h: &Handoff<'_>) -> Result<OrgMeta> {
    let org = h.row.org_id;
    let engine = h.row.engine;
    let meta = self
      .bound_org_txn(txn, &org_binding_key(h.req.source, h.req.binding), h.budget)
      .await?
      .filter(|m| m.org_id == org)
      .ok_or(Error::UnknownOrg)?;
    meta.check_engine(engine)?;
    let request = db_request_key(org, h.req.source, h.req.namespace, h.req.ticket);
    let raw = self
      .get_one_txn(txn, &request, h.budget)
      .await?
      .ok_or(Error::Retired)?;
    if DbReservation::decode(org, &raw)? != *h.row {
      return Err(Error::Retired);
    }
    if let Some(raw) = self.get_one_txn(txn, &h.key, h.budget).await? {
      // An install already exists. Validate the current resource generation so
      // a renamed database still passes same-ticket replay even though its
      // original display-name index was removed.
      let job = DbInstall::decode(&raw, h.row, h.space, &h.fingerprint)?;
      let resource_raw = self
        .get_one_txn(txn, &db_resource_key(org, job.db_id), h.budget)
        .await?
        .ok_or(Error::Retired)?;
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != org
        || resource.db_id != job.db_id
        || resource.engine != engine
        || resource.namespace != h.req.namespace
        || resource.generation != h.row.token
      {
        return Err(Error::Retired);
      }
      if resource.is_retired() {
        return Err(Error::Retired);
      }
      if resource.name.as_str() == h.row.name.as_str() {
        let index = db_name_key(org, h.req.namespace, engine, h.row.name.as_str());
        let token = self
          .get_one_txn(txn, &index, h.budget)
          .await?
          .ok_or(Error::Retired)?;
        if decode_u64_be(&token)? != h.row.token {
          return Err(Error::Retired);
        }
      }
    } else {
      let index = db_name_key(org, h.req.namespace, engine, h.row.name.as_str());
      let token = self
        .get_one_txn(txn, &index, h.budget)
        .await?
        .ok_or(Error::Retired)?;
      if decode_u64_be(&token)? != h.row.token {
        return Err(Error::Retired);
      }
    }
    Ok(meta)
  }

  async fn prepare_install(&self, h: &Handoff<'_>) -> Result<DbInstall> {
    let txn = self.begin_txn(h.budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let prepare = async {
      self.install_org_txn(&txn, h).await?;
      let alloc = engine_alloc_key(h.row.org_id, h.row.engine);
      if let Some(raw) = self.get_one_txn(&txn, &alloc, h.budget).await? {
        let current = EngineAllocation::decode(&raw)?;
        h.check_allocation(&current)?;
      }
      if let Some(raw) = self.get_one_txn(&txn, &h.key, h.budget).await? {
        return Ok(Ok(DbInstall::decode(&raw, h.row, h.space, &h.fingerprint)?));
      }
      let job = DbInstall {
        reservation: h.row.clone(),
        db_id: DatabaseId::new(ts),
        user_id: UserId::new(self.next_tso_u64(h.budget).await?),
        role_id: RoleId::new(self.next_tso_u64(h.budget).await?),
        ready: false,
      };
      let resource = DbResource {
        org_id: h.row.org_id,
        db_id: job.db_id,
        namespace: h.req.namespace,
        engine: h.row.engine,
        name: h.row.name.clone(),
        generation: h.row.token,
        retired_at: None,
      };
      let mut writes = h.fence();
      writes.push(insert(&h.key, &job.encode(h.space, &h.fingerprint)));
      writes.push(insert(
        &db_resource_key(h.row.org_id, job.db_id),
        &resource.encode()?,
      ));
      writes.push(insert(
        &db_org_index_key(job.db_id),
        &h.row.org_id.get().to_be_bytes(),
      ));
      Ok(Err((job, writes)))
    }
    .await;
    let (job, writes) = match prepare {
      Ok(Ok(existing)) => {
        let _ = txn.rollback().await;
        return Ok(existing);
      }
      Ok(Err(write)) => write,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.mutate_meta_txn(txn, writes, h.budget).await?;
    Ok(job)
  }

  async fn release_rejected(&self, h: &Handoff<'_>, job: &DbInstall) -> Result<()> {
    let txn = self.begin_txn(h.budget).await?;
    let prepare = async {
      self.install_org_txn(&txn, h).await?;
      let raw = self
        .get_one_txn(&txn, &h.key, h.budget)
        .await?
        .ok_or(Error::Retired)?;
      if DbInstall::decode(&raw, h.row, h.space, &h.fingerprint)? != *job {
        return Err(Error::Retired);
      }
      let org = h.row.org_id;
      let request = db_request_key(org, h.req.source, h.req.namespace, h.req.ticket);
      let name = db_name_key(org, h.req.namespace, h.row.engine, &h.row.name);
      let resource = db_resource_key(org, job.db_id);
      Ok(vec![
        lock(&org_binding_key(h.req.source, h.req.binding)),
        lock(&org_key(org)),
        CatalogMutation::put(&request, &[0]).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&name).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&h.key).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&resource).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&db_org_index_key(job.db_id)),
      ])
    }
    .await;
    let writes = match prepare {
      Ok(list) => list,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.mutate_meta_txn(txn, writes, h.budget).await?;
    Ok(())
  }

  async fn publish_install(
    &self,
    h: &Handoff<'_>,
    mut job: DbInstall,
    credential: &AuthCredential,
  ) -> Result<DbReceipt> {
    check_budget(&h.budget)?;
    let txn = self.begin_txn(h.budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let prepare = async {
      let org = h.row.org_id;
      let engine = h.row.engine;
      let meta = self.install_org_txn(&txn, h).await?;
      let raw = self
        .get_one_txn(&txn, &h.key, h.budget)
        .await?
        .ok_or(Error::Retired)?;
      let current = DbInstall::decode(&raw, h.row, h.space, &h.fingerprint)?;
      if current.ready {
        job.ready = true;
      }
      if current != job {
        return Err(Error::Retired);
      }
      let resource_raw = self
        .get_one_txn(&txn, &db_resource_key(org, job.db_id), h.budget)
        .await?
        .ok_or(Error::Retired)?;
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != org
        || resource.db_id != job.db_id
        || resource.engine != engine
        || resource.namespace != h.req.namespace
        || resource.generation != h.row.token
      {
        return Err(Error::Retired);
      }
      if resource.is_retired() {
        return Err(Error::Retired);
      }
      let current_name = resource.name;
      let alloc = engine_alloc_key(org, engine);
      let existing = self.get_one_txn(&txn, &alloc, h.budget).await?;
      if let Some(raw) = &existing {
        h.check_allocation(&EngineAllocation::decode(raw)?)?;
      }
      let login = job.physical_name();
      let role_key = org_role_key(org, engine, job.role_id);
      let role_name = org_role_name_key(org, engine, &login);
      let user = user_key(org, job.user_id);
      let user_name = user_name_key(org, &login);
      if job.ready {
        let raw = self
          .get_one_txn(&txn, &role_key, h.budget)
          .await?
          .ok_or(Error::Retired)?;
        let role = OrgRole::decode(&raw)?;
        let user_raw = self
          .get_one_txn(&txn, &user, h.budget)
          .await?
          .ok_or(Error::Retired)?;
        let user_row = UserRecord::decode(&user_raw)?;
        if existing.is_none()
          || !role.can_login
          || role.conn_limit == 0
          || role
            .valid_until_us
            .is_some_and(|t| t <= tso_physical_ms(ts).saturating_mul(1_000))
          || !h.adapter.valid_login(&role.credential)
          || self.get_one_txn(&txn, &user_name, h.budget).await?.as_deref()
            != Some(&job.user_id.get().to_be_bytes())
          || role.org_id != org
          || role.engine != engine
          || role.role_id != job.role_id
          || role.user_id != Some(job.user_id)
          || role.allowed_db_id != Some(job.db_id)
          || role.scope != RoleScope::DatabaseScoped
          || role.name != login
          || user_row.org_id != org
          || user_row.user_id != job.user_id
          || user_row.name != login
          || user_row.dedicated_db_id != Some(job.db_id)
          || user_row.disabled
          || self.get_one_txn(&txn, &role_name, h.budget).await?.as_deref()
            != Some(&job.role_id.get().to_be_bytes())
        {
          return Err(Error::Retired);
        }
        job.reservation.name = current_name;
        return Ok(Ok(DbReceipt {
          resource: job,
          org_name: meta.name,
          login,
        }));
      }
      let role = job.role(credential.clone());
      let user_row = UserRecord {
        org_id: org,
        user_id: job.user_id,
        name: login.clone(),
        disabled: false,
        dedicated_db_id: Some(job.db_id),
      };
      let mut writes = h.fence();
      if existing.is_some() {
        writes.push(lock(&alloc));
      } else {
        let allocation = EngineAllocation::new(org, engine, h.space, 0);
        writes.push(insert(&alloc, &allocation.encode()?));
      }
      job.ready = true;
      writes.extend([
        insert(&user, &user_row.encode()?),
        insert(&user_org_index_key(job.user_id), &org.get().to_be_bytes()),
        insert(&user_name, &job.user_id.get().to_be_bytes()),
        insert(&role_key, &role.encode()?),
        insert(&role_name, &job.role_id.get().to_be_bytes()),
        CatalogMutation::put(&h.key, &job.encode(h.space, &h.fingerprint))
          .with_cond(WriteCond::IfPresent),
      ]);
      job.reservation.name = current_name;
      let receipt = DbReceipt {
        resource: job,
        org_name: meta.name,
        login,
      };
      Ok(Err((writes, receipt)))
    }
    .await;
    let (writes, receipt) = match prepare {
      Ok(Ok(receipt)) => {
        let _ = txn.rollback().await;
        return Ok(receipt);
      }
      Ok(Err(pending)) => pending,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.mutate_meta_txn(txn, writes, h.budget).await?;
    Ok(receipt)
  }
}

impl Handoff<'_> {
  fn fence(&self) -> Vec<CatalogMutation> {
    let org = self.row.org_id;
    vec![
      lock(&org_binding_key(self.req.source, self.req.binding)),
      lock(&org_key(org)),
      lock(&db_request_key(
        org,
        self.req.source,
        self.req.namespace,
        self.req.ticket,
      )),
      lock(&db_name_key(
        org,
        self.req.namespace,
        self.row.engine,
        &self.row.name,
      )),
    ]
  }

  fn check_allocation(&self, a: &EngineAllocation) -> Result<()> {
    if a.org_id != self.row.org_id || a.engine != self.row.engine || a.keyspace_id != self.space {
      return Err(Error::EngineDisabled {
        org_id: self.row.org_id,
        engine: self.row.engine,
      });
    }
    Ok(())
  }
}

fn insert(key: &[u8], value: &[u8]) -> CatalogMutation {
  CatalogMutation::put(key, value).with_cond(WriteCond::IfAbsent)
}

fn lock(key: &[u8]) -> CatalogMutation {
  CatalogMutation::lock(key).with_cond(WriteCond::IfPresent)
}
