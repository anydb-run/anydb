//! Durable name reservations. A reservation never grants a login or certifies
//! an engine database as ready.
use std::str::from_utf8;

use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_catalog::CatalogMutation;
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_tuple::ID_LEN;
use hipstr::LocalHipStr;

use super::{OrgMetaRecorder, OrgStore, hlc_to_tso_u64, retry_cas};
use crate::{
  DbInstall, DbResource,
  error::{Error, Result, check_budget},
  key::{
    db_install_key, db_name_key, db_request_key, db_resource_key, decode_u64_be, org_binding_key,
    org_key,
  },
  model::OrgMeta,
};

/// Only the trusted system service may select a source and binding.
#[derive(Debug, Clone, Copy)]
pub struct DbRequest {
  pub source: u64,
  pub binding: u64,
  pub namespace: u64,
  pub ticket: u64,
}

/// Stable coordination token, distinct from the engine's physical database ID.
///
/// Every original ticket parameter is retained for same-ticket validation even
/// after a display-name mapping is renamed or removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbReservation {
  pub org_id: OrgId,
  pub token: u64,
  pub engine: EngineKind,
  pub name: LocalHipStr<'static>,
  pub source: u64,
  pub binding: u64,
  pub namespace: u64,
  pub ticket: u64,
}

pub(crate) fn valid_name(engine: EngineKind, name: &str) -> bool {
  let max = match engine {
    EngineKind::Pg => 63,
    EngineKind::Valkey => 128,
    _ => return false,
  };
  !name.is_empty()
    && name.len() <= max
    && name.trim() == name
    && !name.chars().any(char::is_control)
}

impl DbReservation {
  pub(super) fn encode(&self) -> Vec<u8> {
    let mut raw = Vec::with_capacity(ID_LEN + 1 + ID_LEN * 4 + self.name.len());
    raw.extend_from_slice(&self.token.to_be_bytes());
    raw.push(self.engine as u8);
    raw.extend_from_slice(&self.source.to_be_bytes());
    raw.extend_from_slice(&self.binding.to_be_bytes());
    raw.extend_from_slice(&self.namespace.to_be_bytes());
    raw.extend_from_slice(&self.ticket.to_be_bytes());
    raw.extend_from_slice(self.name.as_bytes());
    raw
  }

  pub(super) fn decode(org_id: OrgId, raw: &[u8]) -> Result<Self> {
    if raw == [0] {
      return Err(Error::Retired);
    }
    let head_len = ID_LEN + 1 + ID_LEN * 4;
    let (head, bytes) = raw.split_at_checked(head_len).ok_or(Error::CorruptValue)?;
    let token = decode_u64_be(head.get(..ID_LEN).ok_or(Error::CorruptValue)?)?;
    let engine = EngineKind::from_tag(*head.get(ID_LEN).ok_or(Error::CorruptValue)?)
      .ok_or(Error::CorruptValue)?;
    let source = decode_u64_be(
      head
        .get(ID_LEN + 1..ID_LEN + 1 + ID_LEN)
        .ok_or(Error::CorruptValue)?,
    )?;
    let binding = decode_u64_be(
      head
        .get(ID_LEN + 1 + ID_LEN..ID_LEN + 1 + ID_LEN * 2)
        .ok_or(Error::CorruptValue)?,
    )?;
    let namespace = decode_u64_be(
      head
        .get(ID_LEN + 1 + ID_LEN * 2..ID_LEN + 1 + ID_LEN * 3)
        .ok_or(Error::CorruptValue)?,
    )?;
    let ticket = decode_u64_be(
      head
        .get(ID_LEN + 1 + ID_LEN * 3..head_len)
        .ok_or(Error::CorruptValue)?,
    )?;
    let name = from_utf8(bytes).map_err(|_| Error::CorruptValue)?;
    if token == 0 || source == 0 || binding == 0 || ticket == 0 || !valid_name(engine, name) {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      org_id,
      token,
      engine,
      name: name.to_owned().into(),
      source,
      binding,
      namespace,
      ticket,
    })
  }
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Claim a name and a request atomically. Re-read both indexes on a CAS race.
  pub(super) async fn reserve_db(
    &self,
    req: DbRequest,
    engine: EngineKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<DbReservation> {
    if !valid_name(engine, name) {
      return Err(Error::InvalidReservation);
    }
    if req.source == 0 || req.binding == 0 || req.ticket == 0 {
      return Err(Error::InvalidReservation);
    }
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        if let Some((row, meta)) = self
          .find_reservation_txn(&txn, req, Some((engine, name)), budget)
          .await?
        {
          return Ok(Ok((row, meta)));
        }
        let binding = org_binding_key(req.source, req.binding);
        let meta = self
          .bound_org_txn(&txn, &binding, budget)
          .await?
          .ok_or(Error::UnknownOrg)?;
        let org = meta.org_id;
        meta.check_engine(engine)?;
        let index = db_name_key(org, req.namespace, engine, name);
        if self.get_one_txn(&txn, &index, budget).await?.is_some() {
          return Err(Error::DatabaseExists);
        }
        let key = db_request_key(org, req.source, req.namespace, req.ticket);
        let reservation = DbReservation {
          org_id: org,
          token: ts,
          engine,
          name: name.to_owned().into(),
          source: req.source,
          binding: req.binding,
          namespace: req.namespace,
          ticket: req.ticket,
        };
        let raw = reservation.encode();
        let mutation_li = vec![
          CatalogMutation::lock(&binding).with_cond(WriteCond::IfPresent),
          CatalogMutation::lock(&org_key(org)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&key, &raw).with_cond(WriteCond::IfAbsent),
          CatalogMutation::put(&index, &ts.to_be_bytes()).with_cond(WriteCond::IfAbsent),
        ];
        Ok(Err((reservation, mutation_li)))
      }
      .await;
      let (reservation, mutation_li) = match prepare {
        Ok(Ok((row, _))) => {
          let _ = txn.rollback().await;
          return Ok(row);
        }
        Ok(Err(write)) => write,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(reservation),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Looks up an existing reservation inside `txn` without mutating state.
  pub(super) async fn lookup_reservation_txn(
    &self,
    txn: &B::Txn,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> Result<Option<(DbReservation, OrgMeta)>> {
    if req.source == 0 || req.binding == 0 || req.ticket == 0 {
      return Err(Error::InvalidReservation);
    }
    check_budget(&budget)?;
    self.find_reservation_txn(txn, req, None, budget).await
  }

  async fn find_reservation_txn(
    &self,
    txn: &B::Txn,
    req: DbRequest,
    create: Option<(EngineKind, &str)>,
    budget: TimeoutBudget,
  ) -> Result<Option<(DbReservation, OrgMeta)>> {
    let binding = org_binding_key(req.source, req.binding);
    let meta = self
      .bound_org_txn(txn, &binding, budget)
      .await?
      .ok_or(Error::UnknownOrg)?;
    let org = meta.org_id;
    let key = db_request_key(org, req.source, req.namespace, req.ticket);
    let Some(raw) = self.get_one_txn(txn, &key, budget).await? else {
      return Ok(None);
    };
    let row = DbReservation::decode(org, &raw)?;
    if row.source != req.source
      || row.binding != req.binding
      || row.namespace != req.namespace
      || row.ticket != req.ticket
    {
      return Err(Error::RequestConflict);
    }
    meta.check_engine(row.engine)?;
    if create.is_some_and(|pair| pair != (row.engine, row.name.as_str())) {
      return Err(Error::RequestConflict);
    }
    let install = self
      .get_one_txn(txn, &db_install_key(org, row.token), budget)
      .await?;
    if let Some(raw) = install {
      let job = DbInstall::parse_job(&raw, &row)?;
      let resource_raw = self
        .get_one_txn(txn, &db_resource_key(org, job.db_id), budget)
        .await?
        .ok_or(Error::CorruptKey)?;
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != org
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
      // A rename deletes the old display-name index. Same-ticket replay is
      // still validated against the request row and resource record; only
      // the current name must still own its unique index.
      if resource.name.as_str() == row.name.as_str() {
        let index = db_name_key(org, req.namespace, row.engine, resource.name.as_str());
        let token = self
          .get_one_txn(txn, &index, budget)
          .await?
          .ok_or(Error::CorruptKey)?;
        if decode_u64_be(&token)? != row.token {
          return Err(Error::CorruptKey);
        }
      }
    } else {
      let index = db_name_key(org, req.namespace, row.engine, &row.name);
      let token = self
        .get_one_txn(txn, &index, budget)
        .await?
        .ok_or(Error::CorruptKey)?;
      if decode_u64_be(&token)? != row.token {
        return Err(Error::CorruptKey);
      }
    }
    Ok(Some((row, meta)))
  }
}
