//! Global billing resource listing across org directories.

use anydb_base::{DatabaseId, OrgId, PrefixRange, TimeoutBudget};
use anydb_kv_spi::{KeyRange, KvStore, KvTxn};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::next_key;

use super::{
  super::{
    OrgMetaRecorder, OrgStore,
    provision::{InstallLocator, parse_install_locator},
  },
  DB_RESOURCE_PAGE_MAX,
};
use crate::{
  DbInstall, DbReservation, Error, Result,
  error::{budget_deadline, check_budget, map_kv_err},
  key::{
    db_install_key, db_request_key, db_resource_all_prefix, db_resource_key, decode_u64_be,
    org_binding_key, org_key, parse_db_resource_key,
  },
  model::{BillingCursor, BillingResource, BillingResourcePage, DbResource, OrgMetaRow},
};

/// One readable resource candidate before its org binding is verified.
struct Candidate {
  org_id: OrgId,
  db_id: DatabaseId,
  resource: DbResource,
  locator: InstallLocator,
  source: u64,
  binding: u64,
  ticket: u64,
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Reads one database billing resource at a single snapshot timestamp.
  ///
  /// The resource, install handoff, organization and binding rows all come
  /// from the same transaction snapshot. The install payload is decoded through
  /// [`DbInstall::parse_job`] so the six nonzero identifiers are validated,
  /// and the binding row must still point back to `org_id`.
  ///
  /// Retiring resources stay visible with `retired = true`; a missing or
  /// unpublished install returns [`Error::ProvisionPending`].
  pub async fn get_billing_resource(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<BillingResource>> {
    check_budget(&budget)?;
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(resource_raw) = self
        .get_one_txn(&txn, &db_resource_key(org_id, db_id), budget)
        .await?
      else {
        return Ok(None);
      };
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != org_id || resource.db_id != db_id {
        return Err(Error::CorruptValue);
      }
      let install_key = db_install_key(org_id, resource.generation);
      let main_key = org_key(org_id);
      let mut raw_li = self
        .get_many_txn(&txn, &[&install_key, &main_key], budget)
        .await?;
      let org_raw = raw_li.pop().ok_or(Error::CorruptKey)?;
      let install_raw = raw_li.pop().ok_or(Error::ProvisionPending)?;
      let Some(install_raw) = install_raw else {
        return Err(Error::ProvisionPending);
      };
      let locator = parse_install_locator(&install_raw)?;
      if locator.db_id != resource.db_id {
        return Err(Error::CorruptValue);
      }
      let retired = resource.is_retired();
      let reservation = if retired {
        DbReservation {
          org_id,
          token: resource.generation,
          engine: resource.engine,
          name: resource.name.clone(),
          source: locator.source,
          binding: locator.binding,
          namespace: resource.namespace,
          ticket: locator.ticket,
        }
      } else {
        let req_key = db_request_key(org_id, locator.source, resource.namespace, locator.ticket);
        let req_raw = self
          .get_one_txn(&txn, &req_key, budget)
          .await?
          .ok_or(Error::CorruptKey)?;
        let reservation = DbReservation::decode(org_id, &req_raw)?;
        if reservation.token != resource.generation
          || reservation.engine != resource.engine
          || reservation.namespace != resource.namespace
          || reservation.source != locator.source
          || reservation.binding != locator.binding
          || reservation.ticket != locator.ticket
        {
          return Err(Error::CorruptValue);
        }
        reservation
      };
      let job = DbInstall::parse_job(&install_raw, &reservation)?;
      if job.db_id != resource.db_id {
        return Err(Error::CorruptValue);
      }
      if !job.ready {
        return Err(Error::ProvisionPending);
      }
      let Some(binding_raw) = self
        .get_one_txn(
          &txn,
          &org_binding_key(reservation.source, reservation.binding),
          budget,
        )
        .await?
      else {
        return Err(Error::CorruptKey);
      };
      let bound_org = OrgId::new(decode_u64_be(&binding_raw)?);
      if bound_org != org_id {
        return Err(Error::CorruptValue);
      }
      let org_raw = org_raw.ok_or(Error::UnknownOrg)?;
      let meta = OrgMetaRow::decode(&org_raw)?.meta;
      if meta.org_id != org_id {
        return Err(Error::CorruptKey);
      }
      Ok(Some(BillingResource {
        org_id,
        org_name: meta.name,
        db_id,
        engine: resource.engine,
        name: resource.name,
        namespace: resource.namespace,
        source: reservation.source,
        binding: reservation.binding,
        ticket: reservation.ticket,
        generation: resource.generation,
        user_id: job.user_id,
        role_id: job.role_id,
        retired,
      }))
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Pages every provisioned database resource in the directory, including
  /// retiring rows, joined with its reservation and install identity.
  ///
  /// Unpublished installs are omitted from the page but never stall the
  /// cursor. The returned receipt parameters are trusted directory facts, not
  /// caller input.
  pub async fn list_billing_resource_li(
    &self,
    after: Option<BillingCursor>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<BillingResourcePage> {
    check_budget(&budget)?;
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let limit = limit.clamp(1, DB_RESOURCE_PAGE_MAX) as usize;
      let prefix = db_resource_all_prefix();
      let mut begin = match after {
        Some(cursor) => next_key(&db_resource_key(cursor.org_id, cursor.db_id)),
        None => prefix.clone(),
      };
      let end = PrefixRange::new(&prefix)
        .end()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      if begin >= end {
        return Ok(BillingResourcePage::default());
      }
      let mut org_meta_map = HashMap::new();
      let mut binding_map: HashMap<(u64, u64), OrgId> = HashMap::new();
      let mut entry_li: Vec<BillingResource> = Vec::with_capacity(limit);
      loop {
        if begin >= end {
          break;
        }
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(
          begin.clone(),
          end.clone(),
          limit.saturating_add(1),
        );
        let pair_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        let Some(last_key) = pair_li.last().map(|pair| pair.key.clone()) else {
          break;
        };
        let exhausted = pair_li.len() < limit + 1;
        let mut resource_li = Vec::with_capacity(pair_li.len());
        for pair in &pair_li {
          let Some((org_id, db_id)) = parse_db_resource_key(&pair.key) else {
            return Err(Error::CorruptKey);
          };
          let resource = DbResource::decode(&pair.val)?;
          if resource.org_id != org_id || resource.db_id != db_id {
            return Err(Error::CorruptValue);
          }
          resource_li.push((org_id, db_id, resource));
        }
        let mut missing_org_li = Vec::new();
        let mut seen_org = HashSet::new();
        for &(org_id, ..) in &resource_li {
          if !org_meta_map.contains_key(&org_id) && seen_org.insert(org_id) {
            missing_org_li.push(org_id);
          }
        }
        if !missing_org_li.is_empty() {
          let org_key_li: Vec<Vec<u8>> = missing_org_li.iter().map(|&id| org_key(id)).collect();
          let org_key_refs: Vec<&[u8]> = org_key_li.iter().map(Vec::as_slice).collect();
          let org_raw_li = self.get_many_txn(&txn, &org_key_refs, budget).await?;
          for (org_id, raw) in missing_org_li.into_iter().zip(org_raw_li) {
            let raw = raw.ok_or(Error::UnknownOrg)?;
            let meta = OrgMetaRow::decode(&raw)?.meta;
            if meta.org_id != org_id {
              return Err(Error::CorruptKey);
            }
            org_meta_map.insert(org_id, meta);
          }
        }
        let install_key_li: Vec<Vec<u8>> = resource_li
          .iter()
          .map(|(org_id, _, resource)| db_install_key(*org_id, resource.generation))
          .collect();
        let install_key_refs: Vec<&[u8]> = install_key_li.iter().map(Vec::as_slice).collect();
        let install_raw_li = self.get_many_txn(&txn, &install_key_refs, budget).await?;
        let mut candidate_li = Vec::with_capacity(resource_li.len());
        for ((org_id, db_id, resource), install_raw) in resource_li.into_iter().zip(install_raw_li)
        {
          let Some(install_raw) = install_raw else {
            continue;
          };
          let locator = parse_install_locator(&install_raw)?;
          if locator.db_id != resource.db_id {
            return Err(Error::CorruptValue);
          }
          if !locator.ready {
            continue;
          }
          let source = locator.source;
          let binding = locator.binding;
          let ticket = locator.ticket;
          candidate_li.push(Candidate {
            org_id,
            db_id,
            resource,
            locator,
            source,
            binding,
            ticket,
          });
        }
        let mut seen_pair = HashSet::new();
        let mut missing_pair_li = Vec::new();
        for candidate in &candidate_li {
          let pair = (candidate.source, candidate.binding);
          if !binding_map.contains_key(&pair) && seen_pair.insert(pair) {
            missing_pair_li.push(pair);
          }
        }
        if !missing_pair_li.is_empty() {
          let binding_key_li: Vec<Vec<u8>> = missing_pair_li
            .iter()
            .map(|pair| org_binding_key(pair.0, pair.1))
            .collect();
          let binding_key_refs: Vec<&[u8]> = binding_key_li.iter().map(Vec::as_slice).collect();
          let binding_raw_li = self.get_many_txn(&txn, &binding_key_refs, budget).await?;
          for (pair, raw) in missing_pair_li.into_iter().zip(binding_raw_li) {
            let Some(raw) = raw else {
              return Err(Error::CorruptKey);
            };
            let bound_org = OrgId::new(decode_u64_be(&raw)?);
            binding_map.insert(pair, bound_org);
          }
        }
        for candidate in candidate_li {
          let bound_org = *binding_map
            .get(&(candidate.source, candidate.binding))
            .ok_or(Error::CorruptKey)?;
          if bound_org != candidate.org_id {
            return Err(Error::CorruptValue);
          }
          if entry_li.len() == limit {
            // One more readable row exists after a full page, so the cursor is
            // the last entry actually returned.
            let next_after = entry_li.last().map(|entry| BillingCursor {
              org_id: entry.org_id,
              db_id: entry.db_id,
            });
            return Ok(BillingResourcePage {
              entry_li,
              next_after,
            });
          }
          let meta = org_meta_map
            .get(&candidate.org_id)
            .ok_or(Error::UnknownOrg)?;
          let retired = candidate.resource.is_retired();
          entry_li.push(BillingResource {
            org_id: candidate.org_id,
            org_name: meta.name.clone(),
            db_id: candidate.db_id,
            engine: candidate.resource.engine,
            name: candidate.resource.name,
            namespace: candidate.resource.namespace,
            source: candidate.source,
            binding: candidate.binding,
            ticket: candidate.ticket,
            generation: candidate.resource.generation,
            user_id: candidate.locator.user_id,
            role_id: candidate.locator.role_id,
            retired,
          });
        }
        if exhausted {
          break;
        }
        begin = next_key(&last_key);
      }
      Ok(BillingResourcePage {
        entry_li,
        next_after: None,
      })
    }
    .await;
    let _ = txn.rollback().await;
    res
  }
}
