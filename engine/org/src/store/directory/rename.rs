//! Atomic database rename transaction.

use anydb_base::TimeoutBudget;
use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KvStore, KvTxn, WriteCond};

use super::{
  super::{
    OrgMetaRecorder, OrgStore, provision::parse_install_locator, reserve::valid_name, retry_cas,
  },
  DbRename,
};
use crate::{
  DbResource, Error, Result,
  error::check_budget,
  key::{db_install_key, db_name_key, db_resource_key, decode_u64_be, org_key},
};

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Renames one published database in a single transaction.
  ///
  /// The org row, generation, current old name and both unique name indexes are
  /// checked together. Physical database name, login and billing identity stay
  /// untouched, while the old ticket keeps resolving the same resource through
  /// the resource record.
  pub async fn rename_db(&self, rename: DbRename<'_>, budget: TimeoutBudget) -> Result<DbResource> {
    let DbRename {
      org_id,
      db_id,
      generation,
      old_name,
      new_name,
    } = rename;
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        let resource_key = db_resource_key(org_id, db_id);
        let Some(raw) = self.get_one_txn(&txn, &resource_key, budget).await? else {
          return Err(Error::Retired);
        };
        let resource = DbResource::decode(&raw)?;
        if resource.org_id != org_id
          || resource.db_id != db_id
          || resource.generation != generation
          || resource.is_retired()
        {
          return Err(Error::Retired);
        }
        let Some(meta) = self.org_txn(&txn, org_id, budget).await? else {
          return Err(Error::UnknownOrg);
        };
        meta.check_engine(resource.engine)?;
        let Some(install_raw) = self
          .get_one_txn(&txn, &db_install_key(org_id, generation), budget)
          .await?
        else {
          return Err(Error::Retired);
        };
        let locator = parse_install_locator(&install_raw)?;
        if locator.db_id != db_id {
          return Err(Error::CorruptValue);
        }
        if !locator.ready {
          return Err(Error::ProvisionPending);
        }
        if resource.name.as_str() == new_name {
          // Only a true no-op rename may succeed when the resource already
          // carries the requested name; every other old_name is a conflict.
          return if old_name == new_name {
            Ok(Ok(resource))
          } else {
            Err(Error::RequestConflict)
          };
        }
        if resource.name.as_str() != old_name {
          return Err(Error::RequestConflict);
        }
        if !valid_name(resource.engine, new_name) {
          return Err(Error::InvalidReservation);
        }
        let old_key = db_name_key(
          org_id,
          resource.namespace,
          resource.engine,
          resource.name.as_str(),
        );
        let Some(old_raw) = self.get_one_txn(&txn, &old_key, budget).await? else {
          return Err(Error::Retired);
        };
        if decode_u64_be(&old_raw)? != generation {
          return Err(Error::CorruptKey);
        }
        let new_key = db_name_key(org_id, resource.namespace, resource.engine, new_name);
        if self.get_one_txn(&txn, &new_key, budget).await?.is_some() {
          return Err(Error::DatabaseExists);
        }
        let mut updated = resource;
        updated.name = new_name.to_owned().into();
        let mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::delete(&old_key).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&new_key, &generation.to_be_bytes())
            .with_cond(WriteCond::IfAbsent),
          CatalogMutation::put(&resource_key, &updated.encode()?)
            .with_cond(WriteCond::IfPresent),
        ];
        Ok(Err((updated, mutation_li)))
      }
      .await;
      let (updated, mutation_li) = match prepare {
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
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(updated),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
