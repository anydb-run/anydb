//! Table descriptor CAS update implementation.

use anydb_base::TimeoutBudget;
use anydb_catalog::{CatalogMutation, SchemaDiffKind, TableMeta, obj_key};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};

use super::{DdlExecutor, SchemaEpoch};
use crate::{
  error::{Error, Result},
  job::TableLease,
};

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Shared implementation of the fenced and unfenced descriptor CAS write.
  pub(super) async fn write_table_cas_inner(
    &self,
    meta: &mut TableMeta,
    lease: Option<&TableLease<'_, B>>,
    budget: TimeoutBudget,
  ) -> Result<(u64, SchemaEpoch)> {
    let (next, fence, commit_ts) = self
      .retry_schema_cas(budget, |txn, start_ts| {
        let snapshot = meta.clone();
        async move {
          let prep: Result<_> = async {
            let (current, ext_li) = self
              .read_table_in_txn(
                &txn,
                (
                  snapshot.org_id.get(),
                  snapshot.db_id.get(),
                  snapshot.schema_id.get(),
                  snapshot.table_id.get(),
                ),
                budget,
              )
              .await?
              .ok_or(Error::TableNotFound(snapshot.table_id.get()))?;
            if current.phys_table_id != snapshot.phys_table_id {
              return Err(Error::InvalidTable(
                "concurrent ddl changed the physical table identity",
              ));
            }
            if current.table_version != snapshot.table_version {
              return Err(Error::InvalidTable(
                "concurrent ddl changed the table descriptor",
              ));
            }
            for index in &snapshot.index_li {
              for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
                if current.column(*column).is_none() {
                  return Err(Error::InvalidTable(
                    "an index column was dropped by a concurrent DDL",
                  ));
                }
              }
            }
            let mut next = snapshot;
            next.table_version = current.table_version.saturating_add(1);
            let (fence, mut mutation_li) = self
              .schema_mutation_in_txn(&txn, &next, start_ts, SchemaDiffKind::Alter, budget)
              .await?;
            let obj = obj_key(
              next.org_id.get(),
              next.db_id.get(),
              next.schema_id.get(),
              next.table_id.get(),
            );
            mutation_li.push(
              CatalogMutation::put(
                &obj,
                &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), &ext_li)?,
              )
              .with_cond(WriteCond::IfPresent),
            );
            if let Some(lease) = lease {
              mutation_li.extend(
                lease
                  .fence_mutation_li(&txn, start_ts, true, budget)
                  .await?,
              );
            }
            Ok((mutation_li, next, fence))
          }
          .await;
          let (mutation_li, next, mut fence) = match prep {
            Ok(ok) => ok,
            Err(err) => {
              let _ = txn.rollback().await;
              return Err(err);
            }
          };
          let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
          fence.epoch = commit_ts;
          Ok((next, fence, commit_ts))
        }
      })
      .await?;
    *meta = next;
    Ok((commit_ts, fence))
  }
}
