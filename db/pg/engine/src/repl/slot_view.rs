//! Read-only logical replication slot lookup over the embedded catalog.

use anydb_base::TimeoutBudget;
use anydb_catalog::{CATALOG_SCAN_PAGE_ROW_MAX, repl_slot_prefix, scan_range_page};
use anydb_pg_repl::{Error, Result, SlotState};
use anydb_spi_kv::KvStore;
use ordkey::prefix_end;

use super::backend_tso;

/// Lists every durable logical replication slot of one org and database.
///
/// Slot rows live in the catalog keyspace, so a session renders
/// `pg_replication_slots` from the storage client alone and never needs a GC
/// source for a read-only catalog view.
///
/// # Errors
///
/// Returns the timestamp, scan or slot decode failure.
pub(crate) async fn scan_repl_slot_li<B: KvStore + Clone + 'static>(
  client: &B,
  org_id: u64,
  db_id: u64,
) -> Result<Vec<SlotState>> {
  let begin = repl_slot_prefix(org_id, db_id);
  let end = prefix_end(&begin).ok_or(Error::Corrupt("slot prefix"))?;
  let ts = backend_tso(client).await?;
  let mut slot_li = Vec::new();
  let mut cursor = begin;
  loop {
    let (pair_li, next) = scan_range_page(
      client,
      cursor,
      end.clone(),
      ts,
      CATALOG_SCAN_PAGE_ROW_MAX,
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| Error::Backend(err.to_string()))?;
    for (_, raw) in pair_li {
      slot_li.push(SlotState::decode(&raw)?);
    }
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(slot_li)
}

/// Read-only view of the logical replication slots of one org and database.
pub struct EmbedReplSlotView<B: KvStore + Clone + 'static> {
  backend: B,
  org_id: u64,
  db_id: u64,
}

impl<B: KvStore + Clone + 'static> EmbedReplSlotView<B> {
  /// Builds one slot view over `backend`.
  #[must_use]
  pub const fn new(backend: B, org_id: u64, db_id: u64) -> Self {
    Self {
      backend,
      org_id,
      db_id,
    }
  }

  /// Lists every durable logical replication slot of this org and database.
  ///
  /// # Errors
  ///
  /// Returns the timestamp, scan or slot decode failure.
  pub async fn list_repl_slot_li(&self) -> Result<Vec<SlotState>> {
    scan_repl_slot_li(&self.backend, self.org_id, self.db_id).await
  }
}
