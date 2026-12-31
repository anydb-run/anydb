//! Host-owned builders for non-B-tree index families.

use core::future::{Future, ready};

use anydb_base::TimeoutBudget;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_store::TableStore;
use hio_sync::AbortToken;

use crate::error::{Error, Result};

/// Borrowed target of one family-specific backfill.
pub(super) struct FamilyBuild<'a> {
  pub(super) meta: &'a TableMeta,
  pub(super) index: &'a IndexMeta,
  pub(super) store: &'a TableStore,
}

/// One encoded row key/value pair handed to a host builder.
pub type GinRow = (Vec<u8>, Vec<u8>);

/// One page of encoded table rows handed to a text-search host.
pub struct GinPage<'a> {
  /// Table descriptor the rows belong to.
  pub meta: &'a TableMeta,
  /// GIN index being built.
  pub index: &'a IndexMeta,
  /// Store that decodes the raw rows.
  pub store: &'a TableStore,
  /// Encoded row key and value pairs in table order.
  pub row_li: &'a [GinRow],
}

/// Host-owned GIN builder used by an online index build.
///
/// A host that owns a text-search engine implements this trait and passes it
/// to `DdlExecutor::create_index_with_gin`, so the DDL executor never guesses
/// a GIN key layout.
pub trait GinBackfillHost {
  /// Rejects a host that cannot build GIN at all.
  fn validate(&self) -> Result<()> {
    Ok(())
  }

  /// Appends one page of rows to the GIN index and returns the page size.
  fn apply_page(
    &mut self,
    page: GinPage<'_>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<usize>>;

  /// Makes the writes of the last page durable.
  ///
  /// The executor advances and persists the job cursor only after this call
  /// returns, so a host that buffers a transaction must commit it here. A host
  /// that already commits inside [`Self::apply_page`] keeps the default no-op.
  fn commit_page(&mut self, budget: TimeoutBudget) -> impl Future<Output = Result<()>> {
    let _ = budget;
    ready(Ok(()))
  }
}

/// Default host that rejects GIN builds because no text-search engine is
/// wired.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoGinHost;

impl GinBackfillHost for NoGinHost {
  fn validate(&self) -> Result<()> {
    Err(Error::Unsupported(
      "GIN index build requires a text-search host",
    ))
  }

  async fn apply_page(
    &mut self,
    _page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<usize> {
    Err(Error::Unsupported(
      "GIN index build requires a text-search host",
    ))
  }
}
