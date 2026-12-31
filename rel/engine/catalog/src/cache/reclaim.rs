//! Idle reclaim hook trimming `CatalogCache` payload entries and secondary indexes.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_type::CacheReclaimHook;
use hio_trait::ReclaimHook;
use wsieve::WSieve;

use super::{CachedTable, state::EntryIndex};
use crate::model::TableKey;

/// Builds the idle reclaim hook that also untracks evicted catalog keys.
pub(super) fn make_reclaim(
  entry: Rc<RefCell<WSieve<TableKey, Rc<CachedTable>>>>,
  entry_idx: Rc<RefCell<EntryIndex>>,
) -> impl ReclaimHook {
  CacheReclaimHook::with_on_evict(
    entry,
    move |evicted: &[(TableKey, Rc<CachedTable>, usize)]| {
      let mut idx = entry_idx.borrow_mut();
      for (key, ..) in evicted {
        idx.untrack(*key);
      }
    },
  )
}
