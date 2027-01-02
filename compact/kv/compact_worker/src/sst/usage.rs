//! Bottommost logical live-entry observer stripping MVCC trailers and historical versions.

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::{EntryKind, FilterKeyDomain};
use anydb_spi_compact::{CompactResult, SstId};
use anydb_spi_obj::ObjStore;

use super::{StreamCursor, sst_obj_key};
use crate::{
  runner_exec::{ObjRef, WorkerRetryingObj},
  tier::{is_mvcc_delete_val, parse_mvcc_key_parts, parse_mvcc_live_val},
};

#[derive(Default)]
pub(crate) struct LiveUsageObserver {
  last_user_key: Vec<u8>,
  has_last: bool,
}

impl LiveUsageObserver {
  pub(crate) fn observe_entry<F: FnMut(&[u8], &[u8])>(
    &mut self,
    domain: FilterKeyDomain,
    key: &[u8],
    kind: EntryKind,
    val: &[u8],
    cb: &mut F,
  ) {
    if kind != EntryKind::Put {
      return;
    }
    if domain != FilterKeyDomain::UserKeyPrefix {
      cb(key, val);
      return;
    }
    if let Some((user_prefix, ..)) = parse_mvcc_key_parts(key) {
      let already_seen = self.has_last && self.last_user_key.as_slice() == user_prefix;
      if !already_seen {
        self.last_user_key.clear();
        self.last_user_key.extend_from_slice(user_prefix);
        self.has_last = true;
      }
      if already_seen || is_mvcc_delete_val(val) == Some(true) {
        return;
      }
      if let Some(logical_val) = parse_mvcc_live_val(val) {
        cb(user_prefix, logical_val);
      }
      return;
    }
    let already_seen = self.has_last && self.last_user_key.as_slice() == key;
    if !already_seen {
      self.last_user_key.clear();
      self.last_user_key.extend_from_slice(key);
      self.has_last = true;
      cb(key, val);
    }
  }
}

pub(crate) async fn observe_output_sst_usage<O: ObjStore, F: FnMut(&[u8], &[u8])>(
  store: &CompactionsStore<O>,
  sst_li: &[SstId],
  mut cb: F,
) -> CompactResult<()> {
  let obj = WorkerRetryingObj::new(ObjRef(store.inner()));
  let scope = store.scope();
  let mut observer = LiveUsageObserver::default();
  for &sst_id in sst_li {
    let obj_key = sst_obj_key(scope, sst_id)?;
    let (mut cursor, _) = StreamCursor::open(&obj, obj_key, None, None, None).await?;
    let domain = cursor.key_domain();
    while let (Some(entry), _) = cursor.next_entry(&obj).await? {
      observer.observe_entry(domain, &entry.key, entry.kind, &entry.val, &mut cb);
    }
  }
  Ok(())
}
