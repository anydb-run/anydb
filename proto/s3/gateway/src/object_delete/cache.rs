//! O(K) per-key `VersionListEntry` cursor cache for batch deletes.

use std::collections::VecDeque;

use anydb_spi_kv::{KeyRange, KvTxn};
use ihash::{HashMap, HashSet};

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    VersionListEntry, decode_cfg_exact, decode_version_list_parts, format_version_id_for,
    version_list_object_range,
  },
};

const DELETE_VL_SCAN_PAGE: usize = 256;

#[derive(Clone)]
pub(super) struct VersionListRow {
  pub(super) vlk: Vec<u8>,
  pub(super) hlc_ms: u64,
  pub(super) hlc_logical: u32,
  pub(super) seq: u64,
  pub(super) is_null: bool,
  pub(super) is_dm: bool,
}

impl VersionListRow {
  pub(super) fn version_id(&self) -> String {
    format_version_id_for(self.is_null, self.hlc_ms, self.hlc_logical, self.seq)
  }
}

struct KeyVersionCursor {
  next_start: Vec<u8>,
  end: Vec<u8>,
  exhausted: bool,
  cached: VecDeque<VersionListRow>,
}

#[derive(Default)]
pub(super) struct BatchVersionCache {
  deleted_vls: HashSet<Vec<u8>>,
  per_key: HashMap<String, KeyVersionCursor>,
}

impl BatchVersionCache {
  pub(super) fn mark_deleted(&mut self, key: &str, vlk: Vec<u8>) {
    self.deleted_vls.insert(vlk);
    if let Some(cursor) = self.per_key.get_mut(key) {
      while cursor
        .cached
        .front()
        .is_some_and(|row| self.deleted_vls.contains(&row.vlk))
      {
        let _ = cursor.cached.pop_front();
      }
    }
  }

  pub(super) async fn peek_latest<T: KvTxn>(
    &mut self,
    txn: &T,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<VersionListRow>> {
    if !self.per_key.contains_key(key) {
      let (start, end) = version_list_object_range(bucket_id, key);
      self.per_key.insert(
        key.to_owned(),
        KeyVersionCursor {
          next_start: start,
          end,
          exhausted: false,
          cached: VecDeque::new(),
        },
      );
    }
    let Some(cursor) = self.per_key.get_mut(key) else {
      return Ok(None);
    };
    loop {
      while cursor
        .cached
        .front()
        .is_some_and(|row| self.deleted_vls.contains(&row.vlk))
      {
        let _ = cursor.cached.pop_front();
      }
      if let Some(front) = cursor.cached.front() {
        return Ok(Some(front.clone()));
      }
      if cursor.exhausted || cursor.next_start >= cursor.end {
        return Ok(None);
      }
      let batch = txn
        .scan(
          &KeyRange::forward(
            cursor.next_start.clone(),
            cursor.end.clone(),
            DELETE_VL_SCAN_PAGE,
          ),
          None,
        )
        .await?;
      if batch.is_empty() {
        cursor.exhausted = true;
        return Ok(None);
      }
      let batch_len = batch.len();
      let mut last_key = Vec::new();
      for pair in batch {
        last_key = pair.key.clone();
        if self.deleted_vls.contains(&pair.key) {
          continue;
        }
        let Some((_, _, hlc_ms, hlc_logical, seq)) = decode_version_list_parts(&pair.key) else {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            "corrupt VersionList key",
          ));
        };
        let entry: VersionListEntry = decode_cfg_exact(&pair.val)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
        cursor.cached.push_back(VersionListRow {
          vlk: pair.key,
          hlc_ms,
          hlc_logical,
          seq,
          is_null: entry.is_null_version(),
          is_dm: entry.is_delete_marker(),
        });
      }
      if batch_len < DELETE_VL_SCAN_PAGE {
        cursor.exhausted = true;
      } else {
        last_key.push(0);
        cursor.next_start = last_key;
      }
    }
  }
}
