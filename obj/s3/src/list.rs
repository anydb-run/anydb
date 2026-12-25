//! Sorted in-memory metadata index with `O(K log N)` delimiter skip-scan.

use core::cell::Cell;
use std::{collections::BTreeMap, ops::Bound};

use ihash::HashSet;

use crate::{
  error::{Error, Result},
  key::{
    OBJ_OBJECT_CURRENT, ObjKey, bucket_object_range, decode_obj_key, is_in_sub, object_current_key,
    object_prefix_bounds,
  },
};

/// Paginated listing request.
pub struct ListReq<'a> {
  /// Owning bucket id.
  pub bucket_id: u64,
  /// Logical key prefix.
  pub prefix: &'a str,
  /// Optional directory delimiter such as `/`.
  pub delimiter: Option<char>,
  /// Exclusive lower cursor key.
  pub start_after: Option<&'a str>,
  /// Maximum returned object entries.
  pub limit: usize,
}

/// One listed object entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListItem {
  /// Logical object key.
  pub key: String,
  /// Encoded metadata value bytes.
  pub value: Vec<u8>,
}

/// One page of objects and folded common prefixes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListPage {
  /// Returned object entries in key order.
  pub item_li: Vec<ListItem>,
  /// Folded directory prefixes in key order.
  pub common_prefix_li: Vec<String>,
  /// Last returned object key when additional entries remain.
  pub next_cursor: Option<String>,
  /// Whether more entries remain.
  pub truncated: bool,
}

/// Instrumented BTree metadata index.
#[derive(Debug, Default)]
pub struct ObjectMetaIndex {
  rows: BTreeMap<Vec<u8>, Vec<u8>>,
  read_key_cnt: Cell<u64>,
  seek_cnt: Cell<u64>,
}

impl ObjectMetaIndex {
  /// Creates an empty metadata index.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Inserts or replaces one encoded `ObjectCurrent` row.
  pub fn put_current(&mut self, bucket_id: u64, key: &str, value: Vec<u8>) {
    self.rows.insert(object_current_key(bucket_id, key), value);
  }

  /// Removes one encoded `ObjectCurrent` row.
  pub fn remove_current(&mut self, bucket_id: u64, key: &str) -> Option<Vec<u8>> {
    self.rows.remove(&object_current_key(bucket_id, key))
  }

  /// Number of logical object keys read by listing operations.
  #[must_use]
  pub fn read_key_cnt(&self) -> u64 {
    self.read_key_cnt.get()
  }

  /// Number of bounded seek operations issued.
  #[must_use]
  pub fn seek_cnt(&self) -> u64 {
    self.seek_cnt.get()
  }

  /// Resets instrumentation counters.
  pub fn reset_stats(&self) {
    self.read_key_cnt.set(0);
    self.seek_cnt.set(0);
  }

  /// Number of resident rows.
  #[must_use]
  pub fn len(&self) -> usize {
    self.rows.len()
  }

  /// Whether the index is empty.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.rows.is_empty()
  }

  /// Computes the initial encoded lower bound for a listing request.
  fn initial_lower(&self, req: &ListReq<'_>) -> Vec<u8> {
    if let Some(cursor) = req.start_after {
      if req
        .delimiter
        .is_some_and(|delimiter| cursor.ends_with(delimiter))
        && let Some((_, end)) = object_prefix_bounds(req.bucket_id, cursor)
      {
        return end;
      }
      let key = object_current_key(req.bucket_id, cursor);
      let mut next = key;
      next.push(0);
      return next;
    }
    if req.prefix.is_empty() {
      return bucket_object_range(req.bucket_id).0;
    }
    object_prefix_bounds(req.bucket_id, req.prefix).map_or_else(
      || object_current_key(req.bucket_id, req.prefix),
      |(start, _)| start,
    )
  }

  fn skip_prefix_start(&self, bucket_id: u64, prefix: &str) -> Vec<u8> {
    object_prefix_bounds(bucket_id, prefix).map_or_else(Vec::new, |(_, end)| end)
  }

  /// Lists one bucket prefix page with delimiter subtree skipping.
  pub fn list_page(&self, req: &ListReq<'_>) -> Result<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage::default());
    }
    if req.delimiter.is_some_and(|ch| ch == '\0') {
      return Err(Error::InvalidArg("NUL delimiter"));
    }
    let (bucket_start, bucket_end) = bucket_object_range(req.bucket_id);
    let mut lower = self.initial_lower(req);
    if lower < bucket_start {
      lower = bucket_start;
    }
    let mut item_li = Vec::new();
    let mut common_li: Vec<String> = Vec::new();
    let mut common_seen: HashSet<String> = HashSet::default();
    let mut last_cursor: Option<String> = None;
    let mut truncated = false;

    'outer: loop {
      if lower >= bucket_end {
        break;
      }
      self.seek_cnt.set(self.seek_cnt.get().saturating_add(1));
      let mut iter = self
        .rows
        .range((
          Bound::Included(lower.clone()),
          Bound::Excluded(bucket_end.clone()),
        ))
        .peekable();
      loop {
        let Some((raw_key, raw_value)) = iter.next() else {
          break 'outer;
        };
        self
          .read_key_cnt
          .set(self.read_key_cnt.get().saturating_add(1));
        let Ok(ObjKey::ObjectCurrent { bucket_id, key }) = decode_obj_key(raw_key) else {
          continue;
        };
        if bucket_id != req.bucket_id || !key.starts_with(req.prefix) {
          break 'outer;
        }
        if let Some(delimiter) = req.delimiter {
          let rest = &key[req.prefix.len()..];
          if let Some(pos) = rest.find(delimiter) {
            let mut common = String::with_capacity(req.prefix.len() + pos + delimiter.len_utf8());
            common.push_str(req.prefix);
            common.push_str(&rest[..pos]);
            common.push(delimiter);
            let fresh = common_seen.insert(common.clone());
            if fresh {
              if item_li.len() + common_li.len() >= req.limit {
                truncated = true;
                last_cursor = Some(common);
                break 'outer;
              }
              common_li.push(common.clone());
              last_cursor = Some(common.clone());
            }
            let skip = self.skip_prefix_start(req.bucket_id, &common);
            if skip.is_empty() || skip >= bucket_end {
              break 'outer;
            }
            if item_li.len() + common_li.len() >= req.limit {
              let next_start = skip.clone();
              truncated = self
                .rows
                .range((
                  Bound::Included(next_start),
                  Bound::Excluded(bucket_end.clone()),
                ))
                .next()
                .is_some();
              break 'outer;
            }
            lower = skip;
            continue 'outer;
          }
        }
        if item_li.len() + common_li.len() >= req.limit {
          truncated = true;
          break 'outer;
        }
        last_cursor = Some(key.clone());
        item_li.push(ListItem {
          key,
          value: raw_value.clone(),
        });
        if item_li.len() + common_li.len() >= req.limit {
          truncated = iter.peek().is_some();
          break 'outer;
        }
      }
    }

    let next_cursor = if truncated { last_cursor } else { None };
    Ok(ListPage {
      item_li,
      common_prefix_li: common_li,
      next_cursor,
      truncated,
    })
  }
}

/// Validates that one raw key belongs to the object current subdomain.
#[must_use]
pub fn is_current_key(raw: &[u8]) -> bool {
  is_in_sub(OBJ_OBJECT_CURRENT, raw)
}
