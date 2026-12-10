//! Route splitting shared by the mock router and its region cache.

use std::rc::Rc;

use anydb_kv::{RegionMeta, Route};

/// One resolved region piece: metadata, inclusive start and exclusive end.
pub(crate) type RegionSplitLi = Vec<(Rc<RegionMeta>, Vec<u8>, Vec<u8>)>;

/// Appends the routes of one region piece, split at its bucket boundaries.
pub(crate) fn push_route_li(
  out: &mut Vec<Route>,
  meta: &RegionMeta,
  begin: Vec<u8>,
  end: Vec<u8>,
) {
  match meta.bucket.as_ref() {
    Some(bucket) if !bucket.key_li.is_empty() => {
      for (start, end) in bucket.sub_range_li(&begin, &end) {
        out.push(Route {
          start,
          end,
          region_id: meta.id,
          store_id: meta.store_id,
        });
      }
    }
    _ => out.push(Route {
      start: begin,
      end,
      region_id: meta.id,
      store_id: meta.store_id,
    }),
  }
}

/// Converts one region split into routes in ascending order.
pub(crate) fn route_li_from_split(split_li: RegionSplitLi) -> Vec<Route> {
  let mut out = Vec::new();
  for (meta, start, end) in split_li {
    push_route_li(&mut out, &meta, start, end);
  }
  out
}
