//! Shared acknowledgement range construction and bounded receive-window tracking.

use std::collections::BTreeSet;

use crate::frame::AckRange;

/// Maximum ACK ranges encoded in a single ACK frame.
pub const MAX_ACK_RANGES: usize = 32;
/// Maximum tracked packet numbers in a single receive window.
pub const MAX_RECV_PN_TRACK: usize = 512;
/// Maximum distance behind `largest_recv` retained in `recv_pn`.
pub const MAX_RECV_PN_SPAN: u64 = 2048;

/// Builds descending contiguous [`AckRange`] entries capped at `max_ranges`.
#[must_use]
pub fn build_ack_ranges(set: &BTreeSet<u64>, max_ranges: usize) -> Vec<AckRange> {
  let mut out = Vec::new();
  let mut it = set.iter().rev().copied();
  let Some(first) = it.next() else {
    return out;
  };
  let mut smallest = first;
  let mut largest = first;
  for pn in it {
    if pn + 1 == smallest {
      smallest = pn;
      continue;
    }
    out.push(AckRange { smallest, largest });
    if out.len() >= max_ranges {
      return out;
    }
    smallest = pn;
    largest = pn;
  }
  out.push(AckRange { smallest, largest });
  out
}

/// Inserts one received packet number and trims the tracked receive window.
pub fn record_recv_pn(set: &mut BTreeSet<u64>, largest: Option<u64>, pn: u64) {
  set.insert(pn);
  trim_recv_pn(set, largest);
}

/// Drops packet numbers beyond the retained span or cardinality cap.
pub fn trim_recv_pn(set: &mut BTreeSet<u64>, largest: Option<u64>) {
  let Some(largest) = largest else {
    return;
  };
  let floor = largest.saturating_sub(MAX_RECV_PN_SPAN);
  while let Some(&first) = set.first() {
    if first < floor || set.len() > MAX_RECV_PN_TRACK {
      set.pop_first();
    } else {
      break;
    }
  }
}
