//! Static mapping generated from PostgreSQL 19 `unaccent.rules`.
//!
//! Every source entry in the upstream rules file is a single Unicode code
//! point, so the full 2556-entry table is stored sorted across four
//! submodules. `lookup` partitions to one submodule and binary searches
//! inside it, keeping the search allocation-free and logarithmic. Regenerate
//! with the upstream rules when PG bumps.

mod block0;
mod block1;
mod block2;
mod block3;

/// Contiguous slices of the globally sorted `(source, replacement)` table.
const BLOCK_LI: &[&[(char, &str)]] = &[
  block0::ENTRY_LI,
  block1::ENTRY_LI,
  block2::ENTRY_LI,
  block3::ENTRY_LI,
];

/// Returns the replacement for `ch`, or `None` when it is left untouched.
pub fn lookup(ch: char) -> Option<&'static str> {
  let block_idx =
    BLOCK_LI.partition_point(|entry_li| entry_li.last().is_some_and(|(source, _)| *source < ch));
  let entry_li = BLOCK_LI.get(block_idx)?;
  let idx = entry_li
    .binary_search_by(|(source, _)| source.cmp(&ch))
    .ok()?;
  Some(entry_li[idx].1)
}
