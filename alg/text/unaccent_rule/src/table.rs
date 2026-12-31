//! Static mapping generated from PostgreSQL 19 `unaccent.rules`.
//!
//! Every source entry in the upstream rules file is a single Unicode code
//! point, so the full 2662-entry table is stored sorted across four
//! submodules. Combining marks (U+0300..U+0362 and U+20DD..U+20E4) map to the
//! empty string, i.e. deletion. `lookup` skips ASCII, trailing code points,
//! and large empty Unicode ranges in constant time, dispatches directly to
//! one submodule, and binary searches inside it. Regenerate with the upstream
//! rules when PG bumps.

mod block0;
mod block1;
mod block2;
mod block3;

/// Returns the replacement for `ch`, or `None` when it is left untouched.
#[inline]
pub fn lookup(ch: char) -> Option<&'static str> {
  if ch.is_ascii() || ch > '\u{1f129}' {
    return None;
  }
  let entry_li = match ch {
    '\u{33e0}'..='\u{a72f}' | '\u{a7f5}'..='\u{faff}' | '\u{107a6}'..='\u{1d3ff}' => {
      return None;
    }
    '\u{a1}'..='\u{1e49}' => block0::ENTRY_LI,
    '\u{1e4a}'..='\u{2c6c}' => block1::ENTRY_LI,
    '\u{2c6e}'..='\u{1d537}' => block2::ENTRY_LI,
    '\u{1d538}'..='\u{1f129}' => block3::ENTRY_LI,
    _ => return None,
  };
  let idx = entry_li
    .binary_search_by(|(source, _)| source.cmp(&ch))
    .ok()?;
  Some(entry_li[idx].1)
}
