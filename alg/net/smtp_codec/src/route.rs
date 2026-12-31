//! Shared mail route-rule matching helpers.

/// Maximum DFS forwarding depth allowed across managed mail domains.
pub const MAX_ROUTE_CYCLE_DEPTH: usize = 8;

/// Route rule exact local-part match.
pub const ROUTE_EXACT: u8 = 0;
/// Route rule `+` sub-address prefix match.
pub const ROUTE_PLUS_PREFIX: u8 = 1;
/// Route rule catch-all match.
pub const ROUTE_CATCH_ALL: u8 = 2;

/// Returns whether a route rule of `kind` and `pattern` matches normalized `local_norm`.
#[must_use]
pub fn route_matches(kind: u8, pattern: &str, local_norm: &str) -> bool {
  let pat = pattern.trim().to_ascii_lowercase();
  match kind {
    ROUTE_EXACT => pat == local_norm,
    ROUTE_PLUS_PREFIX => {
      local_norm == pat
        || local_norm
          .strip_prefix(&pat)
          .is_some_and(|suffix| suffix.starts_with('+'))
    }
    ROUTE_CATCH_ALL => pat.is_empty() || pat == "*" || pat == "@",
    _ => false,
  }
}
