//! Lexical path resolution shared by the validator and the renderer.

/// Resolves `path` from `owner_path` outward, innermost scope first.
///
/// `owner_path` is the dotted path of the declaration that owns the reference.
/// The lookup receives each candidate fully qualified path and returns the
/// mapped value, so both the checker index and the renderer symbol table can
/// share one walk.
pub(crate) fn resolve_path<T>(
  owner_path: &str,
  path: &str,
  lookup: impl Fn(&str) -> Option<T>,
) -> Option<T> {
  if path.is_empty() {
    return None;
  }
  let mut candidate = String::new();
  let mut end = owner_path.len();
  loop {
    candidate.clear();
    candidate.push_str(&owner_path[..end]);
    if !candidate.is_empty() {
      candidate.push('.');
    }
    candidate.push_str(path);
    if let Some(found) = lookup(&candidate) {
      return Some(found);
    }
    if end == 0 {
      return None;
    }
    end = owner_path[..end].rfind('.').unwrap_or(0);
  }
}
