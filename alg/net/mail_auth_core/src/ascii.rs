//! UTF-8-safe ASCII case-insensitive prefix and DNS domain suffix helpers.

/// Strips an ASCII case-insensitive `prefix` from `s` without slicing across UTF-8 character boundaries.
pub(crate) fn strip_prefix_ascii_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
  if !prefix.is_ascii() {
    return None;
  }
  let sb = s.as_bytes();
  let pb = prefix.as_bytes();
  let head = sb.get(..pb.len())?;
  if !head.eq_ignore_ascii_case(pb) {
    return None;
  }
  s.get(pb.len()..)
}

/// Matches `candidate` as equal to or a dot-separated subdomain of an ASCII `parent` domain,
/// returning the aligned suffix slice from `candidate` without slicing mid-codepoint.
#[cfg(feature = "verify")]
pub(crate) fn match_domain_suffix_ascii_ci<'a>(
  candidate: &'a str,
  parent: &str,
) -> Option<&'a str> {
  if !parent.is_ascii() || parent.is_empty() {
    return None;
  }
  let cand_bytes = candidate.as_bytes();
  let parent_bytes = parent.as_bytes();
  if cand_bytes.len() < parent_bytes.len() {
    return None;
  }
  let diff = cand_bytes.len() - parent_bytes.len();
  if diff > 0 && cand_bytes[diff - 1] != b'.' {
    return None;
  }
  if !cand_bytes[diff..].eq_ignore_ascii_case(parent_bytes) {
    return None;
  }
  candidate.get(diff..)
}
