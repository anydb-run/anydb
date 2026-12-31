//! Byte glob matching for keys and ACL patterns.

use byte_wild::glob_match;

#[test]
fn wildcards_match_across_arbitrary_bytes() {
  assert!(glob_match(b"user:*", b"user:42"));
  assert!(glob_match(b"user:?", b"user:\0"));
  assert!(glob_match(b"*", b""));
  assert!(!glob_match(b"*a", b""));
  assert!(!glob_match(b"user:*", b"role:42"));
  assert!(glob_match(b"a*b*c", b"axxbyyc"));
  assert!(glob_match(b"a**b", b"ab"));
}

#[test]
fn classes_ranges_and_negation() {
  assert!(glob_match(b"[a-c]x", b"bx"));
  assert!(!glob_match(b"[a-c]x", b"dx"));
  assert!(glob_match(b"[^a-c]x", b"dx"));
  assert!(glob_match(b"[\\]]x", b"]x"));
  // A reversed range is still a valid interval.
  assert!(glob_match(b"[c-a]x", b"bx"));
  // An unterminated class is a literal bracket.
  assert!(glob_match(b"[abc", b"[abc"));
}

#[test]
fn escape_turns_metacharacters_literal() {
  assert!(glob_match(b"a\\*b", b"a*b"));
  assert!(!glob_match(b"a\\*b", b"axb"));
  assert!(glob_match(b"a\\?b", b"a?b"));
  assert!(!glob_match(b"a\\?b", b"axb"));
  assert!(glob_match(b"a\\\\b", b"a\\b"));
}

#[test]
fn non_utf8_payload_matches_bytewise() {
  assert!(glob_match(b"k:*", b"k:\xFF\x00\x80"));
  assert!(glob_match(b"k:?", b"k:\xFF"));
}

#[test]
fn byte_glob_stays_case_sensitive() {
  assert!(glob_match(b"a*", b"abc"));
  assert!(!glob_match(b"A*", b"abc"));
}

#[test]
fn retry_and_trailing_escape() {
  assert!(glob_match(br"*a\*?b", b"aa*xba*yb"));
  assert!(glob_match(br"*\", br"x\"));
  assert!(glob_match(b"[]]", b"]"));
  assert!(!glob_match(b"*a*a*b", &[b'a'; 4096]));
}
