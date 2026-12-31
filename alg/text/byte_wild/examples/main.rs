use byte_wild::{Fold, LikeErr, glob_match, like_match, like_match_ci, like_match_with};

fn main() {
  assert!(glob_match(b"user:[a-z]*", b"user:a\xff"));
  assert!(like_match("ab%cd", "ab--cd").unwrap());
  // `_` matches one character instead of one byte.
  assert!(like_match("_", "中").unwrap());
  assert!(like_match_ci("local%", "LOCALHOST").unwrap());
  // `ESCAPE '%'` quotes the percent sign that follows it.
  assert!(like_match_with("100%%x", "100%x", Some('%'), Fold::None).unwrap());
  assert_eq!(like_match("abc\\", "abc"), Err(LikeErr::DanglingEscape));
}
