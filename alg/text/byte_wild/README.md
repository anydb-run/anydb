[![crates.io](https://img.shields.io/crates/v/byte_wild.svg)](https://crates.io/crates/byte_wild) [![docs.rs](https://img.shields.io/docsrs/byte_wild)](https://docs.rs/byte_wild) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# Byte Wildcard Matching

Matches arbitrary byte strings directly, including null bytes and invalid UTF-8, without character decoding. Suited for key filtering, host rules, and SQL `LIKE` checks. Matching spans the entire input with zero memory allocation.

- [Byte Wildcards](#byte-wildcards)
- [SQL LIKE](#sql-like)
- [Trade-offs](#trade-offs)

## Byte Wildcards

```rust
use byte_wild::glob_match;

fn main() {
  assert!(glob_match(b"user:[a-z]*", b"user:a\xff"));
}
```

`glob_match` is case-sensitive. `*` matches any length; `?` matches a single byte. `[a-z]` and `[z-a]` denote the same range; a leading `^` negates the set. A backslash escapes the next byte; an unclosed left bracket matches literally.

## SQL LIKE

```rust
use byte_wild::{Fold, LikeErr, like_match, like_match_ci, like_match_with};

fn main() {
  // % matches any number of characters; _ matches one character, not one byte.
  assert!(like_match("ab%cd", "ab--cd").unwrap());
  assert!(like_match("_", "中").unwrap());
  // Only English letters are case-folded.
  assert!(like_match_ci("local%", "LOCALHOST").unwrap());
  // ESCAPE '%' treats the following percent sign as a literal.
  assert!(like_match_with("100%%x", "100%x", Some('%'), Fold::None).unwrap());
  // A pattern must not end with an escape character.
  assert_eq!(
    like_match("abc\\", "abc"),
    Err(LikeErr::DanglingEscape)
  );
}
```

- `like_match`: case-sensitive, with backslash as the default escape character.
- `like_match_ci`: case-insensitive for English letters, with backslash as the default escape character.
- `like_match_with`: custom escape character; pass `None` to disable escaping; use `Fold::Ascii` to fold English letters.

`_` counts by Unicode code point: one Han character or one emoji occupies one `_`. Escaping is evaluated before wildcards, so `ESCAPE '%'` can match a literal percent sign. For full Unicode case folding, convert both sides to lowercase first, then use `like_match`.

## Trade-offs

`LIKE` keeps only the fallback position of the last `%`, and fallback advances only forward. With a fixed pattern, the time grows linearly with the text length, and in the worst case does not exceed the text length multiplied by the pattern length. Leading literals are compared with a single slice comparison, and consecutive case-sensitive literals after `%` are located with a single character search.

Byte wildcards likewise record only the position of the last variable-length wildcard, but backtracking may repeatedly compare the pattern suffix; long patterns and repeated inputs increase runtime.

Both are designed for short patterns and short text. When the same pattern must match repeatedly against very long text, prefer an inverted index or a precompiled regular expression.

