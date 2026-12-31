//! Byte-oriented glob and SQL `LIKE` predicates.
#![no_std]
#![forbid(unsafe_code)]

pub mod error;

pub use error::LikeErr;

/// Matches one glob pattern against raw bytes.
///
/// `*` matches any run, `?` matches one byte, `[a-z]` matches one byte from a
/// class (`^` negates the first position), and `\` escapes the next byte.
#[inline]
pub fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
  scan(pattern, text)
}

// Keep only the last wildcard split. A mismatch may recheck a pattern suffix.
fn scan(pattern: &[u8], text: &[u8]) -> bool {
  let (mut p, mut t) = (0, 0);
  let mut retry = None;
  while let Some(&byte) = text.get(t) {
    if let Some(&token) = pattern.get(p) {
      if token == b'*' {
        p += 1;
        if p == pattern.len() {
          return true;
        }
        retry = Some((p, t));
        continue;
      }
      let (hit, next) = if token == b'?' {
        (true, p + 1)
      } else if token == b'[' {
        class_match(pattern, p, byte).unwrap_or((byte == b'[', p + 1))
      } else {
        let (literal, next) = if token == b'\\' && p + 1 < pattern.len() {
          (pattern[p + 1], p + 2)
        } else {
          (token, p + 1)
        };
        (literal == byte, next)
      };
      if hit {
        p = next;
        t += 1;
        continue;
      }
    }
    let Some((resume, split)) = retry else {
      return false;
    };
    t = split + 1;
    p = resume;
    retry = Some((p, t));
  }
  pattern[p..].iter().all(|&token| token == b'*')
}

/// Parses one bracket class starting at `open`.
///
/// Returns the match result and the index just after `]`, or `None` when the
/// class has no closing bracket and must be treated as a literal `[`.
fn class_match(pattern: &[u8], open: usize, byte: u8) -> Option<(bool, usize)> {
  let mut idx = open + 1;
  let negate = pattern.get(idx) == Some(&b'^');
  if negate {
    idx += 1;
  }
  let mut hit = false;
  let mut first = true;
  while idx < pattern.len() {
    if pattern[idx] == b']' && !first {
      return Some((hit != negate, idx + 1));
    }
    first = false;
    let (low, next) = class_byte(pattern, idx)?;
    idx = next;
    if idx < pattern.len()
      && pattern[idx] == b'-'
      && idx + 1 < pattern.len()
      && pattern[idx + 1] != b']'
    {
      let (high, after) = class_byte(pattern, idx + 1)?;
      idx = after;
      let (low, high) = if low <= high {
        (low, high)
      } else {
        (high, low)
      };
      if low <= byte && byte <= high {
        hit = true;
      }
    } else if low == byte {
      hit = true;
    }
  }
  None
}

/// Reads one literal or escaped byte of a bracket class.
fn class_byte(pattern: &[u8], idx: usize) -> Option<(u8, usize)> {
  let byte = *pattern.get(idx)?;
  if byte == b'\\' {
    let escaped = *pattern.get(idx + 1)?;
    Some((escaped, idx + 2))
  } else {
    Some((byte, idx + 1))
  }
}

/// Case folding applied when a pattern literal meets a text character.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fold {
  /// Both characters must be equal.
  None,
  /// ASCII letters compare equal ignoring case. Other characters must be equal.
  Ascii,
}

impl Fold {
  #[inline]
  fn eq(self, left: char, right: char) -> bool {
    match self {
      Self::None => left == right,
      Self::Ascii => left.eq_ignore_ascii_case(&right),
    }
  }
}

/// SQL `LIKE` with the default backslash escape, case-sensitive.
#[inline]
pub fn like_match(pattern: &str, text: &str) -> Result<bool, LikeErr> {
  like_match_with(pattern, text, Some('\\'), Fold::None)
}

/// SQL `LIKE` with the default backslash escape, folding ASCII letters.
#[inline]
pub fn like_match_ci(pattern: &str, text: &str) -> Result<bool, LikeErr> {
  like_match_with(pattern, text, Some('\\'), Fold::Ascii)
}

/// Matches `text` against a SQL `LIKE` pattern character by character.
///
/// `%` matches any run of characters, `_` matches exactly one character and
/// `escape` quotes the next pattern character (`None` disables escaping). The
/// escape test runs before the wildcard tests, so `ESCAPE '%'` keeps its literal
/// meaning. A pattern ending with the escape character is an error.
///
/// Only the last `%` keeps a retry position. Matching allocates nothing and
/// takes time linear in the text for a fixed pattern, with `text × pattern` as
/// the worst case when a long tail follows the `%`.
pub fn like_match_with(
  pattern: &str,
  text: &str,
  escape: Option<char>,
  fold: Fold,
) -> Result<bool, LikeErr> {
  // A trailing escape is rejected before any text is examined.
  if let Some(ch) = escape
    && pattern.ends_with(ch)
    && dangling_escape(pattern, ch)
  {
    return Err(LikeErr::DanglingEscape);
  }
  // The literal head is checked with one slice comparison.
  let head_len = pattern
    .as_bytes()
    .iter()
    .position(|byte| *byte == b'%' || *byte == b'_')
    .unwrap_or(pattern.len());
  let head = &pattern[..head_len];
  if escape.is_some_and(|ch| head.contains(ch)) {
    return like_scan(pattern, text, 0, 0, escape, fold);
  }
  let starts = match fold {
    Fold::None => text.starts_with(head),
    Fold::Ascii => text
      .get(..head_len)
      .is_some_and(|prefix| eq_fold(head, prefix, fold)),
  };
  if !starts {
    return Ok(false);
  }
  if head_len == pattern.len() {
    return Ok(text.len() == head_len);
  }
  like_scan(pattern, text, head_len, head_len, escape, fold)
}

/// Greedy scan from `(p, t)` with a single retry position after the last `%`.
fn like_scan(
  pattern: &str,
  text: &str,
  p: usize,
  t: usize,
  escape: Option<char>,
  fold: Fold,
) -> Result<bool, LikeErr> {
  let (mut p, mut t) = (p, t);
  let mut retry: Option<Resume<'_>> = None;
  loop {
    match next_atom(pattern, &mut p, escape)? {
      Some(Atom::Any) => {
        // Collapse consecutive `%` and keep the atom that ends the run.
        let (head_p, atom) = loop {
          let head_p = p;
          match next_atom(pattern, &mut p, escape)? {
            None => return Ok(true),
            Some(Atom::Any) => {}
            Some(atom) => break (head_p, atom),
          }
        };
        p = head_p;
        // Case-sensitive literals are located with one substring search.
        let run = plain_run(pattern, head_p, escape, fold);
        retry = Some(match run {
          Some(run) => Resume::Run {
            p: head_p + run.len(),
            run,
            split: t,
          },
          None => Resume::Atom {
            p: head_p,
            head: Head::of(atom),
            split: t,
          },
        });
        continue;
      }
      Some(Atom::One) => {
        if let Some(after) = char_end(text, t) {
          t = after;
          continue;
        }
      }
      Some(Atom::Lit(literal)) => {
        if let Some((found, after)) = char_at(text, t)
          && fold.eq(literal, found)
        {
          t = after;
          continue;
        }
      }
      None => {
        if t == text.len() {
          return Ok(true);
        }
      }
    }
    // Mismatch, or the pattern ran out while text remains: extend the last `%`.
    let Some(resume) = retry else {
      return Ok(false);
    };
    let Some(from) = char_end(text, resume.split()) else {
      return Ok(false);
    };
    match resume {
      Resume::Run { p: after, run, .. } => {
        let Some(hit) = find_run(text, from, run) else {
          return Ok(false);
        };
        t = hit + run.len();
        p = after;
        retry = Some(Resume::Run {
          p: after,
          run,
          split: hit,
        });
      }
      Resume::Atom {
        p: head_p, head, ..
      } => {
        let Some(hit) = find_head(text, from, head, fold) else {
          return Ok(false);
        };
        t = hit;
        p = head_p;
        retry = Some(Resume::Atom {
          p: head_p,
          head,
          split: hit,
        });
      }
    }
  }
}

/// Where the scan resumes after the last `%` run.
#[derive(Debug, Clone, Copy)]
enum Resume<'a> {
  /// A case-sensitive literal run follows the `%`.
  Run {
    /// Pattern offset just after the run.
    p: usize,
    /// The run as it appears in the pattern.
    run: &'a str,
    /// Text offset of the last run match.
    split: usize,
  },
  /// `_`, one literal or an escaped literal follows the `%`.
  Atom {
    /// Pattern offset of the atom.
    p: usize,
    /// The atom.
    head: Head,
    /// Text offset of the last atom match.
    split: usize,
  },
}

impl Resume<'_> {
  fn split(self) -> usize {
    match self {
      Self::Run { split, .. } | Self::Atom { split, .. } => split,
    }
  }
}

#[derive(Debug, Clone, Copy)]
enum Atom {
  Any,
  One,
  Lit(char),
}

/// The atom a `%` run must meet before the rest of the pattern continues.
#[derive(Debug, Clone, Copy)]
enum Head {
  One,
  Lit(char),
}

impl Head {
  fn of(atom: Atom) -> Self {
    match atom {
      Atom::Any | Atom::One => Self::One,
      Atom::Lit(literal) => Self::Lit(literal),
    }
  }
}

/// The plain literal run that starts the pattern at `from`, when case-sensitive.
fn plain_run(pattern: &str, from: usize, escape: Option<char>, fold: Fold) -> Option<&str> {
  if fold != Fold::None {
    return None;
  }
  let tail = pattern.get(from..)?;
  let len = tail
    .char_indices()
    .find_map(|(off, ch)| (ch == '%' || ch == '_' || escape == Some(ch)).then_some(off))
    .unwrap_or(tail.len());
  (len > 0).then(|| &tail[..len])
}

/// Whether an unquoted `escape` is the last character of `pattern`.
fn dangling_escape(pattern: &str, escape: char) -> bool {
  let mut char_li = pattern.chars();
  while let Some(ch) = char_li.next() {
    if ch == escape && char_li.next().is_none() {
      return true;
    }
  }
  false
}

/// Reads the character at byte `index` as `(character, index after it)`.
#[inline]
fn char_at(text: &str, index: usize) -> Option<(char, usize)> {
  let ch = text.get(index..)?.chars().next()?;
  Some((ch, index + ch.len_utf8()))
}

/// Byte index just after the character at `index`.
#[inline]
fn char_end(text: &str, index: usize) -> Option<usize> {
  Some(index + text.get(index..)?.chars().next()?.len_utf8())
}

/// Decodes the next pattern atom and advances `p` past it.
fn next_atom(pattern: &str, p: &mut usize, escape: Option<char>) -> Result<Option<Atom>, LikeErr> {
  let Some((ch, next)) = char_at(pattern, *p) else {
    return Ok(None);
  };
  *p = next;
  Ok(Some(if escape == Some(ch) {
    let Some((literal, after)) = char_at(pattern, next) else {
      return Err(LikeErr::DanglingEscape);
    };
    *p = after;
    Atom::Lit(literal)
  } else {
    match ch {
      '%' => Atom::Any,
      '_' => Atom::One,
      literal => Atom::Lit(literal),
    }
  }))
}

/// Byte offset where `head` next matches at or after `from`.
///
/// `Head::One` accepts any character, so it only steps over one.
fn find_head(text: &str, from: usize, head: Head, fold: Fold) -> Option<usize> {
  let Head::Lit(want) = head else {
    return Some(from);
  };
  if want.is_ascii() {
    // ASCII bytes never appear inside a multibyte sequence, so a byte scan is exact.
    let byte = want as u8;
    let hit = text
      .as_bytes()
      .get(from..)?
      .iter()
      .position(|&found| match fold {
        Fold::None => found == byte,
        Fold::Ascii => found.eq_ignore_ascii_case(&byte),
      })?;
    return Some(from + hit);
  }
  text
    .get(from..)?
    .char_indices()
    .find(|(_, found)| fold.eq(want, *found))
    .map(|(off, _)| from + off)
}

/// Byte-wise comparison under `fold`. Equal inputs share the same byte length.
fn eq_fold(left: &str, right: &str, fold: Fold) -> bool {
  left.len() == right.len()
    && left
      .bytes()
      .zip(right.bytes())
      .all(|(one, other)| match fold {
        Fold::None => one == other,
        Fold::Ascii => one.eq_ignore_ascii_case(&other),
      })
}

/// Byte offset where the literal `run` next starts at or after `from`.
///
/// Scans for the leading character and confirms with one slice comparison, so
/// the search stays cheap on short text and skips long gaps in bulk.
fn find_run(text: &str, from: usize, run: &str) -> Option<usize> {
  let first = run.chars().next()?;
  let mut off = from;
  while let Some(pos) = text.get(off..)?.find(first) {
    let hit = off + pos;
    if text.get(hit..)?.starts_with(run) {
      return Some(hit);
    }
    off = hit + first.len_utf8();
  }
  None
}
