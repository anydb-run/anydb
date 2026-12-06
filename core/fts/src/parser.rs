//! `tsquery` text parsing, plain/phrase/web builders and SQL helpers.

use core::mem::take;

use lexf::{DEFAULT_MAX_FORM, LangHint, LexConfig, Mode, Scratch, expand_each};
use mcut::{Cut, CutMode, MCUT, TokenKind};

use crate::{
  TsConfig,
  config::{is_cfg_stopword, normalize_lexeme_with},
  error::TsError,
  query::{TsQuery, WeightMask},
  vector::{POSITION_MAX, TsVector, parse_quoted_lexeme},
};

/// Maximum operator nesting accepted from untrusted `tsquery` text.
const MAX_QUERY_DEPTH: usize = 256;
/// Maximum AST nodes accepted from untrusted `tsquery` text.
///
/// This bounds parse, evaluation, display and drop recursion so a hostile
/// phrase chain cannot exhaust the stack.
const MAX_QUERY_NODE: usize = 2_048;
/// Error raised when the parse budget [`MAX_QUERY_NODE`] is exceeded.
const MAX_NODE_ERR: &str = "tsquery exceeds maximum node count";

/// Parses a boolean/phrase `tsquery` string under `cfg`, expanding non-prefix
/// terms cleanly.
pub fn to_tsquery(input: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  if input.trim().is_empty() {
    return Ok(TsQuery::And(Vec::new()));
  }
  let lang = cfg.resolve_lang(input);
  let mut parser = QueryParser {
    input,
    byte_li: input.as_bytes(),
    index: 0,
    depth: 0,
    node_cnt: 0,
    cfg,
    lex_cfg: LexConfig {
      lang,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    },
    scratch: Scratch::new(),
  };
  let query = parser
    .parse_or()?
    .unwrap_or_else(|| TsQuery::And(Vec::new()));
  parser.skip_space();
  if parser.index != parser.byte_li.len() {
    return Err(TsError::Syntax("trailing tsquery input"));
  }
  Ok(query)
}

/// Converts plain unformatted search text into an `AND` query across segmented tokens.
pub fn plainto_tsquery(text: &str, cfg: crate::TsConfig) -> TsQuery {
  let lang = cfg.resolve_lang(text);
  plain_to_query_lang(text, cfg, lang, &mut Scratch::new())
}

fn plain_to_query_lang(
  text: &str,
  cfg: crate::TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
) -> TsQuery {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut part_li = Vec::new();
  let mut parent_end = 0_usize;

  MCUT.cut_each(text, CutMode::Precise, |tok| {
    if tok.kind == TokenKind::Punct {
      return;
    }
    if tok.start < parent_end {
      return;
    }
    parent_end = tok.end;
    if let TermExpand::Query(node) = expand_query_term(tok.text, cfg, lex_cfg, false, scratch) {
      part_li.push(node);
    }
  });
  TsQuery::and_li(part_li)
}

/// Converts plain text into a `<->` / `<N>` phrase query preserving stop-word gaps.
pub fn phraseto_tsquery(text: &str, cfg: crate::TsConfig) -> TsQuery {
  let lang = cfg.resolve_lang(text);
  phrase_to_query_lang(text, cfg, lang, &mut Scratch::new())
}

fn phrase_to_query_lang(
  text: &str,
  cfg: crate::TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
) -> TsQuery {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut chain: Option<TsQuery> = None;
  let mut parent_end = 0_usize;
  let mut gap = 1_u16;
  let mut term_cnt = 0_usize;

  let mut overflow = false;
  MCUT.cut_each(text, CutMode::Precise, |tok| {
    if overflow || tok.kind == TokenKind::Punct {
      return;
    }
    if tok.start < parent_end {
      return;
    }
    parent_end = tok.end;
    match expand_query_term(tok.text, cfg, lex_cfg, false, scratch) {
      TermExpand::Stopword => {
        if chain.is_some() {
          gap = gap.saturating_add(1);
        }
      }
      TermExpand::Query(term) => {
        term_cnt += 1;
        if term_cnt > MAX_QUERY_NODE {
          overflow = true;
          return;
        }
        chain = match chain.take() {
          None => Some(term),
          Some(prev) => Some(prev.followed_by(term, gap)),
        };
        gap = 1;
      }
      TermExpand::Empty => {}
    }
  });
  if overflow {
    return TsQuery::And(Vec::new());
  }
  chain.unwrap_or_else(|| TsQuery::And(Vec::new()))
}

/// Parses Google-style websearch query syntax (`"quoted phrases"`, `OR`, `-negation`).
pub fn websearch_to_tsquery(text: &str, cfg: crate::TsConfig) -> TsQuery {
  let mut or_branch_li = Vec::new();
  let mut and_item_li = Vec::new();
  let raw = text.as_bytes();
  let mut idx = 0_usize;
  // Resolve language once over the whole query and reuse one scratch, so a
  // word such as German `in` is not misread as an English stop word.
  let lang = cfg.resolve_lang(text);
  let mut scratch = Scratch::new();

  while idx < raw.len() {
    while idx < raw.len() && raw[idx].is_ascii_whitespace() {
      idx += 1;
    }
    if idx >= raw.len() {
      break;
    }
    let negated = if raw[idx] == b'-' {
      idx += 1;
      true
    } else {
      false
    };
    if idx >= raw.len() {
      break;
    }
    if raw[idx] == b'"' {
      idx += 1;
      let start = idx;
      while idx < raw.len() && raw[idx] != b'"' {
        idx += 1;
      }
      let inner = &text[start..idx];
      if idx < raw.len() && raw[idx] == b'"' {
        idx += 1;
      }
      let phrase = phrase_to_query_lang(inner, cfg, lang, &mut scratch);
      let is_empty = matches!(&phrase, TsQuery::And(li) if li.is_empty());
      if !is_empty {
        and_item_li.push(if negated { !phrase } else { phrase });
      }
      continue;
    }
    let start = idx;
    while idx < raw.len() && !raw[idx].is_ascii_whitespace() {
      idx += 1;
    }
    let word = &text[start..idx];
    if !negated && word.eq_ignore_ascii_case("or") {
      if !and_item_li.is_empty() {
        or_branch_li.push(TsQuery::and_li(take(&mut and_item_li)));
      }
      continue;
    }
    // Feed multi-script chunks (e.g. CJK run in websearch query) through mcut cleanly.
    let sub = plain_to_query_lang(word, cfg, lang, &mut scratch);
    let is_empty = matches!(&sub, TsQuery::And(li) if li.is_empty());
    // A negated stop word or punctuation contributes nothing; emitting
    // `!'the'` would force a full GIN scan.
    if !is_empty {
      let node = if negated { !sub } else { sub };
      and_item_li.push(node);
    }
  }
  if !and_item_li.is_empty() {
    or_branch_li.push(TsQuery::and_li(and_item_li));
  }
  if or_branch_li.is_empty() {
    TsQuery::And(Vec::new())
  } else {
    TsQuery::or_li(or_branch_li)
  }
}

/// Outcome of expanding one query term.
enum TermExpand {
  /// The normalized surface is a stop word and contributes no operand.
  Stopword,
  /// The term yielded no normalized form.
  Empty,
  /// The expanded query operand.
  Query(TsQuery),
}

impl TermExpand {
  /// Extracts the query operand, if any.
  fn into_query(self) -> Option<TsQuery> {
    match self {
      Self::Query(query) => Some(query),
      Self::Stopword | Self::Empty => None,
    }
  }
}

fn expand_query_term(
  term: &str,
  cfg: crate::TsConfig,
  lex_cfg: LexConfig,
  prefix_only: bool,
  scratch: &mut Scratch,
) -> TermExpand {
  if prefix_only {
    if cfg == TsConfig::Simple {
      let norm = normalize_lexeme_with(term, scratch);
      return if norm.is_empty() {
        TermExpand::Empty
      } else {
        TermExpand::Query(TsQuery::Prefix(norm))
      };
    }
    let mut single: Option<TsQuery> = None;
    let mut alt_li: Option<Vec<TsQuery>> = None;
    expand_each(
      term,
      LexConfig {
        mode: Mode::Norm,
        ..lex_cfg
      },
      scratch,
      |form| {
        if form.is_empty() {
          return;
        }
        let query = TsQuery::Prefix(form.into());
        if let Some(alt_li) = &mut alt_li {
          alt_li.push(query);
        } else if let Some(prev) = single.take() {
          // Allocate the alternative list only once a second form appears.
          alt_li = Some(vec![prev, query]);
        } else {
          single = Some(query);
        }
      },
    );
    return if let Some(alt_li) = alt_li {
      TermExpand::Query(TsQuery::or_li(alt_li))
    } else if let Some(single) = single {
      TermExpand::Query(single)
    } else {
      TermExpand::Empty
    };
  }
  if cfg == TsConfig::Simple {
    let norm = normalize_lexeme_with(term, scratch);
    return if norm.is_empty() {
      TermExpand::Empty
    } else {
      TermExpand::Query(TsQuery::Lexeme(norm))
    };
  }
  let mut single: Option<TsQuery> = None;
  let mut alt_li: Option<Vec<TsQuery>> = None;
  let mut first = true;
  let mut stopword = false;
  expand_each(
    term,
    LexConfig {
      mode: Mode::NormAndStem,
      ..lex_cfg
    },
    scratch,
    |form| {
      if first {
        first = false;
        stopword = is_cfg_stopword(cfg, lex_cfg.lang, form);
      }
      if stopword {
        return;
      }
      let query = TsQuery::Lexeme(form.into());
      if let Some(alt_li) = &mut alt_li {
        alt_li.push(query);
      } else if let Some(prev) = single.take() {
        // Allocate the alternative list only once a second form appears.
        alt_li = Some(vec![prev, query]);
      } else {
        single = Some(query);
      }
    },
  );
  if stopword {
    TermExpand::Stopword
  } else if let Some(alt_li) = alt_li {
    TermExpand::Query(TsQuery::or_li(alt_li))
  } else if let Some(single) = single {
    TermExpand::Query(single)
  } else {
    TermExpand::Empty
  }
}

struct QueryParser<'a> {
  input: &'a str,
  byte_li: &'a [u8],
  index: usize,
  depth: usize,
  node_cnt: usize,
  cfg: crate::TsConfig,
  lex_cfg: LexConfig,
  scratch: Scratch,
}

impl QueryParser<'_> {
  fn skip_space(&mut self) {
    while self
      .byte_li
      .get(self.index)
      .is_some_and(u8::is_ascii_whitespace)
    {
      self.index += 1;
    }
  }

  /// Charges `count` AST nodes against the global parse budget.
  fn bump(&mut self, count: usize) -> Result<(), TsError> {
    self.node_cnt = self.node_cnt.saturating_add(count);
    if self.node_cnt > MAX_QUERY_NODE {
      return Err(TsError::Syntax(MAX_NODE_ERR));
    }
    Ok(())
  }

  fn parse_or(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut single = self.parse_and()?;
    let mut item_li: Option<Vec<TsQuery>> = None;
    loop {
      self.skip_space();
      if self.byte_li.get(self.index) != Some(&b'|') {
        break;
      }
      self.index += 1;
      let Some(next) = self.parse_and()? else {
        continue;
      };
      // Adopt the first surviving operand without allocating a list.
      if single.is_none() && item_li.is_none() {
        single = Some(next);
        continue;
      }
      // Allocate the operand list only once a second operand exists.
      let item_li = item_li.get_or_insert_with(|| single.take().into_iter().collect());
      item_li.push(next);
    }
    match item_li {
      Some(item_li) => Ok(Some(TsQuery::or_li(item_li))),
      None => Ok(single),
    }
  }

  fn parse_and(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut single = self.parse_phrase()?;
    let mut item_li: Option<Vec<TsQuery>> = None;
    loop {
      self.skip_space();
      // Only an explicit `&` continues an AND; a bare operand is a syntax
      // error in PostgreSQL `tsquery`.
      match self.byte_li.get(self.index) {
        Some(b'&') => self.index += 1,
        _ => break,
      }
      let Some(next) = self.parse_phrase()? else {
        continue;
      };
      // Adopt the first surviving operand without allocating a list.
      if single.is_none() && item_li.is_none() {
        single = Some(next);
        continue;
      }
      // Allocate the operand list only once a second operand exists.
      let item_li = item_li.get_or_insert_with(|| single.take().into_iter().collect());
      item_li.push(next);
    }
    match item_li {
      Some(item_li) => Ok(Some(TsQuery::and_li(item_li))),
      None => Ok(single),
    }
  }

  fn parse_phrase(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut left = self.parse_unary()?;
    let mut pending = 0_u16;
    loop {
      self.skip_space();
      let Some(distance) = self.parse_phrase_op()? else {
        break;
      };
      let right = self.parse_unary()?;
      match right {
        Some(right) => {
          if left.is_some() {
            self.bump(1)?;
          }
          let gap = pending.saturating_add(distance);
          left = match left {
            Some(left) => Some(left.followed_by(right, gap)),
            None => Some(right),
          };
          pending = 0;
        }
        // A skipped stopword keeps the distance for the next real operand.
        None => pending = pending.saturating_add(distance),
      }
    }
    Ok(left)
  }

  fn parse_phrase_op(&mut self) -> Result<Option<u16>, TsError> {
    if self.byte_li.get(self.index) != Some(&b'<') {
      return Ok(None);
    }
    let mut cursor = self.index + 1;
    if self.byte_li.get(cursor) == Some(&b'-') {
      cursor += 1;
      if self.byte_li.get(cursor) != Some(&b'>') {
        return Err(TsError::Syntax("malformed <-> operator"));
      }
      self.index = cursor + 1;
      return Ok(Some(1));
    }
    let start = cursor;
    while self.byte_li.get(cursor).is_some_and(u8::is_ascii_digit) {
      cursor += 1;
    }
    if start == cursor || self.byte_li.get(cursor) != Some(&b'>') {
      return Err(TsError::Syntax("malformed phrase distance"));
    }
    let distance: u16 = self.input[start..cursor]
      .parse()
      .map_err(|_| TsError::Syntax("phrase distance out of range"))?;
    if distance > POSITION_MAX {
      return Err(TsError::Syntax("phrase distance out of range"));
    }
    self.index = cursor + 1;
    Ok(Some(distance))
  }

  fn parse_unary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    if self.byte_li.get(self.index) == Some(&b'!') {
      self.index += 1;
      self.depth += 1;
      if self.depth > MAX_QUERY_DEPTH {
        self.depth -= 1;
        return Err(TsError::Syntax("tsquery nesting too deep"));
      }
      self.bump(1)?;
      let inner = self.parse_unary();
      self.depth -= 1;
      return Ok(inner?.map(|inner| TsQuery::Not(Box::new(inner))));
    }
    self.parse_primary()
  }

  fn parse_primary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    match self.byte_li.get(self.index) {
      Some(b'(') => {
        self.index += 1;
        self.depth += 1;
        if self.depth > MAX_QUERY_DEPTH {
          self.depth -= 1;
          return Err(TsError::Syntax("tsquery nesting too deep"));
        }
        let query = self.parse_or();
        self.depth -= 1;
        let query = query?;
        self.skip_space();
        if self.byte_li.get(self.index) != Some(&b')') {
          return Err(TsError::Syntax("missing closing parenthesis"));
        }
        self.index += 1;
        // A parenthesized group may carry weights, as `Display` emits.
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
        if is_prefix {
          return Err(TsError::Syntax("prefix modifier needs a lexeme"));
        }
        Ok(wrap_weight_mask(query, weight_mask))
      }
      Some(b'\'') => {
        let (text, next) =
          parse_quoted_lexeme(self.input, self.index, "unterminated quoted lexeme")?;
        self.index = next;
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
        let query = expand_query_term(&text, self.cfg, self.lex_cfg, is_prefix, &mut self.scratch)
          .into_query();
        if query.is_some() {
          self.bump(1)?;
        }
        Ok(wrap_weight_mask(query, weight_mask))
      }
      Some(byte) if is_bare_query_byte(*byte) => {
        let start = self.index;
        while self
          .byte_li
          .get(self.index)
          .is_some_and(|byte| is_bare_query_byte(*byte))
        {
          self.index += 1;
        }
        let text = &self.input[start..self.index];
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
        let query = self.expand_bare_query(text, is_prefix)?;
        Ok(wrap_weight_mask(query, weight_mask))
      }
      _ => Err(TsError::Syntax("expected a tsquery operand")),
    }
  }

  /// Segments one bare operand with `mcut::CutMode::Precise` and chains the
  /// resulting multi-word CJK or punctuation-compound tokens as adjacent phrases.
  fn expand_bare_query(
    &mut self,
    text: &str,
    prefix_only: bool,
  ) -> Result<Option<TsQuery>, TsError> {
    let cfg = self.cfg;
    let lex_cfg = self.lex_cfg;
    let mut node_cnt = self.node_cnt;
    let scratch = &mut self.scratch;
    let mut chain: Option<TsQuery> = None;
    let mut term_cnt = 0_usize;
    let mut gap = 1_u16;
    let mut failed: Option<TsError> = None;
    MCUT.cut_each(text, CutMode::Precise, |tok| {
      if failed.is_some() || tok.kind == TokenKind::Punct {
        return;
      }
      match expand_query_term(tok.text, cfg, lex_cfg, prefix_only, scratch) {
        TermExpand::Stopword => {
          if chain.is_some() {
            gap = gap.saturating_add(1);
          }
        }
        TermExpand::Empty => {}
        TermExpand::Query(term) => {
          node_cnt = node_cnt.saturating_add(1);
          if node_cnt > MAX_QUERY_NODE {
            failed = Some(TsError::Syntax(MAX_NODE_ERR));
            return;
          }
          term_cnt += 1;
          chain = Some(match chain.take() {
            Some(prev) => prev.followed_by(term, gap),
            None => term,
          });
          gap = 1;
        }
      }
    });
    self.node_cnt = node_cnt;
    if let Some(err) = failed {
      return Err(err);
    }
    let Some(chain) = chain else {
      return Ok(None);
    };
    if term_cnt == 1 {
      return Ok(Some(chain));
    }
    // Dictionary segmentation can split kana or other single-script runs that
    // `lexf` folds as one word; keep the unsplit operand as an alternative so
    // whole-word normalization still matches.
    let whole =
      expand_query_term(text, self.cfg, self.lex_cfg, prefix_only, &mut self.scratch).into_query();
    let Some(whole) = whole else {
      return Ok(Some(chain));
    };
    self.bump(1)?;
    Ok(Some(TsQuery::or_li(vec![chain, whole])))
  }

  fn parse_term_modifier(&mut self) -> Result<(bool, WeightMask), TsError> {
    if self.byte_li.get(self.index) != Some(&b':') {
      return Ok((false, WeightMask::NONE));
    }
    self.index += 1;
    let mut prefix = false;
    let mut weight_mask = WeightMask::NONE;
    let mut saw_modifier = false;
    while let Some(&byte) = self.byte_li.get(self.index) {
      if byte == b'*' {
        prefix = true;
        saw_modifier = true;
        self.index += 1;
      } else if matches!(byte.to_ascii_uppercase(), b'A'..=b'D') {
        weight_mask = weight_mask | WeightMask::from_weight(byte);
        saw_modifier = true;
        self.index += 1;
      } else {
        break;
      }
    }
    if !saw_modifier {
      return Err(TsError::Syntax("empty tsquery modifier"));
    }
    match self.byte_li.get(self.index).copied() {
      None => {}
      Some(byte) if byte.is_ascii_whitespace() || matches!(byte, b'&' | b'|' | b')' | b'<') => {}
      Some(_) => return Err(TsError::Syntax("invalid tsquery modifier")),
    }
    Ok((prefix, weight_mask))
  }
}

#[inline]
const fn is_bare_query_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b',' | b'\'' | 0x80..=0xFF)
}

/// Wraps `query` with a weight mask, pushing it down to the leaves.
fn wrap_weight_mask(query: Option<TsQuery>, weight_mask: WeightMask) -> Option<TsQuery> {
  if weight_mask.is_empty() {
    return query;
  }
  query.map(|query| apply_weight(query, weight_mask))
}

/// Pushes a weight mask down to the leaves so the text form round-trips
/// through the PostgreSQL parser: `'cutting':A | 'cut':A` rather than
/// `('cutting' | 'cut'):A`. Phrase operands carry the mask on both leaves.
fn apply_weight(query: TsQuery, mask: WeightMask) -> TsQuery {
  match query {
    TsQuery::Lexeme(text) => TsQuery::Weighted {
      query: Box::new(TsQuery::Lexeme(text)),
      weight_mask: mask,
    },
    TsQuery::Prefix(text) => TsQuery::Weighted {
      query: Box::new(TsQuery::Prefix(text)),
      weight_mask: mask,
    },
    TsQuery::Weighted { query, weight_mask } => TsQuery::Weighted {
      query,
      weight_mask: weight_mask & mask,
    },
    TsQuery::And(item_li) => TsQuery::And(
      item_li
        .into_iter()
        .map(|item| apply_weight(item, mask))
        .collect(),
    ),
    TsQuery::Or(item_li) => TsQuery::Or(
      item_li
        .into_iter()
        .map(|item| apply_weight(item, mask))
        .collect(),
    ),
    TsQuery::Not(inner) => TsQuery::Not(Box::new(apply_weight(*inner, mask))),
    TsQuery::Phrase {
      left,
      right,
      distance,
    } => TsQuery::Phrase {
      left: Box::new(apply_weight(*left, mask)),
      right: Box::new(apply_weight(*right, mask)),
      distance,
    },
  }
}

/// Evaluates `vector @@ query` from raw SQL text values (parsing serialized `tsvector`
/// when formatted with `'lex':pos`, otherwise normalizing raw text under [`crate::TsConfig::Auto`]).
pub fn eval_tsvector_match(left: &str, right: &str) -> Result<bool, TsError> {
  if right.trim().is_empty() {
    return Ok(false);
  }
  let vector = parse_or_tokenize_vector(left, TsConfig::Auto);
  let query = parse_or_build_query(right, TsConfig::Auto)?;
  Ok(query.matches(&vector))
}

/// Parses a serialized `tsvector` string when it clearly is one, or tokenizes
/// plain text otherwise.
///
/// A lone quoted fragment such as `'hello world'` is ordinary prose, not a
/// serialized vector, so it is re-tokenized instead of being treated as one
/// space-containing lexeme.
pub fn parse_or_tokenize_vector(raw: &str, cfg: crate::TsConfig) -> TsVector {
  let trimmed = raw.trim();
  if trimmed.starts_with('\'')
    && let Ok(parsed) = TsVector::parse(trimmed)
    && (parsed.lexeme_li().len() > 1
      || parsed
        .lexeme_li()
        .iter()
        .any(|lexeme| lexeme.position_cnt() > 0))
  {
    return parsed;
  }
  TsVector::from_text(raw, cfg)
}

/// Parses a `tsquery` string using `cfg`, including quoted operands.
///
/// The configured language folding always applies; a quoted first operand no
/// longer downgrades parsing to [`crate::TsConfig::Simple`].
pub fn parse_or_build_query(raw: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  to_tsquery(raw.trim(), cfg)
}
