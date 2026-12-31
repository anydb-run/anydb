//! `tsquery` text parsing, plain/phrase/web builders and SQL helpers.

use core::mem::{replace, take};

use lexf::{DEFAULT_MAX_FORM, LangHint, LexConfig, Mode, Scratch};
use mcut::{Cut, CutMode, MCUT, TokenKind};

use crate::{
  TsConfig,
  budget::{MAX_DEPTH_ERR, MAX_QUERY_DEPTH, QueryBudget, check_query_bytes},
  error::TsError,
  query::{TsQuery, WeightMask},
  term::{TermExpand, expand_query_term},
  vector::{POSITION_MAX, TsVector, parse_quoted_lexeme},
};

/// Parses a boolean/phrase `tsquery` string under `cfg`, expanding non-prefix
/// terms cleanly.
pub fn to_tsquery(input: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  check_query_bytes(input)?;
  if input.trim().is_empty() {
    return Ok(TsQuery::And(Vec::new()));
  }
  let lang = cfg.resolve_lang(input);
  let mut parser = QueryParser {
    input,
    byte_li: input.as_bytes(),
    index: 0,
    depth: 0,
    budget: QueryBudget::new(),
    cfg,
    lex_cfg: LexConfig {
      lang,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    },
    scratch: Scratch::new(),
  };
  let query = match parser.parse_or()? {
    Some(query) => query,
    None => TsQuery::And(Vec::new()),
  };
  parser.skip_space();
  if parser.index != parser.byte_li.len() {
    return Err(TsError::Syntax("trailing tsquery input"));
  }
  query.check_budget()?;
  Ok(query)
}

/// Converts plain unformatted search text into an `AND` query across segmented tokens.
pub fn plainto_tsquery(text: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  check_query_bytes(text)?;
  let lang = cfg.resolve_lang(text);
  let mut budget = QueryBudget::new();
  plain_to_query_lang(text, cfg, lang, &mut Scratch::new(), &mut budget)
}

fn plain_to_query_lang(
  text: &str,
  cfg: crate::TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
  budget: &mut QueryBudget,
) -> Result<TsQuery, TsError> {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut part_li = Vec::new();
  let mut parent_end = 0_usize;
  let mut failed: Option<TsError> = None;

  MCUT.cut_each(text, CutMode::Precise, |tok| {
    if failed.is_some() || tok.kind == TokenKind::Punct {
      return;
    }
    if tok.start < parent_end {
      return;
    }
    parent_end = tok.end;
    if let TermExpand::Query(node) = expand_query_term(tok.text, cfg, lex_cfg, false, scratch) {
      if let Err(err) = budget.charge_tree(&node) {
        failed = Some(err);
        return;
      }
      part_li.push(node);
    }
  });
  if let Some(err) = failed {
    return Err(err);
  }
  let query = TsQuery::and_li(part_li);
  query.check_budget()?;
  Ok(query)
}

/// Converts plain text into a `<->` / `<N>` phrase query preserving stop-word gaps.
pub fn phraseto_tsquery(text: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  check_query_bytes(text)?;
  let lang = cfg.resolve_lang(text);
  let mut budget = QueryBudget::new();
  phrase_to_query_lang(text, cfg, lang, &mut Scratch::new(), &mut budget)
}

fn phrase_to_query_lang(
  text: &str,
  cfg: crate::TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
  budget: &mut QueryBudget,
) -> Result<TsQuery, TsError> {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut chain: Option<TsQuery> = None;
  let mut parent_end = 0_usize;
  let mut gap = 1_u16;
  let mut failed: Option<TsError> = None;

  MCUT.cut_each(text, CutMode::Precise, |tok| {
    if failed.is_some() || tok.kind == TokenKind::Punct {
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
        if let Err(err) = budget.charge_tree(&term) {
          failed = Some(err);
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
  if let Some(err) = failed {
    return Err(err);
  }
  let query = match chain {
    Some(query) => query,
    None => TsQuery::And(Vec::new()),
  };
  query.check_budget()?;
  Ok(query)
}

/// Parses Google-style websearch query syntax (`"quoted phrases"`, `OR`, `-negation`).
pub fn websearch_to_tsquery(text: &str, cfg: crate::TsConfig) -> Result<TsQuery, TsError> {
  check_query_bytes(text)?;
  let mut or_branch_li = Vec::new();
  let mut and_item_li = Vec::new();
  let mut budget = QueryBudget::new();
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
      let phrase = phrase_to_query_lang(inner, cfg, lang, &mut scratch, &mut budget)?;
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
    let sub = plain_to_query_lang(word, cfg, lang, &mut scratch, &mut budget)?;
    let is_empty = matches!(&sub, TsQuery::And(li) if li.is_empty());
    // A negated stop word or punctuation contributes nothing; emitting
    // `!'the'` would force an unconstrained scan.
    if !is_empty {
      let node = if negated { !sub } else { sub };
      and_item_li.push(node);
    }
  }
  if !and_item_li.is_empty() {
    or_branch_li.push(TsQuery::and_li(and_item_li));
  }
  let query = if or_branch_li.is_empty() {
    TsQuery::And(Vec::new())
  } else {
    TsQuery::or_li(or_branch_li)
  };
  query.check_budget()?;
  Ok(query)
}

struct QueryParser<'a> {
  input: &'a str,
  byte_li: &'a [u8],
  index: usize,
  depth: usize,
  budget: QueryBudget,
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
      let Some(op) = self.parse_phrase_op()? else {
        break;
      };
      let right = self.parse_unary()?;
      match (op, right) {
        (PhraseOp::Exact(distance), Some(right)) => {
          let gap = pending.saturating_add(distance);
          left = match left {
            Some(left) => {
              if !matches!(left, TsQuery::Phrase(_)) {
                self.budget.charge(1)?;
              }
              Some(left.followed_by(right, gap))
            }
            None => Some(right),
          };
          pending = 0;
        }
        (PhraseOp::Exact(distance), None) => {
          // A skipped stopword keeps the distance for the next real operand.
          pending = pending.saturating_add(distance);
        }
        (PhraseOp::Range { max_dist, ordered }, Some(right)) => {
          let gap = pending.saturating_add(max_dist);
          left = match left {
            Some(left) => {
              self.budget.charge(1)?;
              Some(TsQuery::phrase_range(left, right, gap, ordered))
            }
            None => Some(right),
          };
          pending = 0;
        }
        (PhraseOp::Range { max_dist, .. }, None) => {
          // A skipped stopword expands the range budget for the next real operand.
          pending = pending.saturating_add(max_dist);
        }
      }
    }
    Ok(left)
  }

  fn parse_phrase_op(&mut self) -> Result<Option<PhraseOp>, TsError> {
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
      return Ok(Some(PhraseOp::Exact(1)));
    }
    let range_kind = if self.byte_li.get(cursor) == Some(&b'~') {
      cursor += 1;
      Some(false)
    } else if self.byte_li.get(cursor) == Some(&b'.') && self.byte_li.get(cursor + 1) == Some(&b'.')
    {
      cursor += 2;
      Some(true)
    } else {
      None
    };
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
    Ok(Some(match range_kind {
      Some(ordered) => PhraseOp::Range {
        max_dist: distance,
        ordered,
      },
      None => PhraseOp::Exact(distance),
    }))
  }

  fn parse_unary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    if self.byte_li.get(self.index) == Some(&b'!') {
      self.index += 1;
      self.depth += 1;
      if self.depth > MAX_QUERY_DEPTH {
        self.depth -= 1;
        return Err(TsError::Syntax(MAX_DEPTH_ERR));
      }
      self.budget.charge(1)?;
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
          return Err(TsError::Syntax(MAX_DEPTH_ERR));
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
        if let Some(query) = &query {
          self.budget.charge_tree(query)?;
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
    let mut chain: Option<TsQuery> = None;
    let mut term_cnt = 0_usize;
    let mut gap = 1_u16;
    let mut failed: Option<TsError> = None;
    {
      let budget = &mut self.budget;
      let scratch = &mut self.scratch;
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
            if let Err(err) = budget.charge_tree(&term) {
              failed = Some(err);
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
    }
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
    self.budget.charge_tree(&whole)?;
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

/// Parsed phrase-level proximity operator.
enum PhraseOp {
  /// Exact positional offset (`<->` or `<N>`).
  Exact(u16),
  /// Bounded range (`<..N>` ordered or `<~N>` unordered).
  Range { max_dist: u16, ordered: bool },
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
///
/// The walk uses an explicit stack, so a deep phrase or boolean chain cannot
/// overflow while weights are applied.
fn apply_weight(mut query: TsQuery, mask: WeightMask) -> TsQuery {
  let mut stack = vec![&mut query];
  while let Some(node) = stack.pop() {
    match node {
      TsQuery::Lexeme(_) | TsQuery::Prefix(_) => {
        let leaf = replace(node, TsQuery::empty_leaf());
        *node = TsQuery::Weighted {
          query: Box::new(leaf),
          weight_mask: mask,
        };
      }
      TsQuery::Weighted { weight_mask, .. } => *weight_mask = *weight_mask & mask,
      TsQuery::And(item_li) | TsQuery::Or(item_li) => stack.extend(item_li.iter_mut()),
      TsQuery::Not(inner) => stack.push(inner.as_mut()),
      TsQuery::Phrase(item_li) => stack.extend(item_li.iter_mut().map(|(item, _)| item)),
      TsQuery::PhraseRange { left, right, .. } => {
        stack.push(left.as_mut());
        stack.push(right.as_mut());
      }
    }
  }
  query
}

/// Evaluates `vector @@ query` from raw text values (parsing serialized `tsvector`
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
/// A lone quoted fragment such as `'hello world'` or mixed quoted-and-bare
/// prose such as `"'the' cats"` is ordinary text rather than a serialized
/// vector, so it is re-tokenized instead of treated as raw lexemes.
pub fn parse_or_tokenize_vector(raw: &str, cfg: crate::TsConfig) -> TsVector {
  let trimmed = raw.trim();
  if trimmed.starts_with('\'')
    && let Ok((parsed, all_quoted_or_pos)) = TsVector::parse_inner(trimmed)
    && all_quoted_or_pos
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
