//! Oracle Text `CONTAINS` backed by the shared full-text kernel.
//!
//! The Oracle Text query language is translated into [`TsQuery`] operands and
//! scored against a [`TsVector`] tokenized by `mcut`/`lexf`. The score is a
//! relevance percentage in `1..=100`; a document with no match scores `0`.

use anydb_base::Datum;
use anydb_fts_core::{TsConfig, TsQuery, to_tsvector, ts_rank_cd};

use super::req;
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// Maximum nesting depth accepted from one Oracle Text query.
const MAX_DEPTH: u8 = 64;
/// Default `NEAR` distance in lexeme positions.
const NEAR_DISTANCE: u16 = 100;
/// Largest explicit `NEAR` distance accepted; it bounds the operand tree.
const MAX_NEAR_DISTANCE: u16 = 1_000;
/// Maximum number of operands accepted inside one `NEAR` clause.
const MAX_NEAR_OPERAND_CNT: usize = 8;

/// Evaluates `CONTAINS(document, query [, label])`.
pub(super) fn call<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let document = req(id, arg_li, 0)?.as_text().ok_or(Error::TypeMismatch {
    expected: "text",
    actual: "non-text",
  })?;
  let query = req(id, arg_li, 1)?.as_text().ok_or(Error::TypeMismatch {
    expected: "text",
    actual: "non-text",
  })?;
  if document.trim().is_empty() || query.trim().is_empty() {
    return Ok(Datum::Int4(0));
  }
  let parsed = QueryParser::new(query).parse()?;
  let vector = to_tsvector(document, TsConfig::Auto);
  if !parsed.matches(&vector) {
    return Ok(Datum::Int4(0));
  }
  let rank = f64::from(ts_rank_cd(&parsed, &vector));
  let score = if rank.is_finite() {
    (rank * 100.0).round().clamp(1.0, 100.0) as i32
  } else {
    1
  };
  Ok(Datum::Int4(score))
}

/// Builds a `NEAR` operand, accepting any exact gap up to the bound.
///
/// Both operands are borrowed so the caller does not clone them once for the
/// call and again once per gap. The returned tree still owns one copy per gap,
/// which is the minimum `TsQuery` can express without a distance-range variant.
fn near_pair(left: &TsQuery, right: &TsQuery, distance: u16) -> TsQuery {
  let limit = distance.max(1);
  let mut item_li = Vec::with_capacity(usize::from(limit));
  for gap in 1..=limit {
    item_li.push(left.clone().followed_by(right.clone(), gap));
  }
  if item_li.len() == 1 {
    item_li.remove(0)
  } else {
    TsQuery::Or(item_li)
  }
}

/// Builds the proximity test for one whole `NEAR` operand list.
///
/// Each pair is constrained independently, so the tree grows as
/// `O(terms^2 * distance)` instead of the exponential `distance^(terms-1)`
/// chain a left-to-right fold would clone. An unordered `NEAR` admits either
/// orientation of every pair, which is Oracle's default.
fn near_query(item_li: &[TsQuery], distance: u16, ordered: bool) -> TsQuery {
  if item_li.len() == 1 {
    return item_li[0].clone();
  }
  let mut pair_li = Vec::with_capacity(item_li.len().saturating_mul(item_li.len()));
  for (left_index, left) in item_li.iter().enumerate() {
    for right in &item_li[left_index + 1..] {
      let forward = near_pair(left, right, distance);
      // An unordered pair matches in either orientation, so the two
      // directions are alternatives rather than simultaneous requirements.
      pair_li.push(if ordered {
        forward
      } else {
        TsQuery::Or(vec![forward, near_pair(right, left, distance)])
      });
    }
  }
  TsQuery::and_li(pair_li)
}

/// Recursive-descent parser for the Oracle Text query language.
struct QueryParser<'a> {
  source: &'a str,
  pos: usize,
  depth: u8,
}

impl<'a> QueryParser<'a> {
  const fn new(source: &'a str) -> Self {
    Self {
      source,
      pos: 0,
      depth: 0,
    }
  }

  /// Parses one complete query.
  fn parse(mut self) -> Result<TsQuery> {
    let query = self.parse_or()?;
    self.skip_ws();
    if self.pos < self.source.len() {
      return Err(Error::InvalidArgument(
        "unexpected character in search query",
      ));
    }
    Ok(query)
  }

  fn parse_or(&mut self) -> Result<TsQuery> {
    self.enter()?;
    let mut item_li = vec![self.parse_and()?];
    while self.eat_word("OR") || self.eat_byte(b'|') {
      item_li.push(self.parse_and()?);
    }
    self.depth = self.depth.saturating_sub(1);
    if item_li.len() == 1 {
      Ok(item_li.remove(0))
    } else {
      Ok(TsQuery::Or(item_li))
    }
  }

  fn parse_and(&mut self) -> Result<TsQuery> {
    let mut item_li = vec![self.parse_unary()?];
    loop {
      self.skip_ws();
      if self.eat_word("AND") || self.eat_byte(b'&') {
        item_li.push(self.parse_unary()?);
        continue;
      }
      if self.at_operand_start() {
        item_li.push(self.parse_unary()?);
        continue;
      }
      break;
    }
    Ok(TsQuery::and_li(item_li))
  }

  fn parse_unary(&mut self) -> Result<TsQuery> {
    self.enter()?;
    self.skip_ws();
    let query = if self.eat_word("NOT") || self.eat_byte(b'~') {
      TsQuery::Not(Box::new(self.parse_unary()?))
    } else if self.eat_byte(b'(') {
      let inner = self.parse_or()?;
      self.expect_byte(b')')?;
      inner
    } else if self.eat_word("NEAR") {
      self.parse_near()?
    } else if self.eat_word("ABOUT") {
      self.parse_about()?
    } else if self.peek_byte() == Some(b'"') {
      self.parse_phrase()?
    } else {
      self.parse_term()?
    };
    self.depth = self.depth.saturating_sub(1);
    Ok(query)
  }

  /// Parses `NEAR((a, b) [, distance])`.
  fn parse_near(&mut self) -> Result<TsQuery> {
    self.expect_byte(b'(')?;
    let nested = self.eat_byte(b'(');
    let mut item_li = vec![self.parse_operand()?];
    loop {
      let save = self.pos;
      if !self.eat_byte(b',') {
        break;
      }
      // In the non-nested form a trailing integer is the distance; inside the
      // nested parentheses a leading digit is a normal search term.
      if !nested && self.number_ahead() {
        self.pos = save;
        break;
      }
      item_li.push(self.parse_operand()?);
      if item_li.len() > MAX_NEAR_OPERAND_CNT {
        return Err(Error::InvalidArgument("too many NEAR operands"));
      }
    }
    if nested {
      self.expect_byte(b')')?;
    }
    let distance = if self.eat_byte(b',') {
      let raw = self.read_integer()?;
      u16::try_from(raw).map_err(|_| Error::InvalidArgument("NEAR distance is too large"))?
    } else {
      NEAR_DISTANCE
    };
    if distance > MAX_NEAR_DISTANCE {
      return Err(Error::InvalidArgument("NEAR distance is too large"));
    }
    // Oracle accepts an optional third `FALSE|TRUE` direction flag. Only
    // `TRUE` requires the operands to appear in the written order.
    let mut ordered = false;
    if self.eat_byte(b',') {
      self.skip_ws();
      let flag_start = self.pos;
      while self
        .peek_byte()
        .is_some_and(|byte| byte.is_ascii_alphabetic())
      {
        self.pos += 1;
      }
      ordered = self.source[flag_start..self.pos].eq_ignore_ascii_case("TRUE");
    }
    self.expect_byte(b')')?;
    if item_li.is_empty() {
      return Err(Error::InvalidArgument("empty NEAR query"));
    }
    Ok(near_query(&item_li, distance, ordered))
  }

  /// Parses `ABOUT(text)`, treating the contents as an AND of plain terms.
  fn parse_about(&mut self) -> Result<TsQuery> {
    self.expect_byte(b'(')?;
    let start = self.pos;
    let mut depth = 1u8;
    while let Some(byte) = self.source.as_bytes().get(self.pos) {
      match byte {
        b'(' => depth = depth.saturating_add(1),
        b')' => {
          depth = depth.saturating_sub(1);
          if depth == 0 {
            break;
          }
        }
        _ => {}
      }
      self.pos += 1;
    }
    if depth != 0 {
      return Err(Error::InvalidArgument("unbalanced ABOUT query"));
    }
    let body = &self.source[start..self.pos];
    self.pos += 1;
    let mut item_li = Vec::new();
    for term in body.split_whitespace() {
      let term = term.trim_matches(|ch: char| !ch.is_alphanumeric());
      if !term.is_empty() {
        item_li.push(TsQuery::lexeme(term));
      }
    }
    Ok(TsQuery::and_li(item_li))
  }

  /// Parses one quoted phrase.
  fn parse_phrase(&mut self) -> Result<TsQuery> {
    self.expect_byte(b'"')?;
    let start = self.pos;
    while let Some(byte) = self.source.as_bytes().get(self.pos) {
      if *byte == b'"' {
        break;
      }
      self.pos += 1;
    }
    if self.peek_byte() != Some(b'"') {
      return Err(Error::InvalidArgument("unterminated search phrase"));
    }
    let body = &self.source[start..self.pos];
    self.pos += 1;
    let mut item_li = body
      .split_whitespace()
      .filter(|term| !term.is_empty())
      .map(TsQuery::lexeme);
    let Some(first) = item_li.next() else {
      return Err(Error::InvalidArgument("empty search phrase"));
    };
    Ok(item_li.fold(first, |left, right| left.followed_by(right, 1)))
  }

  /// Parses one operand of a `NEAR` clause.
  fn parse_operand(&mut self) -> Result<TsQuery> {
    self.skip_ws();
    if self.peek_byte() == Some(b'"') {
      self.parse_phrase()
    } else {
      self.parse_term()
    }
  }

  /// Parses one bare term, mapping Oracle wildcards to prefix queries.
  fn parse_term(&mut self) -> Result<TsQuery> {
    self.skip_ws();
    let start = self.pos;
    while let Some(byte) = self.source.as_bytes().get(self.pos) {
      if byte.is_ascii_alphanumeric()
        || matches!(byte, b'_' | b'-' | b'#' | b'%' | b'*' | b'\'')
        || *byte >= 0x80
      {
        self.pos += 1;
        continue;
      }
      break;
    }
    let raw = self.source[start..self.pos].trim_matches('\'');
    if raw.is_empty() {
      return Err(Error::InvalidArgument("empty search term"));
    }
    if let Some(prefix) = raw.strip_suffix('%').or_else(|| raw.strip_suffix('*')) {
      if prefix.is_empty() {
        return Err(Error::InvalidArgument("empty wildcard search term"));
      }
      Ok(TsQuery::prefix(prefix))
    } else {
      Ok(TsQuery::lexeme(raw))
    }
  }

  /// Raises the depth counter with one bound.
  fn enter(&mut self) -> Result<()> {
    self.depth = self.depth.saturating_add(1);
    if self.depth > MAX_DEPTH {
      return Err(Error::InvalidArgument("search query is too deeply nested"));
    }
    Ok(())
  }

  fn skip_ws(&mut self) {
    while let Some(byte) = self.peek_byte() {
      if !byte.is_ascii_whitespace() {
        break;
      }
      self.pos += 1;
    }
  }

  fn peek_byte(&self) -> Option<u8> {
    self.source.as_bytes().get(self.pos).copied()
  }

  fn eat_byte(&mut self, expected: u8) -> bool {
    self.skip_ws();
    if self.peek_byte() == Some(expected) {
      self.pos += 1;
      true
    } else {
      false
    }
  }

  fn expect_byte(&mut self, expected: u8) -> Result<()> {
    if self.eat_byte(expected) {
      Ok(())
    } else {
      Err(Error::InvalidArgument("malformed search query"))
    }
  }

  /// Consumes one uppercase operator word followed by a boundary.
  fn eat_word(&mut self, word: &str) -> bool {
    self.skip_ws();
    let rest = &self.source[self.pos..];
    let Some(head) = rest.get(..word.len()) else {
      return false;
    };
    if !head.eq_ignore_ascii_case(word) {
      return false;
    }
    if let Some(byte) = rest.as_bytes().get(word.len())
      && (byte.is_ascii_alphanumeric() || *byte == b'_')
    {
      return false;
    }
    self.pos += word.len();
    true
  }

  /// Whether the cursor starts a new implicit operand.
  fn at_operand_start(&mut self) -> bool {
    self.skip_ws();
    match self.peek_byte() {
      Some(b'(' | b'"' | b'~') => true,
      Some(byte) if byte.is_ascii_alphanumeric() || byte >= 0x80 => {
        !self.word_at("OR") && !self.word_at("AND")
      }
      _ => false,
    }
  }

  /// Tests one operator word without consuming it.
  fn word_at(&self, word: &str) -> bool {
    let rest = &self.source[self.pos..];
    rest
      .get(..word.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(word))
      && rest
        .as_bytes()
        .get(word.len())
        .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
  }

  /// Whether a decimal integer follows the next comma.
  fn number_ahead(&mut self) -> bool {
    self.skip_ws();
    self.peek_byte().is_some_and(|byte| byte.is_ascii_digit())
  }

  /// Reads one required decimal integer.
  fn read_integer(&mut self) -> Result<i64> {
    self.skip_ws();
    let start = self.pos;
    while self.peek_byte().is_some_and(|byte| byte.is_ascii_digit()) {
      self.pos += 1;
    }
    self.source[start..self.pos]
      .parse()
      .map_err(|_| Error::InvalidArgument("malformed search distance"))
  }
}
