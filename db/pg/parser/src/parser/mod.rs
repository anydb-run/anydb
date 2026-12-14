//! Recursive-descent SELECT parser with a Pratt expression core.

use core::{mem, ptr::addr_of};

use anydb_base::SqlType;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use crate::{
  AstArena, Expr, ExprAstId, Ident, Literal, Node, NodeId, NodeList, Parsed, TypeName,
  error::{Error, Result},
  keyword::{KeywordInfo, word},
  lexer::Lexer,
  span::Span,
  token::{Tag, Token, TokenKind},
};

mod ddl;
mod dml;
mod expr;
mod select;
mod stmt;
mod util;

/// Default maximum recursive descent depth accepted before rejecting the
/// statement.
///
/// A parenthesized sub-select costs about 8.7 KiB of debug-profile stack per
/// level across the parser frames, so the limit keeps the worst-case descent
/// far inside the 8 MiB stack of one worker core instead of overflowing it.
pub const DEFAULT_MAX_DEPTH: u16 = 192;

/// Per-session parser options frozen for the PostgreSQL front end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOpt {
  /// Maximum recursive descent depth; zero restores [`DEFAULT_MAX_DEPTH`].
  pub max_depth: u16,
}

impl ParseOpt {
  /// Normalizes a zero depth to [`DEFAULT_MAX_DEPTH`].
  #[inline]
  pub const fn normalized(self) -> Self {
    Self {
      max_depth: if self.max_depth == 0 {
        DEFAULT_MAX_DEPTH
      } else {
        self.max_depth
      },
    }
  }
}

impl Default for ParseOpt {
  #[inline]
  fn default() -> Self {
    Self {
      max_depth: DEFAULT_MAX_DEPTH,
    }
  }
}

/// Stack bytes one parse may consume below its entry frame.
///
/// The depth count alone cannot bound the stack: a nested call costs several
/// times the frames of a parenthesized sub-select, so the parser also checks
/// how far its stack pointer has moved and rejects the statement before the
/// 8 MiB worker-core stack is exhausted. The 2 MiB budget leaves room for the
/// larger debug-build frames used by recursive-descent tests.
const MAX_PARSE_STACK: usize = 2 * 1024 * 1024;

/// `OR` precedence.
const BP_OR: u8 = 1;
/// `AND` precedence.
const BP_AND: u8 = 2;
/// Prefix `NOT` precedence.
const BP_NOT: u8 = 3;
/// `IS` precedence.
const BP_IS: u8 = 4;
/// Comparison precedence.
const BP_COMPARE: u8 = 5;
/// `BETWEEN`, `IN`, `LIKE` precedence.
const BP_BETWEEN: u8 = 6;
/// `ESCAPE` precedence.
const BP_ESCAPE: u8 = 7;
/// Generic operator precedence.
const BP_OP: u8 = 10;
/// `+` and `-` precedence.
const BP_ADD: u8 = 11;
/// `*`, `/` and `%` precedence.
const BP_MUL: u8 = 12;
/// `^` precedence.
const BP_POW: u8 = 13;
/// `AT TIME ZONE` precedence.
const BP_AT: u8 = 14;
/// `COLLATE` precedence.
const BP_COLLATE: u8 = 15;
/// Prefix `+`, `-` and `~` precedence.
const BP_UNARY: u8 = 16;
/// Subscript precedence.
const BP_SUBSCRIPT: u8 = 17;
/// `::` precedence.
const BP_CAST: u8 = 18;
/// Field-selection precedence.
const BP_FIELD: u8 = 19;

/// Parses one or more `;`-separated SQL statements with default options.
pub fn parse(src: &str) -> Result<Parsed<'_>> {
  parse_with(src, ParseOpt::default())
}

/// Parses one or more `;`-separated SQL statements under `opt`.
pub fn parse_with(src: &str, opt: ParseOpt) -> Result<Parsed<'_>> {
  if src.len() > u32::MAX as usize {
    return Err(Error::too_large(src));
  }
  let mut parser = Parser::new(src, opt)?;
  let mut stmt_li = Vec::new();
  while parser.cur.tag() != Tag::Eof {
    if parser.eat_tag(Tag::Semicolon)? {
      continue;
    }
    stmt_li.push(parser.parse_stmt()?);
    if parser.arena.over_budget() {
      return Err(Error::budget(src, parser.cur.span.start() as usize));
    }
    if parser.cur.tag() != Tag::Eof && !parser.eat_tag(Tag::Semicolon)? {
      return Err(parser.unexpected());
    }
  }
  Ok(Parsed {
    arena: parser.arena,
    stmt_li,
  })
}

/// Parses a single expression and returns its arena with default options.
pub fn parse_expression(src: &str) -> Result<(AstArena<'_>, ExprAstId)> {
  parse_expression_with(src, ParseOpt::default())
}

/// Parses a single expression and returns its arena under `opt`.
pub fn parse_expression_with(src: &str, opt: ParseOpt) -> Result<(AstArena<'_>, ExprAstId)> {
  if src.len() > u32::MAX as usize {
    return Err(Error::too_large(src));
  }
  let mut parser = Parser::new(src, opt)?;
  let expr = parser.parse_expr()?;
  if parser.arena.over_budget() {
    return Err(Error::budget(src, parser.cur.span.start() as usize));
  }
  if parser.cur.tag() != Tag::Eof {
    return Err(parser.unexpected());
  }
  Ok((parser.arena, expr))
}

/// Parser state: current token, one-token lookahead and the node arena.
pub(crate) struct Parser<'a> {
  /// Original SQL text.
  pub(crate) src: &'a str,
  /// Flat AST pool.
  pub(crate) arena: AstArena<'a>,
  lexer: Lexer<'a>,
  cur: Token<'a>,
  look: Option<Token<'a>>,
  depth: u16,
  max_depth: u16,
  last_end: u32,
  /// Approximate address of the caller's stack frame at parser entry.
  stack_base: usize,
}

impl<'a> Parser<'a> {
  /// Creates a parser positioned on the first token.
  fn new(src: &'a str, opt: ParseOpt) -> Result<Self> {
    let mut lexer = Lexer::new(src);
    let cur = lexer.next_token()?;
    let anchor = 0u8;
    let stack_base = addr_of!(anchor) as usize;
    Ok(Self {
      src,
      arena: AstArena::new(),
      lexer,
      cur,
      look: None,
      depth: 0,
      max_depth: opt.normalized().max_depth,
      last_end: 0,
      stack_base,
    })
  }

  /// Consumes the current token and returns it.
  pub(crate) fn bump(&mut self) -> Result<Token<'a>> {
    self.last_end = self.cur.span.end();
    let next = match self.look.take() {
      Some(token) => token,
      None => self.lexer.next_token()?,
    };
    Ok(mem::replace(&mut self.cur, next))
  }

  /// Returns the token after the current one without cloning it.
  pub(crate) fn peek(&mut self) -> Result<&Token<'a>> {
    if self.look.is_none() {
      self.look = Some(self.lexer.next_token()?);
    }
    match &self.look {
      Some(token) => Ok(token),
      None => Err(self.unexpected()),
    }
  }

  /// Tag of the current token.
  #[inline]
  pub(crate) const fn tag(&self) -> Tag {
    self.cur.tag()
  }

  /// Whether the current token is the keyword `text`.
  pub(crate) fn is_kw(&self, text: &str) -> bool {
    matches!(&self.cur.kind, TokenKind::Keyword { text: cur, .. } if *cur == text)
  }

  /// Whether the current token is the identifier `text` (soft keyword).
  pub(crate) fn is_soft_kw(&self, text: &str) -> bool {
    matches!(&self.cur.kind, TokenKind::Ident { name, quoted: false } if name.as_str() == text)
  }

  /// Whether the next token is the keyword `text`.
  pub(crate) fn peek_is_kw(&mut self, text: &str) -> Result<bool> {
    let token = self.peek()?;
    Ok(matches!(&token.kind, TokenKind::Keyword { text: cur, .. } if *cur == text))
  }

  /// Whether the next token tag is `tag`.
  pub(crate) fn peek_is(&mut self, tag: Tag) -> Result<bool> {
    Ok(self.peek()?.tag() == tag)
  }

  /// Consumes the current token when its tag matches.
  pub(crate) fn eat_tag(&mut self, tag: Tag) -> Result<bool> {
    if self.cur.tag() == tag {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  /// Consumes the current token when it is the keyword `text`.
  pub(crate) fn eat_kw(&mut self, text: &str) -> Result<bool> {
    if self.is_kw(text) {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  /// Requires the current token to be the keyword `text`.
  pub(crate) fn expect_kw(&mut self, text: &str) -> Result<()> {
    if self.eat_kw(text)? {
      Ok(())
    } else {
      Err(self.unexpected())
    }
  }

  /// Requires the current token to have `tag`.
  pub(crate) fn expect_tag(&mut self, tag: Tag) -> Result<()> {
    if self.eat_tag(tag)? {
      Ok(())
    } else {
      Err(self.unexpected())
    }
  }

  /// `syntax error at or near` for the current token.
  pub(crate) fn unexpected(&self) -> Error {
    Error::syntax(self.src, self.cur.span, self.cur.near(self.src))
  }

  /// Span from `start` through the last consumed token.
  #[inline]
  pub(crate) const fn span_from(&self, start: u32) -> Span {
    Span(start, self.last_end)
  }

  /// Runs `f` under the nesting-depth and stack-budget limits.
  pub(crate) fn guard<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.check_stack()?;
    self.depth += 1;
    if self.depth > self.max_depth {
      self.depth -= 1;
      return Err(Error::depth(self.src, self.cur.span.start() as usize));
    }
    let out = f(self);
    self.depth -= 1;
    out
  }

  /// Rejects recursion that would exhaust the reserved parser stack budget.
  #[inline]
  fn check_stack(&self) -> Result<()> {
    let anchor = 0u8;
    let here = addr_of!(anchor) as usize;
    if self.stack_base.abs_diff(here) > MAX_PARSE_STACK {
      return Err(Error::depth(self.src, self.cur.span.start() as usize));
    }
    Ok(())
  }

  /// Parses a column-like identifier, accepting unreserved and column keywords.
  pub(crate) fn parse_ident(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(KeywordInfo::is_col_id)
  }

  /// Parses a label after `AS`, accepting any keyword.
  pub(crate) fn parse_col_label(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(|_| true)
  }

  /// Parses an identifier or keyword accepted by `allow`.
  pub(crate) fn parse_ident_where(
    &mut self,
    allow: impl Fn(KeywordInfo) -> bool,
  ) -> Result<Ident<'a>> {
    match &self.cur.kind {
      TokenKind::Ident { name, quoted } => {
        let ident = Ident {
          name: name.clone(),
          quoted: *quoted,
          span: self.cur.span,
        };
        self.bump()?;
        self.eat_uescape()?;
        Ok(ident)
      }
      TokenKind::NamedParam(name) => {
        let ident = Ident {
          name: name.clone(),
          quoted: false,
          span: self.cur.span,
        };
        self.bump()?;
        Ok(ident)
      }
      TokenKind::Keyword { text, info } if allow(*info) => {
        let ident = Ident {
          name: LocalHipStr::borrowed(text),
          quoted: false,
          span: self.cur.span,
        };
        self.bump()?;
        Ok(ident)
      }
      _ => Err(self.unexpected()),
    }
  }

  /// Parses a bare label when one is allowed, without consuming clause words.
  pub(crate) fn parse_bare_label(&mut self) -> Result<Option<Ident<'a>>> {
    match &self.cur.kind {
      TokenKind::Ident { name, quoted } => {
        if !quoted && name.as_str() == word::QUALIFY {
          return Ok(None);
        }
        let ident = Ident {
          name: name.clone(),
          quoted: *quoted,
          span: self.cur.span,
        };
        self.bump()?;
        Ok(Some(ident))
      }
      TokenKind::Keyword { text, info } if info.bare_label => {
        let ident = Ident {
          name: LocalHipStr::borrowed(text),
          quoted: false,
          span: self.cur.span,
        };
        self.bump()?;
        Ok(Some(ident))
      }
      _ => Ok(None),
    }
  }

  /// Parses a dotted name into ident nodes.
  pub(crate) fn parse_name(&mut self) -> Result<NodeList> {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident()?;
    part_li.push(self.arena.push_ident(first));
    while self.eat_tag(Tag::Dot)? {
      let part = self.parse_ident()?;
      part_li.push(self.arena.push_ident(part));
    }
    Ok(self.arena.push_list(part_li))
  }

  /// Consumes an optional `UESCAPE 'c'` clause after a Unicode identifier.
  fn eat_uescape(&mut self) -> Result<()> {
    if self.is_kw(word::UESCAPE) {
      self.bump()?;
      if matches!(self.tag(), Tag::String) {
        self.bump()?;
      }
    }
    Ok(())
  }

  /// Parses a literal node from the current token.
  pub(crate) fn parse_literal(&mut self) -> Result<ExprAstId> {
    let span = self.cur.span;
    let lit = match &self.cur.kind {
      TokenKind::Number { text, kind } => Literal::Number { text, kind: *kind },
      TokenKind::String { value, kind } => {
        let value = value.clone();
        let kind = *kind;
        self.bump()?;
        self.eat_uescape()?;
        return Ok(self.arena.push_expr(Expr::Literal {
          lit: Literal::String { value, kind },
          span,
        }));
      }
      TokenKind::Keyword {
        text: word::TRUE, ..
      } => Literal::Bool(true),
      TokenKind::Keyword {
        text: word::FALSE, ..
      } => Literal::Bool(false),
      TokenKind::Keyword {
        text: word::NULL, ..
      } => Literal::Null,
      _ => return Err(self.unexpected()),
    };
    self.bump()?;
    Ok(self.arena.push_expr(Expr::Literal { lit, span }))
  }

  /// Creates a type node and resolves its built-in name.
  pub(crate) fn push_type(
    &mut self,
    name: NodeList,
    typmod_li: NodeList,
    array_dim: u16,
    span: Span,
  ) -> NodeId {
    let part_li = self.arena.list_slice(name);
    let builtin = if let [id] = part_li {
      match self.arena.node(*id) {
        Node::Ident(ident) => resolve_type(ident.as_str()),
        _ => None,
      }
    } else {
      let mut joined = String::new();
      let mut all_ident = true;
      for (idx, id) in part_li.iter().enumerate() {
        let Node::Ident(ident) = self.arena.node(*id) else {
          all_ident = false;
          break;
        };
        if idx > 0 {
          joined.push(' ');
        }
        joined.push_str(ident.as_str());
      }
      all_ident.then(|| resolve_type(&joined)).flatten()
    };
    self.arena.push(Node::Type(TypeName {
      name,
      typmod_li,
      array_dim,
      builtin,
      span,
    }))
  }

  /// Parses a type name such as `u64`, `varchar(10)` or `text[]`.
  pub(crate) fn parse_type_name(&mut self) -> Result<NodeId> {
    self.guard(|parser| parser.parse_type_name_inner())
  }

  /// Parses a type name below the nesting-depth guard.
  fn parse_type_name_inner(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident_where(KeywordInfo::is_type_func_name)?;
    let interval = first.as_str() == "interval";
    part_li.push(self.arena.push_ident(first));
    while self.eat_tag(Tag::Dot)? {
      let part = self.parse_ident_where(KeywordInfo::is_type_func_name)?;
      part_li.push(self.arena.push_ident(part));
    }
    self.extend_type_word(&mut part_li, interval)?;
    if self.tag() == Tag::Percent && self.peek_is_kw(word::TYPE)? {
      self.bump()?;
      self.bump()?;
    }
    let mut typmod_li = NodeList::EMPTY;
    if self.eat_tag(Tag::LParen)? {
      let mut mod_li: SmallVec<[NodeId; 2]> = SmallVec::new();
      loop {
        mod_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
      typmod_li = self.arena.push_list(mod_li);
    }
    self.extend_type_word(&mut part_li, interval)?;
    let mut array_dim = 0u16;
    // SQL-standard `type ARRAY[dim]` form.
    if self.eat_kw(word::ARRAY)? {
      array_dim = 1;
      if self.eat_tag(Tag::LBracket)? {
        if matches!(self.tag(), Tag::Number) {
          self.bump()?;
        }
        self.expect_tag(Tag::RBracket)?;
      }
    }
    while self.eat_tag(Tag::LBracket)? {
      if matches!(self.tag(), Tag::Number) {
        self.bump()?;
      }
      self.expect_tag(Tag::RBracket)?;
      array_dim = array_dim.saturating_add(1);
    }
    let name = self.arena.push_list(part_li);
    Ok(self.push_type(name, typmod_li, array_dim, self.span_from(start)))
  }

  /// Consumes multi-word type continuations such as `with time zone`.
  fn extend_type_word(
    &mut self,
    part_li: &mut SmallVec<[NodeId; 4]>,
    interval: bool,
  ) -> Result<()> {
    loop {
      let text = match &self.cur.kind {
        TokenKind::Keyword { text, .. } => LocalHipStr::borrowed(text),
        TokenKind::Ident {
          name,
          quoted: false,
        } => name.clone(),
        _ => return Ok(()),
      };
      let text = text.as_str();
      let next_time = matches!(text, "with" | "without") && self.peek_is_kw(word::TIME)?;
      let next_zone = text == "time" && self.peek_is_kw(word::ZONE)?;
      let consume = matches!(text, "precision" | "varying" | "national" | "character")
        || next_time
        || next_zone
        || text == "zone"
        || (interval
          && matches!(
            text,
            "year" | "month" | "day" | "hour" | "minute" | "second" | "to"
          ));
      if !consume {
        return Ok(());
      }
      let ident = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(ident));
    }
  }

  /// Parser state used to rewind a tolerant statement parse.
  pub(crate) fn snapshot(&self) -> Snapshot {
    let (named_param_ok, bracket_depth) = self.lexer.state();
    Snapshot {
      start: self.cur.span.start(),
      last_end: self.last_end,
      depth: self.depth,
      mark: self.arena.mark(),
      named_param_ok,
      bracket_depth,
    }
  }

  /// Rewinds to `snapshot`, discarding speculative nodes and lexer context.
  pub(crate) fn restore(&mut self, snapshot: Snapshot) -> Result<()> {
    self.arena.truncate_to(snapshot.mark);
    self.lexer = Lexer::at(self.src, snapshot.start as usize);
    self.cur = self.lexer.next_token()?;
    self
      .lexer
      .restore_state(snapshot.named_param_ok, snapshot.bracket_depth);
    self.look = None;
    self.last_end = snapshot.last_end;
    self.depth = snapshot.depth;
    Ok(())
  }

  /// Whether the current token starts a query expression.
  pub(crate) fn starts_query(&self) -> bool {
    self.is_kw(word::SELECT)
      || self.is_kw(word::WITH)
      || self.is_kw(word::VALUES)
      || self.is_kw(word::TABLE)
  }

  /// Returns the grammar info of the current keyword, if any.
  #[inline]
  pub(crate) fn keyword_info(&self) -> Option<KeywordInfo> {
    match self.cur.kind {
      TokenKind::Keyword { info, .. } => Some(info),
      _ => None,
    }
  }
}

/// Saved parser position for a tolerant rewind.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Snapshot {
  start: u32,
  last_end: u32,
  depth: u16,
  mark: (usize, usize),
  named_param_ok: bool,
  bracket_depth: u32,
}

impl<'a> Parser<'a> {
  /// Parses an identifier accepting every keyword.
  pub(crate) fn parse_ident_any(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(|_| true)
  }

  /// Parses a dotted name accepting every keyword.
  pub(crate) fn parse_name_any(&mut self) -> Result<NodeList> {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident_any()?;
    part_li.push(self.arena.push_ident(first));
    while self.eat_tag(Tag::Dot)? {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    Ok(self.arena.push_list(part_li))
  }

  /// Parses a dotted name and wraps it in a [`Node::Name`].
  pub(crate) fn parse_name_node(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let part_li = self.parse_name()?;
    Ok(self.arena.push(Node::Name {
      part_li,
      span: self.span_from(start),
    }))
  }

  /// Consumes the current token when it is an unquoted word equal to `text`.
  pub(crate) fn eat_word(&mut self, text: &str) -> Result<bool> {
    let matches_word = match &self.cur.kind {
      TokenKind::Keyword { text: cur, .. } => *cur == text,
      TokenKind::Ident { name, quoted } => !*quoted && name.as_str() == text,
      _ => false,
    };
    if matches_word {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  /// Requires the current token to be the unquoted word `text`.
  pub(crate) fn expect_word(&mut self, text: &str) -> Result<()> {
    if self.eat_word(text)? {
      Ok(())
    } else {
      Err(self.unexpected())
    }
  }

  /// Whether the current token ends the statement.
  pub(crate) fn at_stmt_end(&self) -> bool {
    matches!(self.tag(), Tag::Semicolon | Tag::Eof)
  }

  /// Consumes tokens through the statement terminator without interpreting them.
  ///
  /// Parenthesis depth is tracked so rule bodies and other parenthesized
  /// statement lists keep their internal semicolons. Unbalanced input is
  /// rejected instead of being accepted as a truncated generic statement.
  pub(crate) fn skip_statement_tail(&mut self) -> Result<()> {
    let mut depth = 0u32;
    loop {
      match self.tag() {
        Tag::Eof if depth == 0 => return Ok(()),
        Tag::Eof => return Err(self.unexpected()),
        Tag::Semicolon if depth == 0 => return Ok(()),
        Tag::LParen | Tag::LBracket => depth += 1,
        Tag::RParen | Tag::RBracket if depth == 0 => return Err(self.unexpected()),
        Tag::RParen | Tag::RBracket => depth -= 1,
        _ => {}
      }
      self.bump()?;
    }
  }

  /// Parses a comma-separated list of dotted names into [`Node::Name`] nodes.
  pub(crate) fn parse_name_node_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      name_li.push(self.parse_name_node()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(name_li))
  }

  /// Parses a comma-separated list of bare column names.
  pub(crate) fn parse_column_name_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let _ = self.eat_word(word::PERIOD)?;
      let name = self.parse_ident()?;
      name_li.push(self.arena.push_ident(name));
      if self.eat_word(word::WITHOUT)? {
        self.expect_word(word::OVERLAPS)?;
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(name_li))
  }

  /// Parses `( column, ... )` when present.
  pub(crate) fn parse_paren_name_li(&mut self) -> Result<NodeList> {
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    let name_li = self.parse_column_name_li()?;
    self.expect_tag(Tag::RParen)?;
    Ok(name_li)
  }

  /// Pushes an identifier node for an interned keyword spelling.
  pub(crate) fn push_word_ident(&mut self, text: &'static str) -> NodeId {
    let span = Span(self.last_end, self.last_end);
    self.arena.push_ident(Ident {
      name: LocalHipStr::borrowed(text),
      quoted: false,
      span,
    })
  }

  /// Returns the current token as a borrowed word when it is a bare identifier.
  pub(crate) fn current_word(&self) -> Option<LocalHipStr<'a>> {
    match &self.cur.kind {
      TokenKind::Keyword { text, .. } => Some(LocalHipStr::borrowed(text)),
      TokenKind::Ident { name, quoted } if !*quoted => Some(name.clone()),
      _ => None,
    }
  }
}

/// Resolves a built-in PostgreSQL or anydb extension type name.
fn resolve_type(name: &str) -> Option<SqlType> {
  Some(match name {
    "i8" => SqlType::Int1,
    "u8" => SqlType::Uint1,
    "u16" => SqlType::Uint2,
    "u32" => SqlType::Uint4,
    "u64" => SqlType::Uint8,
    "i128" => SqlType::Int128,
    "u128" => SqlType::Uint128,
    "i16" | "smallint" => SqlType::Int2,
    "i32" | "int" | "integer" => SqlType::Int4,
    "i64" | "bigint" => SqlType::Int8,
    "f32" | "real" => SqlType::Float4,
    "f64" | "float" | "double" | "double precision" => SqlType::Float8,
    "boolean" => SqlType::Bool,
    "decimal" | "numeric" => SqlType::Numeric,
    "character varying" | "varchar" => SqlType::Varchar,
    "character" | "char" => SqlType::Bpchar,
    "bit" => SqlType::Bit,
    "bit varying" => SqlType::VarBit,
    "timestamp with time zone" => SqlType::TimestampTz,
    "timestamp without time zone" => SqlType::Timestamp,
    "time with time zone" => SqlType::TimeTz,
    "time without time zone" => SqlType::Time,
    _ if name.starts_with("interval ") => SqlType::Interval,
    // Range values are not modelled; keeping their text spelling preserves
    // literal round-trips and leaves range operators to report PG errors.
    _ if name.ends_with("range") || name.ends_with("multirange") => SqlType::Text,
    // Array aliases such as `_int4` carry their element type in the catalog
    // (`SqlType::AnyArray` plus an element type), so they must stay unresolved
    // here instead of becoming a bare concrete array type.
    _ => SqlType::list().find(|ty| !ty.is_array() && ty.name() == name)?,
  })
}
