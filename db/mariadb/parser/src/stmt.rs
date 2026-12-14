//! Statement dispatch and shared parser cursor.

use anydb_sql_ir::{
  Error as IrError, Ident, IrStmt, IsolationLevel, ObjectName, ParseGuard, Result as IrResult,
  TxnStmt, lex_util::decode_string,
};

use crate::{
  ParseOpt, ddl, dml,
  lexer::{Token, TokenKind, decode_ident, tokenize},
  psm, show, source, user,
};

/// Recursive-descent cursor over one statement token stream.
pub(crate) struct Parser<'a> {
  /// Statement source used to recover the quote character of an identifier.
  pub(crate) src: &'a str,
  /// Scanned tokens ending with an [`TokenKind::Eof`] marker.
  pub(crate) tok_li: Vec<Token<'a>>,
  /// Index of the next token.
  pub(crate) idx: usize,
  /// Per-session lexer modes.
  pub(crate) opt: ParseOpt,
  /// Byte offset of the statement in the client script.
  pub(crate) base: usize,
  /// Next positional parameter number.
  pub(crate) param_idx: u32,
  /// Recursion-depth and expression-node budget of this statement.
  pub(crate) guard: ParseGuard,
}

/// Parses a complete script into executable statements.
pub(crate) fn parse_script(sql: &str, opt: &ParseOpt) -> IrResult<Vec<IrStmt>> {
  if sql.trim().is_empty() {
    return Err(IrError::EmptyInput);
  }
  let chunk_li = source::split(sql, opt)?;
  if chunk_li.is_empty() {
    return Err(IrError::EmptyInput);
  }
  let mut stmt_li = Vec::new();
  for chunk in chunk_li {
    let mut parser = Parser::new(&chunk.text, chunk.offset, *opt)?;
    let mut parsed_li = parser.parse_statement_li()?;
    stmt_li.append(&mut parsed_li);
  }
  if stmt_li.is_empty() {
    return Err(IrError::Syntax {
      offset: 0,
      message: "script contains no executable statement".into(),
    });
  }
  Ok(stmt_li)
}

impl<'a> Parser<'a> {
  /// Creates a parser over one statement.
  pub(crate) fn new(src: &'a str, base: usize, opt: ParseOpt) -> IrResult<Self> {
    let tok_li = tokenize(src, &opt)?;
    Ok(Self {
      src,
      tok_li,
      idx: 0,
      opt,
      base,
      param_idx: 0,
      guard: ParseGuard::default(),
    })
  }

  /// Charges one recursion level of the current statement.
  pub(crate) fn enter(&mut self) -> IrResult<()> {
    self.guard.enter()
  }

  /// Releases one recursion level of the current statement.
  pub(crate) fn leave(&mut self) {
    self.guard.leave();
  }

  /// Charges one expression node at the token `pos` of the statement source.
  pub(crate) fn tick(&mut self, pos: usize) -> IrResult<()> {
    self.guard.tick(self.base + pos)
  }

  /// Returns the current token.
  pub(crate) fn peek(&self) -> Token<'a> {
    self
      .tok_li
      .get(self.idx)
      .copied()
      .unwrap_or(self.eof_token())
  }

  /// Returns the token `ahead` positions from the cursor.
  pub(crate) fn peek_at(&self, ahead: usize) -> Token<'a> {
    self
      .tok_li
      .get(self.idx + ahead)
      .copied()
      .unwrap_or(self.eof_token())
  }

  /// Advances over one token.
  pub(crate) fn advance(&mut self) -> Token<'a> {
    let token = self.peek();
    if token.kind != TokenKind::Eof {
      self.idx += 1;
    }
    token
  }

  /// Whether the cursor reached the end of the statement.
  pub(crate) fn at_eof(&self) -> bool {
    self.peek().kind == TokenKind::Eof
  }

  /// Whether the current token is the bare word `word`.
  pub(crate) fn at_word(&self, word: &str) -> bool {
    let token = self.peek();
    token.kind == TokenKind::Word && token.text.eq_ignore_ascii_case(word)
  }

  /// Whether the token `ahead` positions from the cursor is the bare word.
  pub(crate) fn word_at(&self, ahead: usize, word: &str) -> bool {
    let token = self.peek_at(ahead);
    token.kind == TokenKind::Word && token.text.eq_ignore_ascii_case(word)
  }

  /// Consumes `word` when it is next.
  pub(crate) fn eat_word(&mut self, word: &str) -> bool {
    if self.at_word(word) {
      self.idx += 1;
      return true;
    }
    false
  }

  /// Consumes `word` or reports a syntax error.
  pub(crate) fn expect_word(&mut self, word: &str) -> IrResult<()> {
    if self.eat_word(word) {
      return Ok(());
    }
    self.error(format!("expected {word}"))
  }

  /// Whether the current token is the symbol `symbol`.
  pub(crate) fn at_symbol(&self, symbol: &str) -> bool {
    let token = self.peek();
    token.kind == TokenKind::Symbol && token.text == symbol
  }

  /// Whether the token `ahead` positions from the cursor is the symbol.
  pub(crate) fn symbol_at(&self, ahead: usize, symbol: &str) -> bool {
    let token = self.peek_at(ahead);
    token.kind == TokenKind::Symbol && token.text == symbol
  }

  /// Consumes `symbol` when it is next.
  pub(crate) fn eat_symbol(&mut self, symbol: &str) -> bool {
    if self.at_symbol(symbol) {
      self.idx += 1;
      return true;
    }
    false
  }

  /// Consumes `symbol` or reports a syntax error.
  pub(crate) fn expect_symbol(&mut self, symbol: &str) -> IrResult<()> {
    if self.eat_symbol(symbol) {
      return Ok(());
    }
    self.error(format!("expected {symbol}"))
  }

  /// Reports a syntax error at the current token.
  pub(crate) fn error<T>(&self, message: impl Into<String>) -> IrResult<T> {
    let token = self.peek();
    Err(IrError::Syntax {
      offset: self.base + token.pos,
      message: message.into(),
    })
  }

  /// Rejects any token left after a complete statement.
  pub(crate) fn expect_eof(&self) -> IrResult<()> {
    if self.at_eof() {
      return Ok(());
    }
    self.error("unexpected trailing token")
  }

  /// Parses one identifier.
  pub(crate) fn ident(&mut self) -> IrResult<Ident> {
    let token = self.peek();
    match token.kind {
      TokenKind::Word => {
        self.idx += 1;
        Ok(Ident::new(token.text))
      }
      TokenKind::Quoted => {
        self.idx += 1;
        let quote = match self.src.as_bytes().get(token.pos) {
          Some(&b'`') => '`',
          _ => '"',
        };
        Ok(Ident::quoted(decode_ident(token.text, quote)))
      }
      _ => self.error("expected identifier"),
    }
  }

  /// Parses a possibly qualified object name.
  pub(crate) fn object_name(&mut self) -> IrResult<ObjectName> {
    let mut part_li = vec![self.ident()?];
    while self.eat_symbol(".") {
      part_li.push(self.ident()?);
    }
    Ok(ObjectName::new(part_li))
  }

  /// Parses a character string literal.
  pub(crate) fn string(&mut self) -> IrResult<String> {
    if self.peek().kind != TokenKind::Str {
      return self.error("expected string literal");
    }
    let token = self.advance();
    let quote = self.string_quote(token.pos);
    Ok(decode_string(token.text, quote, self.opt.backslash_escape))
  }

  /// Returns the delimiter of the string token starting at `pos`.
  pub(crate) fn string_quote(&self, pos: usize) -> char {
    if self.src.as_bytes().get(pos) == Some(&b'"') {
      '"'
    } else {
      '\''
    }
  }

  /// Parses an unsigned decimal integer.
  pub(crate) fn integer(&mut self) -> IrResult<i64> {
    let token = self.peek();
    if token.kind != TokenKind::Number {
      return self.error("expected integer");
    }
    self.idx += 1;
    token
      .text
      .parse::<i64>()
      .map_err(|_| IrError::InvalidLiteral(token.text.to_owned()))
  }

  /// Parses the statement at the cursor.
  fn parse_statement_li(&mut self) -> IrResult<Vec<IrStmt>> {
    if self.at_eof() {
      return Ok(Vec::new());
    }
    if self.at_word("SELECT")
      || self.at_word("WITH")
      || self.at_word("VALUES")
      || self.at_symbol("(")
    {
      let query = self.parse_query()?;
      self.expect_eof()?;
      return Ok(vec![IrStmt::Select(Box::new(query))]);
    }
    if self.at_word("INSERT") || self.at_word("REPLACE") {
      let stmt_li = dml::parse_insert(self)?;
      self.expect_eof()?;
      return Ok(stmt_li);
    }
    if self.at_word("UPDATE") {
      let stmt = dml::parse_update(self)?;
      self.expect_eof()?;
      return Ok(vec![IrStmt::Update(Box::new(stmt))]);
    }
    if self.at_word("DELETE") {
      let stmt = dml::parse_delete(self)?;
      self.expect_eof()?;
      return Ok(vec![IrStmt::Delete(Box::new(stmt))]);
    }
    if (self.at_word("CREATE") || self.at_word("ALTER") || self.at_word("DROP"))
      && self.word_at(1, "USER")
    {
      let stmt = user::parse_user_admin(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if self.at_word("CALL") {
      let stmt = psm::parse_call(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if (self.at_word("CREATE") || self.at_word("DROP"))
      && (self.word_at(1, "DEFINER")
        || self.word_at(1, "PROCEDURE")
        || self.word_at(1, "FUNCTION")
        || self.word_at(1, "TRIGGER"))
    {
      let stmt_li = psm::parse_stored(self)?;
      self.expect_eof()?;
      return Ok(stmt_li);
    }
    if self.at_word("GRANT") || self.at_word("REVOKE") || self.at_word("FLUSH") {
      let stmt = user::parse_user_admin(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if self.at_word("CREATE")
      || self.at_word("ALTER")
      || self.at_word("TRUNCATE")
      || self.at_word("RENAME")
      || self.at_word("DROP")
    {
      let stmt_li = ddl::parse_ddl(self)?;
      self.expect_eof()?;
      return Ok(stmt_li);
    }
    if self.at_word("SHOW") {
      let stmt = show::parse_show(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if self.at_word("SET") {
      let stmt = show::parse_set(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if self.at_word("USE") {
      let stmt = show::parse_use(self)?;
      self.expect_eof()?;
      return Ok(vec![stmt]);
    }
    if self.at_word("EXPLAIN") || self.at_word("DESCRIBE") || self.at_word("DESC") {
      let stmt_li = show::parse_explain(self)?;
      self.expect_eof()?;
      return Ok(stmt_li);
    }
    if self.at_word("BEGIN")
      || self.at_word("START")
      || self.at_word("COMMIT")
      || self.at_word("ROLLBACK")
      || self.at_word("SAVEPOINT")
      || self.at_word("RELEASE")
    {
      let stmt = self.parse_transaction()?;
      self.expect_eof()?;
      return Ok(vec![IrStmt::Transaction(stmt)]);
    }
    self.error("unsupported statement")
  }

  /// Parses one transaction-control statement.
  fn parse_transaction(&mut self) -> IrResult<TxnStmt> {
    if self.eat_word("BEGIN") {
      self.eat_word("WORK");
      self.eat_work_qualifier()?;
      return Ok(TxnStmt::Begin {
        isolation: IsolationLevel::Default,
        read_only: false,
      });
    }
    if self.eat_word("COMMIT") {
      self.eat_word("WORK");
      self.eat_commit_qualifier()?;
      return Ok(TxnStmt::Commit);
    }
    if self.eat_word("ROLLBACK") {
      self.eat_word("WORK");
      if self.eat_word("TO") {
        self.eat_word("SAVEPOINT");
        return Ok(TxnStmt::RollbackToSavepoint(self.ident()?));
      }
      self.eat_commit_qualifier()?;
      return Ok(TxnStmt::Rollback);
    }
    if self.eat_word("SAVEPOINT") {
      return Ok(TxnStmt::Savepoint(self.ident()?));
    }
    if self.eat_word("RELEASE") {
      self.eat_word("SAVEPOINT");
      return Ok(TxnStmt::ReleaseSavepoint(self.ident()?));
    }
    if self.eat_word("START") {
      self.expect_word("TRANSACTION")?;
      self.eat_work_qualifier()?;
      return Ok(TxnStmt::Begin {
        isolation: IsolationLevel::Default,
        read_only: false,
      });
    }
    self.error("invalid transaction statement")
  }

  /// Consumes optional `READ WRITE`, `READ ONLY` and `WITH CONSISTENT SNAPSHOT`.
  fn eat_work_qualifier(&mut self) -> IrResult<()> {
    if self.eat_word("WITH") {
      self.expect_word("CONSISTENT")?;
      self.expect_word("SNAPSHOT")?;
    }
    if self.eat_word("READ") && !self.eat_word("WRITE") {
      self.expect_word("ONLY")?;
    }
    Ok(())
  }

  /// Consumes optional `AND [NO] CHAIN` and `[NO] RELEASE`.
  fn eat_commit_qualifier(&mut self) -> IrResult<()> {
    if self.eat_word("AND") {
      self.eat_word("NO");
      self.expect_word("CHAIN")?;
    }
    if self.eat_word("NO") {
      self.expect_word("RELEASE")?;
    } else {
      self.eat_word("RELEASE");
    }
    Ok(())
  }

  /// Synthesises the end token used when the cursor runs past the stream.
  fn eof_token(&self) -> Token<'a> {
    Token {
      kind: TokenKind::Eof,
      text: "",
      pos: self.src.len(),
    }
  }
}
