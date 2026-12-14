//! `SELECT`, set operations, `WITH` and the query tail clauses.

use anydb_base::{LockStrength, LockWait};
use anydb_sql_ir::{
  Cte, Ident, IrExpr, IrStmt, LockingClause, QueryStmt, Result as IrResult, SelectCore, SelectItem,
  SetExpr, SetOpKind, WithClause,
};

use crate::{
  expr::{parse_expr, parse_expr_li, parse_order_li},
  from::parse_from_li,
  lexer::TokenKind,
  stmt::Parser,
};

/// Optional `LIMIT` and `OFFSET` expressions.
type LimitClause = (Option<Box<IrExpr>>, Option<Box<IrExpr>>);

impl Parser<'_> {
  /// Parses one query, including `WITH`, set operations and locking clauses.
  pub(crate) fn parse_query(&mut self) -> IrResult<QueryStmt> {
    let with = if self.eat_word("WITH") {
      Some(Box::new(self.parse_with()?))
    } else {
      None
    };
    let body = self.parse_set_expr()?;
    let order_by_li = if self.eat_word("ORDER") {
      self.expect_word("BY")?;
      parse_order_li(self)?
    } else {
      Vec::new()
    };
    let (limit, offset) = self.parse_limit()?;
    let locking_li = self.parse_locking_li()?;
    Ok(QueryStmt {
      with,
      body,
      hierarchy: None,
      sibling_order: false,
      order_by_li,
      limit,
      offset,
      locking_li,
    })
  }

  /// Parses the body of a `WITH` clause.
  fn parse_with(&mut self) -> IrResult<WithClause> {
    let recursive = self.eat_word("RECURSIVE");
    let mut cte_li = Vec::new();
    loop {
      let name = self.ident()?;
      let column_li = if self.eat_symbol("(") {
        let mut column_li = vec![self.ident()?];
        while self.eat_symbol(",") {
          column_li.push(self.ident()?);
        }
        self.expect_symbol(")")?;
        column_li
      } else {
        Vec::new()
      };
      self.expect_word("AS")?;
      self.expect_symbol("(")?;
      let query = self.parse_query()?;
      self.expect_symbol(")")?;
      let materialized = if self.eat_word("MATERIALIZED") {
        Some(true)
      } else if self.eat_word("NOT") {
        self.expect_word("MATERIALIZED")?;
        Some(false)
      } else {
        None
      };
      cte_li.push(Cte {
        name,
        column_li,
        query: Box::new(IrStmt::Select(Box::new(query))),
        materialized,
      });
      if !self.eat_symbol(",") {
        break;
      }
    }
    Ok(WithClause { recursive, cte_li })
  }

  /// Parses a left-associative set-operation chain.
  fn parse_set_expr(&mut self) -> IrResult<SetExpr> {
    let mut left = self.parse_set_primary()?;
    loop {
      let op = if self.eat_word("UNION") {
        SetOpKind::Union
      } else if self.eat_word("EXCEPT") {
        SetOpKind::Except
      } else if self.eat_word("INTERSECT") {
        SetOpKind::Intersect
      } else {
        break;
      };
      let all = self.eat_word("ALL");
      if !all {
        self.eat_word("DISTINCT");
        self.eat_word("DISTINCTROW");
      }
      let right = self.parse_set_primary()?;
      left = SetExpr::SetOp {
        op,
        all,
        left: Box::new(left),
        right: Box::new(right),
      };
    }
    Ok(left)
  }

  /// Parses one primary query body.
  fn parse_set_primary(&mut self) -> IrResult<SetExpr> {
    if self.eat_symbol("(") {
      let body = self.parse_set_expr()?;
      self.expect_symbol(")")?;
      return Ok(body);
    }
    if self.at_word("SELECT") {
      return Ok(SetExpr::Select(Box::new(self.parse_select_core()?)));
    }
    if self.at_word("VALUES") {
      return self.parse_values();
    }
    self.error("expected SELECT or VALUES")
  }

  /// Parses a `VALUES (...), (...)` body.
  fn parse_values(&mut self) -> IrResult<SetExpr> {
    self.expect_word("VALUES")?;
    let mut row_li = Vec::new();
    loop {
      self.eat_word("ROW");
      self.expect_symbol("(")?;
      let row = if self.at_symbol(")") {
        Vec::new()
      } else {
        parse_expr_li(self)?
      };
      self.expect_symbol(")")?;
      row_li.push(row);
      if !self.eat_symbol(",") {
        break;
      }
    }
    Ok(SetExpr::Values(row_li))
  }

  /// Parses one `SELECT` core.
  fn parse_select_core(&mut self) -> IrResult<SelectCore> {
    self.expect_word("SELECT")?;
    let distinct = if self.eat_word("DISTINCT") || self.eat_word("DISTINCTROW") {
      true
    } else {
      self.eat_word("ALL");
      false
    };
    loop {
      if self.eat_word("SQL_CALC_FOUND_ROWS")
        || self.eat_word("SQL_NO_CACHE")
        || self.eat_word("SQL_CACHE")
        || self.eat_word("STRAIGHT_JOIN")
        || self.eat_word("HIGH_PRIORITY")
      {
        continue;
      }
      break;
    }
    let item_li = self.parse_select_item_li()?;
    let from_li = if self.eat_word("FROM") {
      parse_from_li(self)?
    } else {
      Vec::new()
    };
    let where_clause = if self.eat_word("WHERE") {
      Some(Box::new(parse_expr(self)?))
    } else {
      None
    };
    let group_by_li = if self.eat_word("GROUP") {
      self.expect_word("BY")?;
      parse_expr_li(self)?
    } else {
      Vec::new()
    };
    if self.eat_word("WITH") {
      self.expect_word("ROLLUP")?;
    }
    let having = if self.eat_word("HAVING") {
      Some(Box::new(parse_expr(self)?))
    } else {
      None
    };
    Ok(SelectCore {
      distinct,
      item_li,
      from_li,
      where_clause,
      group_by_li,
      having,
    })
  }

  /// Parses the target list of a `SELECT`.
  fn parse_select_item_li(&mut self) -> IrResult<Vec<SelectItem>> {
    if self.at_select_tail() {
      return self.error("empty SELECT list");
    }
    let mut item_li = Vec::new();
    loop {
      let expr = parse_expr(self)?;
      let alias = self.parse_select_alias()?;
      item_li.push(SelectItem { expr, alias });
      if !self.eat_symbol(",") {
        break;
      }
    }
    Ok(item_li)
  }

  /// Parses an optional output alias.
  fn parse_select_alias(&mut self) -> IrResult<Option<Ident>> {
    if self.eat_word("AS") {
      if self.peek().kind == TokenKind::Str {
        return Ok(Some(Ident::quoted(self.string()?)));
      }
      return Ok(Some(self.ident()?));
    }
    let token = self.peek();
    if token.kind == TokenKind::Str {
      return Ok(Some(Ident::quoted(self.string()?)));
    }
    let allowed = match token.kind {
      TokenKind::Quoted => true,
      TokenKind::Word => !is_select_stop_word(token.text),
      _ => false,
    };
    if allowed {
      return Ok(Some(self.ident()?));
    }
    Ok(None)
  }

  /// Whether the cursor is at a clause that ends the target list.
  fn at_select_tail(&self) -> bool {
    self.at_eof()
      || self.at_symbol(")")
      || self.at_word("FROM")
      || self.at_word("WHERE")
      || self.at_word("GROUP")
      || self.at_word("HAVING")
      || self.at_word("ORDER")
      || self.at_word("LIMIT")
      || self.at_word("UNION")
      || self.at_word("EXCEPT")
      || self.at_word("INTERSECT")
      || self.at_word("FOR")
      || self.at_word("LOCK")
  }

  /// Parses `LIMIT count`, `LIMIT offset, count` and `LIMIT count OFFSET n`.
  fn parse_limit(&mut self) -> IrResult<LimitClause> {
    if !self.eat_word("LIMIT") {
      return Ok((None, None));
    }
    let first = parse_expr(self)?;
    if self.eat_symbol(",") {
      let count = parse_expr(self)?;
      return Ok((Some(Box::new(count)), Some(Box::new(first))));
    }
    if self.eat_word("OFFSET") {
      let offset = parse_expr(self)?;
      return Ok((Some(Box::new(first)), Some(Box::new(offset))));
    }
    Ok((Some(Box::new(first)), None))
  }

  /// Parses every row-locking clause attached to a query.
  fn parse_locking_li(&mut self) -> IrResult<Vec<LockingClause>> {
    let mut locking_li = Vec::new();
    loop {
      if self.eat_word("FOR") {
        let strength = if self.eat_word("UPDATE") {
          LockStrength::Update
        } else if self.eat_word("SHARE") {
          LockStrength::Share
        } else if self.eat_word("NO") {
          self.expect_word("KEY")?;
          self.expect_word("UPDATE")?;
          LockStrength::NoKeyUpdate
        } else if self.eat_word("KEY") {
          self.expect_word("SHARE")?;
          LockStrength::KeyShare
        } else {
          return self.error("expected UPDATE or SHARE");
        };
        let of_li = if self.eat_word("OF") {
          let mut of_li = vec![self.object_name()?];
          while self.eat_symbol(",") {
            of_li.push(self.object_name()?);
          }
          of_li
        } else {
          Vec::new()
        };
        let wait = if self.eat_word("NOWAIT") {
          LockWait::NoWait
        } else if self.eat_word("SKIP") {
          self.expect_word("LOCKED")?;
          LockWait::SkipLocked
        } else {
          LockWait::Block
        };
        locking_li.push(LockingClause {
          strength,
          of_li,
          wait,
        });
        continue;
      }
      if self.eat_word("LOCK") {
        self.expect_word("IN")?;
        self.expect_word("SHARE")?;
        self.expect_word("MODE")?;
        locking_li.push(LockingClause {
          strength: LockStrength::Share,
          of_li: Vec::new(),
          wait: LockWait::Block,
        });
        continue;
      }
      break;
    }
    Ok(locking_li)
  }
}

/// Whether a bare word ends a `SELECT` target item.
fn is_select_stop_word(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "from"
      | "where"
      | "group"
      | "having"
      | "order"
      | "limit"
      | "offset"
      | "union"
      | "except"
      | "intersect"
      | "for"
      | "lock"
      | "into"
      | "window"
      | "procedure"
      | "as"
      | "returning"
  )
}
