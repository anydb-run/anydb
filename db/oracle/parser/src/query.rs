//! `SELECT`, set operations, `WITH`, hierarchical clauses and the query tail.
//!
//! `FROM DUAL` normalizes to an empty `FROM` list because
//! [`SelectCore::from_li`] documents an empty list as the dialect-provided
//! single-row source. Hierarchical clauses have no dedicated IR node, so they
//! are preserved as boolean calls (`start_with`, `connect_by`,
//! `connect_by_nocycle`) conjoined into the filter for a later planner pass.

use anydb_base::{LockStrength, LockWait};
use anydb_sql_ir::{
  BinaryOp, Cte, FromItem, Ident, IrExpr, IrStmt, LockingClause, NullOrder, OrderByItem, QueryStmt,
  Result as IrResult, SelectCore, SelectItem, SetExpr, SetOpKind, SortDir, WithClause,
};

use crate::{
  expr::{call, parse_expr},
  from::parse_from_li,
  lexer::TokenKind,
  outer_join::lower,
  outer_mark::{parse_expr_checked, parse_expr_li_checked, parse_order_li_checked},
  stmt::Parser,
};

/// Optional `LIMIT` and `OFFSET` expressions.
type FetchClause = (Option<Box<IrExpr>>, Option<Box<IrExpr>>);

impl Parser<'_> {
  /// Parses one query, including `WITH`, set operations and the tail clauses.
  pub(crate) fn parse_query(&mut self) -> IrResult<QueryStmt> {
    self.enter()?;
    let out = self.parse_query_inner();
    self.leave();
    out
  }

  /// Query body, run inside one depth level.
  fn parse_query_inner(&mut self) -> IrResult<QueryStmt> {
    let with = if self.eat_word("WITH") {
      Some(Box::new(self.parse_with()?))
    } else {
      None
    };
    let body = self.parse_set_expr()?;
    let order_by_li = if self.eat_word("ORDER") {
      let siblings = self.eat_word("SIBLINGS");
      self.expect_word("BY")?;
      let mut item_li = parse_order_li_checked(self, "ORDER BY")?;
      if siblings {
        // A typed leading node carries the sibling key list to the binder,
        // which folds it into the hierarchy plan.
        item_li.insert(
          0,
          OrderByItem {
            expr: IrExpr::OrderSibling {
              item_li: item_li.clone(),
            },
            direction: SortDir::Default,
            null_order: NullOrder::Default,
          },
        );
      }
      item_li
    } else {
      Vec::new()
    };
    let (limit, offset) = self.parse_offset_fetch()?;
    let locking_li = self.parse_locking_li()?;
    Ok(QueryStmt {
      with,
      body,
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
      cte_li.push(Cte {
        name,
        column_li,
        query: Box::new(IrStmt::Select(Box::new(query))),
        materialized: None,
      });
      if !self.eat_symbol(",") {
        break;
      }
    }
    Ok(WithClause { recursive, cte_li })
  }

  /// Parses a set-operation chain, with `INTERSECT` binding tighter than
  /// `UNION` and `MINUS` as in Oracle.
  fn parse_set_expr(&mut self) -> IrResult<SetExpr> {
    self.enter()?;
    let out = self.parse_set_expr_inner();
    self.leave();
    out
  }

  /// Set-operation body, run inside one depth level.
  fn parse_set_expr_inner(&mut self) -> IrResult<SetExpr> {
    let mut left = self.parse_intersect_expr()?;
    loop {
      let op = if self.eat_word("UNION") {
        SetOpKind::Union
      } else if self.eat_word("MINUS") {
        SetOpKind::Except
      } else {
        break;
      };
      let all = self.eat_word("ALL");
      if !all {
        self.eat_word("DISTINCT");
      }
      let right = self.parse_intersect_expr()?;
      left = SetExpr::SetOp {
        op,
        all,
        left: Box::new(left),
        right: Box::new(right),
      };
    }
    Ok(left)
  }

  /// Parses a chain of `INTERSECT` operands.
  fn parse_intersect_expr(&mut self) -> IrResult<SetExpr> {
    let mut left = self.parse_set_primary()?;
    while self.eat_word("INTERSECT") {
      let all = self.eat_word("ALL");
      if !all {
        self.eat_word("DISTINCT");
      }
      let right = self.parse_set_primary()?;
      left = SetExpr::SetOp {
        op: SetOpKind::Intersect,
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
      self.expect_symbol("(")?;
      let row = if self.at_symbol(")") {
        Vec::new()
      } else {
        parse_expr_li_checked(self, "VALUES")?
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
    let distinct = if self.eat_word("DISTINCT") || self.eat_word("UNIQUE") {
      true
    } else {
      self.eat_word("ALL");
      false
    };
    let item_li = self.parse_select_item_li()?;
    let mut from_li = if self.eat_word("FROM") {
      parse_from_li(self)?
    } else {
      Vec::new()
    };
    let where_pos = self.peek().pos;
    let where_clause = if self.eat_word("WHERE") {
      Some(Box::new(parse_expr(self)?))
    } else {
      None
    };
    let hierarchy_li = self.parse_hierarchy()?;
    if is_single_dual(&from_li) {
      from_li.clear();
    }
    let (from_li, where_clause) = lower(from_li, where_clause, where_pos)?;
    let where_clause = append_filter(where_clause, hierarchy_li);
    let group_by_li = if self.eat_word("GROUP") {
      self.expect_word("BY")?;
      parse_expr_li_checked(self, "GROUP BY")?
    } else {
      Vec::new()
    };
    let having = if self.eat_word("HAVING") {
      Some(Box::new(parse_expr_checked(self, "HAVING")?))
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

  /// Parses `START WITH` and `CONNECT BY [NOCYCLE]` predicates.
  fn parse_hierarchy(&mut self) -> IrResult<Vec<IrExpr>> {
    let mut clause_li = Vec::new();
    loop {
      if self.eat_word("START") {
        self.expect_word("WITH")?;
        let predicate = parse_expr_checked(self, "START WITH or CONNECT BY")?;
        clause_li.push(call("start_with", vec![predicate]));
        continue;
      }
      if self.eat_word("CONNECT") {
        self.expect_word("BY")?;
        let nocycle = self.eat_word("NOCYCLE");
        let predicate = parse_expr_checked(self, "START WITH or CONNECT BY")?;
        let name = if nocycle {
          "connect_by_nocycle"
        } else {
          "connect_by"
        };
        clause_li.push(call(name, vec![predicate]));
        continue;
      }
      break;
    }
    Ok(clause_li)
  }

  /// Parses the target list of a `SELECT`.
  fn parse_select_item_li(&mut self) -> IrResult<Vec<SelectItem>> {
    if self.at_select_tail() {
      return self.error("empty SELECT list");
    }
    let mut item_li = Vec::new();
    loop {
      let expr = parse_expr_checked(self, "SELECT list")?;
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
      return Ok(Some(self.ident()?));
    }
    let token = self.peek();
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
      || self.at_word("START")
      || self.at_word("CONNECT")
      || self.at_word("GROUP")
      || self.at_word("HAVING")
      || self.at_word("ORDER")
      || self.at_word("MINUS")
      || self.at_word("UNION")
      || self.at_word("INTERSECT")
      || self.at_word("FETCH")
      || self.at_word("OFFSET")
      || self.at_word("FOR")
  }

  /// Parses `OFFSET n ROW[S]` and `FETCH FIRST|NEXT n [PERCENT] ROW[S]`.
  fn parse_offset_fetch(&mut self) -> IrResult<FetchClause> {
    let mut offset = None;
    if self.eat_word("OFFSET") {
      let value = parse_expr_checked(self, "OFFSET or FETCH")?;
      self.expect_row_keyword()?;
      offset = Some(Box::new(value));
    }
    let mut limit = None;
    if self.eat_word("FETCH") {
      if !self.eat_word("FIRST") && !self.eat_word("NEXT") {
        return self.error("expected FIRST or NEXT after FETCH");
      }
      let value = parse_expr_checked(self, "OFFSET or FETCH")?;
      let percent = self.eat_word("PERCENT");
      self.expect_row_keyword()?;
      let with_ties = if self.eat_word("WITH") {
        self.expect_word("TIES")?;
        true
      } else {
        self.expect_word("ONLY")?;
        false
      };
      limit = Some(Box::new(if percent || with_ties {
        call(
          "fetch_first",
          vec![
            value,
            IrExpr::Text(if percent { "PERCENT" } else { "ROWS" }.to_owned().into()),
            IrExpr::Text(
              if with_ties { "WITH TIES" } else { "ONLY" }
                .to_owned()
                .into(),
            ),
          ],
        )
      } else {
        value
      }));
    }
    Ok((limit, offset))
  }

  /// Consumes the required `ROW` or `ROWS` keyword.
  fn expect_row_keyword(&mut self) -> IrResult<()> {
    if self.eat_word("ROW") || self.eat_word("ROWS") {
      return Ok(());
    }
    self.error("expected ROW or ROWS")
  }

  /// Parses every row-locking clause attached to a query.
  fn parse_locking_li(&mut self) -> IrResult<Vec<LockingClause>> {
    let mut locking_li = Vec::new();
    loop {
      if !self.eat_word("FOR") {
        break;
      }
      self.expect_word("UPDATE")?;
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
        if self.eat_word("WAIT") {
          let _ = parse_expr_checked(self, "row-locking clause")?;
        }
        LockWait::Block
      };
      locking_li.push(LockingClause {
        strength: LockStrength::Update,
        of_li,
        wait,
      });
    }
    Ok(locking_li)
  }
}

/// Whether the `FROM` list is exactly the unaliased `DUAL` table.
fn is_single_dual(from_li: &[FromItem]) -> bool {
  let [FromItem::Table { name, alias: None }] = from_li else {
    return false;
  };
  let [part] = name.part_li.as_slice() else {
    return false;
  };
  // A quoted `"dual"` names an ordinary case-sensitive object, not DUAL.
  !part.quoted && part.as_str() == "DUAL"
}

/// Conjoins hierarchy annotations into the query filter.
fn append_filter(
  where_clause: Option<Box<IrExpr>>,
  mut extra_li: Vec<IrExpr>,
) -> Option<Box<IrExpr>> {
  let mut current = where_clause;
  for extra in extra_li.drain(..) {
    current = Some(match current {
      None => Box::new(extra),
      Some(existing) => Box::new(IrExpr::Binary {
        op: BinaryOp::And,
        left: existing,
        right: Box::new(extra),
      }),
    });
  }
  current
}

/// Whether a bare word ends a `SELECT` target item.
fn is_select_stop_word(word: &str) -> bool {
  matches!(
    word.to_ascii_uppercase().as_str(),
    "FROM"
      | "WHERE"
      | "START"
      | "CONNECT"
      | "GROUP"
      | "HAVING"
      | "ORDER"
      | "MINUS"
      | "UNION"
      | "INTERSECT"
      | "FETCH"
      | "OFFSET"
      | "FOR"
      | "INTO"
      | "AS"
      | "RETURNING"
      | "WHEN"
      | "THEN"
      | "ELSE"
      | "END"
  )
}
