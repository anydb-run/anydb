//! PostgreSQL 19 SELECT, set-operation, FROM and window parsing.

use anydb_base::{LockStrength, LockWait};
use anydb_sql_ir::{FrameExclusion, FrameUnit, JoinKind, NullOrder, SortDir};
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  ast::{
    Alias, Cte, Distinct, Expr, FetchClause, FrameBound, FrameClause, FromItem, FromKind,
    GroupingSet, Ident, Join, Limit, LockingClause, Node, NodeId, NodeList, OrderByItem,
    SelectCore, SelectStmt, SelectTarget, SetExpr, SetOp, Stmt, StmtId, WindowDef, WithClause,
  },
  error::{ErrorKind, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses a statement and stores it in the arena.
  pub(crate) fn parse_select_stmt_id(&mut self) -> Result<StmtId> {
    let stmt = self.guard(|parser| parser.parse_select_stmt())?;
    Ok(self.arena.push_stmt(Stmt::Select(stmt)))
  }

  /// Parses `WITH ...`, a set expression and the trailing query clauses.
  fn parse_select_stmt(&mut self) -> Result<SelectStmt> {
    let start = self.cur.span.start();
    let with = if self.is_kw(word::WITH) {
      let with_start = self.cur.span.start();
      self.bump()?;
      Some(self.parse_with(with_start)?)
    } else {
      None
    };
    self.parse_select_after_with(with, start)
  }

  /// Parses the query body once a `WITH` clause has been consumed.
  pub(crate) fn parse_select_after_with(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<SelectStmt> {
    let body = self.parse_set_expr(0)?;
    let mut order_li = NodeList::EMPTY;
    if self.eat_kw(word::ORDER)? {
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
    }
    let mut limit = None;
    let mut offset = None;
    let mut fetch = None;
    let mut locking_li: SmallVec<[NodeId; 2]> = SmallVec::new();
    loop {
      if self.eat_kw(word::LIMIT)? {
        limit = Some(if self.eat_kw(word::ALL)? {
          Limit::All
        } else {
          Limit::Expr(self.parse_expr()?)
        });
      } else if self.eat_kw(word::OFFSET)? {
        offset = Some(self.parse_expr()?);
        let _ = self.eat_kw(word::ROW)?;
        let _ = self.eat_kw(word::ROWS)?;
      } else if self.is_kw(word::FETCH) {
        fetch = Some(self.parse_fetch()?);
      } else if self.is_kw(word::FOR) {
        locking_li.push(self.parse_locking()?);
      } else {
        break;
      }
    }
    Ok(SelectStmt {
      with,
      body,
      order_li,
      limit,
      offset,
      fetch,
      locking_li: self.arena.push_list(locking_li),
      span: self.span_from(start),
    })
  }

  /// Parses a `WITH [RECURSIVE]` list.
  pub(crate) fn parse_with(&mut self, start: u32) -> Result<WithClause> {
    let recursive = self.eat_kw(word::RECURSIVE)?;
    let mut cte_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let cte_start = self.cur.span.start();
      let name = self.parse_ident()?;
      let mut column_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      if self.eat_tag(Tag::LParen)? {
        loop {
          let column = self.parse_ident()?;
          column_li.push(self.arena.push_ident(column));
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      self.expect_kw(word::AS)?;
      let materialized = if self.eat_kw(word::NOT)? {
        self.expect_kw(word::MATERIALIZED)?;
        Some(false)
      } else if self.eat_kw(word::MATERIALIZED)? {
        Some(true)
      } else {
        None
      };
      self.expect_tag(Tag::LParen)?;
      let query = self.parse_stmt()?;
      self.expect_tag(Tag::RParen)?;
      self.parse_cte_search_cycle()?;
      let column_li = self.arena.push_list(column_li);
      cte_li.push(self.arena.push(Node::Cte(Cte {
        name,
        column_li,
        materialized,
        query,
        span: self.span_from(cte_start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(WithClause {
      recursive,
      cte_li: self.arena.push_list(cte_li),
      span: self.span_from(start),
    })
  }

  /// Parses optional `SEARCH` and `CYCLE` clauses after a recursive CTE.
  fn parse_cte_search_cycle(&mut self) -> Result<()> {
    while self.is_kw(word::SEARCH) || self.is_kw(word::CYCLE) {
      if self.eat_kw(word::SEARCH)? {
        if !self.eat_word(word::DEPTH)? {
          self.expect_word(word::BREADTH)?;
        }
        self.expect_kw(word::FIRST)?;
        self.expect_kw(word::BY)?;
        while !self.is_kw(word::SET) && !self.at_stmt_end() {
          self.bump()?;
        }
        self.expect_kw(word::SET)?;
        let _ = self.parse_name()?;
      } else {
        self.expect_kw(word::CYCLE)?;
        while !self.is_kw(word::SET) && !self.at_stmt_end() {
          self.bump()?;
        }
        self.expect_kw(word::SET)?;
        let _ = self.parse_ident_any()?;
        if self.eat_word(word::TO)? {
          let _ = self.parse_literal()?;
        }
        if self.eat_kw(word::DEFAULT)? {
          let _ = self.parse_literal()?;
        }
        self.expect_word(word::USING)?;
        let _ = self.parse_name()?;
      }
    }
    Ok(())
  }

  /// Parses a set expression, with `INTERSECT` binding tighter than the rest.
  fn parse_set_expr(&mut self, min_bp: u8) -> Result<NodeId> {
    let start = self.cur.span.start();
    let mut left = self.parse_set_primary()?;
    loop {
      let (op, bp) = if self.is_kw(word::UNION) {
        (SetOp::Union, 1)
      } else if self.is_kw(word::EXCEPT) {
        (SetOp::Except, 1)
      } else if self.is_kw(word::INTERSECT) {
        (SetOp::Intersect, 2)
      } else {
        break;
      };
      if bp < min_bp {
        break;
      }
      self.bump()?;
      let all = if self.eat_kw(word::ALL)? {
        true
      } else {
        self.eat_kw(word::DISTINCT)?;
        false
      };
      let right = self.parse_set_expr(bp + 1)?;
      left = self.arena.push(Node::SetExpr(SetExpr::SetOp {
        op,
        all,
        left,
        right,
        span: self.span_from(start),
      }));
    }
    Ok(left)
  }

  /// Parses one set-expression operand.
  fn parse_set_primary(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    if self.eat_tag(Tag::LParen)? {
      let query = self.parse_select_stmt_id()?;
      self.expect_tag(Tag::RParen)?;
      return Ok(self.arena.push(Node::SetExpr(SetExpr::Paren {
        query,
        span: self.span_from(start),
      })));
    }
    if self.eat_kw(word::VALUES)? {
      return self.parse_value(start);
    }
    if self.is_kw(word::SELECT) {
      let core = self.parse_select_core()?;
      return Ok(self.arena.push(Node::SetExpr(SetExpr::Select(core))));
    }
    if self.is_kw(word::TABLE) {
      let core = self.parse_table_core(start)?;
      return Ok(self.arena.push(Node::SetExpr(SetExpr::Select(core))));
    }
    Err(self.unexpected())
  }

  /// Parses `TABLE [ONLY] name` as a `SELECT * FROM name` core.
  fn parse_table_core(&mut self, start: u32) -> Result<SelectCore> {
    self.expect_kw(word::TABLE)?;
    self.eat_kw(word::ONLY)?;
    let relation = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let from_node = self.arena.push(Node::From(FromItem {
      kind: FromKind::Relation(relation),
      alias: None,
      lateral: false,
      with_ordinality: false,
      span: self.span_from(start),
    }));
    let star_span = self.cur.span;
    let star = self.arena.push(Node::Star(star_span));
    let field_li = self.arena.push_list([star]);
    let target = self.arena.push_expr(Expr::ColumnRef {
      field_li,
      span: star_span,
    });
    let wrapped = self.arena.push(Node::Target(SelectTarget {
      expr: target,
      alias: None,
      span: star_span,
    }));
    let target_li = self.arena.push_list([wrapped]);
    let from_li = self.arena.push_list([from_node]);
    Ok(SelectCore {
      distinct: Distinct::All,
      target_li,
      into: None,
      from_li,
      where_clause: None,
      group_li: NodeList::EMPTY,
      group_distinct: false,
      having: None,
      window_li: NodeList::EMPTY,
      qualify: None,
      span: self.span_from(start),
    })
  }

  /// Parses `(row), (row), ...` after `VALUES`.
  fn parse_value(&mut self, start: u32) -> Result<NodeId> {
    let mut row_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let row_start = self.cur.span.start();
      self.expect_tag(Tag::LParen)?;
      let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
      if !self.eat_tag(Tag::RParen)? {
        loop {
          element_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      let element_li = self.arena.push_list(element_li);
      let row = self.arena.push_expr(Expr::Row {
        element_li,
        span: self.span_from(row_start),
      });
      row_li.push(row.node());
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    let row_li = self.arena.push_list(row_li);
    Ok(self.arena.push(Node::SetExpr(SetExpr::Values {
      row_li,
      span: self.span_from(start),
    })))
  }

  /// Parses one `SELECT` core.
  fn parse_select_core(&mut self) -> Result<SelectCore> {
    let start = self.cur.span.start();
    self.expect_kw(word::SELECT)?;
    let distinct = if self.eat_kw(word::DISTINCT)? {
      if self.eat_kw(word::ON)? {
        self.expect_tag(Tag::LParen)?;
        let mut expr_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        loop {
          expr_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
        Distinct::On(self.arena.push_list(expr_li))
      } else {
        Distinct::Distinct
      }
    } else {
      self.eat_kw(word::ALL)?;
      Distinct::All
    };
    let target_li = if self.at_select_target_end() {
      NodeList::EMPTY
    } else {
      self.parse_target_li()?
    };
    let into = if self.eat_kw(word::INTO)? {
      self.eat_word(word::TEMP)?;
      self.eat_word(word::TEMPORARY)?;
      self.eat_word(word::UNLOGGED)?;
      self.eat_word(word::TABLE)?;
      Some(self.parse_name()?)
    } else {
      None
    };
    let from_li = if self.eat_kw(word::FROM)? {
      self.parse_from_list()?
    } else {
      NodeList::EMPTY
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let mut group_li = NodeList::EMPTY;
    let mut group_distinct = false;
    if self.eat_kw(word::GROUP)? {
      self.expect_kw(word::BY)?;
      group_distinct = if self.eat_kw(word::DISTINCT)? {
        true
      } else {
        self.eat_kw(word::ALL)?;
        false
      };
      group_li = self.parse_group_by()?;
    }
    let having = if self.eat_kw(word::HAVING)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let window_li = if self.eat_kw(word::WINDOW)? {
      self.parse_window_clause()?
    } else {
      NodeList::EMPTY
    };
    let qualify = if self.is_soft_kw(word::QUALIFY) {
      self.bump()?;
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(SelectCore {
      distinct,
      target_li,
      into,
      from_li,
      where_clause,
      group_li,
      group_distinct,
      having,
      window_li,
      qualify,
      span: self.span_from(start),
    })
  }

  /// Whether the current token cannot start an output column.
  fn at_select_target_end(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::FROM
        | word::INTO
        | word::WHERE
        | word::GROUP
        | word::HAVING
        | word::WINDOW
        | word::ORDER
        | word::LIMIT
        | word::OFFSET
        | word::FETCH
        | word::FOR
        | word::UNION
        | word::INTERSECT
        | word::EXCEPT
        | word::RETURNING
    ) || matches!(self.tag(), Tag::Semicolon | Tag::Eof | Tag::RParen)
  }

  /// Parses a comma-separated target list.
  pub(crate) fn parse_target_li(&mut self) -> Result<NodeList> {
    let mut target_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      target_li.push(self.parse_target()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(target_li))
  }

  /// Parses one output column.
  fn parse_target(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let expr = if self.tag() == Tag::Star {
      let star_span = self.cur.span;
      self.bump()?;
      let star = self.arena.push(Node::Star(star_span));
      let field_li = self.arena.push_list([star]);
      self.arena.push_expr(Expr::ColumnRef {
        field_li,
        span: star_span,
      })
    } else {
      self.parse_expr()?
    };
    let alias = if self.eat_kw(word::AS)? {
      Some(self.parse_col_label()?)
    } else {
      self.parse_bare_label()?
    };
    Ok(self.arena.push(Node::Target(SelectTarget {
      expr,
      alias,
      span: self.span_from(start),
    })))
  }

  /// Parses a comma-separated `FROM` list.
  pub(crate) fn parse_from_list(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_from_item()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses one `FROM` item and its join chain.
  pub(crate) fn parse_from_item(&mut self) -> Result<NodeId> {
    self.guard(|parser| parser.parse_from_item_inner())
  }

  /// Parses a `FROM` item below the depth guard.
  fn parse_from_item_inner(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let left = self.parse_from_primary()?;
    self.parse_join_chain(start, left)
  }

  /// Whether the current token begins another join.
  fn starts_join(&self) -> bool {
    self.is_kw(word::JOIN)
      || self.is_kw(word::INNER)
      || self.is_kw(word::CROSS)
      || self.is_kw(word::LEFT)
      || self.is_kw(word::RIGHT)
      || self.is_kw(word::FULL)
      || self.is_kw(word::NATURAL)
  }

  /// Parses the join chain rooted at `left`.
  ///
  /// `a JOIN b JOIN c ON inner ON outer` binds right, so an inner join chain
  /// becomes the right operand before the outer `ON` is consumed.
  fn parse_join_chain(&mut self, start: u32, mut left: NodeId) -> Result<NodeId> {
    while self.starts_join() {
      let join_start = self.arena.node(left).span().start();
      let natural = self.eat_kw(word::NATURAL)?;
      let kind = if self.eat_kw(word::JOIN)? {
        JoinKind::Inner
      } else if self.eat_kw(word::INNER)? {
        self.expect_kw(word::JOIN)?;
        JoinKind::Inner
      } else if self.eat_kw(word::CROSS)? {
        self.expect_kw(word::JOIN)?;
        JoinKind::Cross
      } else if self.eat_kw(word::LEFT)? {
        self.eat_kw(word::OUTER)?;
        self.expect_kw(word::JOIN)?;
        JoinKind::Left
      } else if self.eat_kw(word::RIGHT)? {
        self.eat_kw(word::OUTER)?;
        self.expect_kw(word::JOIN)?;
        JoinKind::Right
      } else if self.eat_kw(word::FULL)? {
        self.eat_kw(word::OUTER)?;
        self.expect_kw(word::JOIN)?;
        JoinKind::Full
      } else {
        return Err(self.unexpected());
      };
      let mut right = self.parse_from_primary()?;
      if !natural && !matches!(kind, JoinKind::Cross) && self.starts_join() {
        let right_start = self.arena.node(right).span().start();
        right = self.parse_join_chain(right_start, right)?;
      }
      let on = if self.eat_kw(word::ON)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      let mut using_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      if self.eat_kw(word::USING)? {
        self.expect_tag(Tag::LParen)?;
        loop {
          let column = self.parse_ident()?;
          using_li.push(self.arena.push_ident(column));
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      let using_li = self.arena.push_list(using_li);
      let join = self.arena.push(Node::Join(Join {
        kind,
        natural,
        left,
        right,
        on,
        using_li,
        span: self.span_from(join_start),
      }));
      let alias = self.parse_alias_opt()?;
      left = self.arena.push(Node::From(FromItem {
        kind: FromKind::Join(join),
        alias,
        lateral: false,
        with_ordinality: false,
        span: self.span_from(start),
      }));
    }
    Ok(left)
  }

  /// Parses one `FROM` item without a following join.
  fn parse_from_primary(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let lateral = self.eat_kw(word::LATERAL)?;
    let mut with_ordinality = false;
    let kind = if self.eat_tag(Tag::LParen)? {
      if self.starts_query() || self.tag() == Tag::LParen {
        let save = self.snapshot();
        let attempt = self.parse_select_stmt_id().and_then(|query| {
          self.expect_tag(Tag::RParen)?;
          Ok(query)
        });
        match attempt {
          Ok(query) => FromKind::Subquery(query),
          Err(error) if !matches!(error.kind, ErrorKind::Limit) => {
            self.restore(save)?;
            let inner = self.parse_from_item()?;
            self.expect_tag(Tag::RParen)?;
            FromKind::Paren(inner)
          }
          Err(error) => return Err(error),
        }
      } else {
        let inner = self.parse_from_item()?;
        self.expect_tag(Tag::RParen)?;
        FromKind::Paren(inner)
      }
    } else if self.is_kw(word::ROWS) && self.peek_is_kw(word::FROM)? {
      self.bump()?;
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let mut func_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      loop {
        func_li.push(self.parse_expr()?.node());
        let _ = self.parse_alias_opt()?;
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
      if self.eat_kw(word::WITH)? {
        self.expect_word(word::ORDINALITY)?;
        with_ordinality = true;
      }
      FromKind::RowsFrom(self.arena.push_list(func_li))
    } else if self.is_kw(word::VALUES) {
      self.bump()?;
      FromKind::Values(self.parse_value(start)?)
    } else if self.starts_special_from_expr()
      || ((self.tag() == Tag::Ident || self.tag() == Tag::Keyword) && self.peek_is(Tag::LParen)?)
    {
      FromKind::Function(self.parse_expr()?)
    } else {
      let save = self.snapshot();
      self.eat_kw(word::ONLY)?;
      let relation = self.parse_name()?;
      if self.tag() == Tag::LParen {
        self.restore(save)?;
        FromKind::Function(self.parse_expr()?)
      } else {
        let _ = self.eat_tag(Tag::Star)?;
        FromKind::Relation(relation)
      }
    };
    if matches!(&kind, FromKind::Function(_)) && !with_ordinality && self.eat_kw(word::WITH)? {
      self.expect_word(word::ORDINALITY)?;
      with_ordinality = true;
    }
    let alias = self.parse_alias_opt()?;
    if self.eat_word(word::TABLESAMPLE)? {
      let _ = self.parse_name_any()?;
      self.skip_balanced_paren()?;
      if self.eat_word(word::REPEATABLE)? {
        self.skip_balanced_paren()?;
      }
    }
    Ok(self.arena.push(Node::From(FromItem {
      kind,
      alias,
      lateral,
      with_ordinality,
      span: self.span_from(start),
    })))
  }

  /// Whether the current token starts a special expression usable as a
  /// `FROM` function item, such as `COLLATION FOR (...)` or `CURRENT_DATE`.
  fn starts_special_from_expr(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::COLLATION
        | word::CURRENT_DATE
        | word::CURRENT_TIME
        | word::CURRENT_TIMESTAMP
        | word::LOCALTIME
        | word::LOCALTIMESTAMP
        | word::DATE
        | word::TIME
        | word::TIMESTAMP
        | word::INTERVAL
        | word::CURRENT_CATALOG
        | word::CURRENT_ROLE
        | word::CURRENT_SCHEMA
        | word::CURRENT_USER
        | word::SESSION_USER
        | word::SYSTEM_USER
        | word::USER
    )
  }

  /// Parses an optional alias for DML targets, rejecting clause keywords.
  ///
  /// PostgreSQL forbids a column list on a DML target alias, so `INSERT INTO
  /// t AS alias (b, a)` must keep `(b, a)` for the INSERT column list.
  pub(crate) fn parse_dml_alias(&mut self) -> Result<Option<Alias<'a>>> {
    let start = self.cur.span.start();
    let name = if self.eat_kw(word::AS)? {
      Some(self.parse_col_label()?)
    } else if self.tag() == Tag::Ident {
      Some(self.parse_ident()?)
    } else if self.tag() == Tag::Keyword && !self.is_dml_clause_keyword() {
      Some(self.parse_ident_any()?)
    } else {
      None
    };
    Ok(name.map(|name| Alias {
      name,
      column_li: NodeList::EMPTY,
      span: self.span_from(start),
    }))
  }

  /// Whether the current keyword starts a DML clause instead of an alias.
  fn is_dml_clause_keyword(&self) -> bool {
    matches!(
      self.current_word().as_deref(),
      Some(
        "set"
          | "values"
          | "default"
          | "overriding"
          | "using"
          | "on"
          | "where"
          | "returning"
          | "from"
          | "select"
          | "with"
          | "table"
      )
    )
  }

  /// Parses an optional table alias.
  pub(crate) fn parse_alias_opt(&mut self) -> Result<Option<Alias<'a>>> {
    let start = self.cur.span.start();
    let as_kw = self.eat_kw(word::AS)?;
    let name = if as_kw {
      if self.tag() == Tag::LParen {
        None
      } else {
        Some(self.parse_col_label()?)
      }
    } else if self.is_soft_kw(word::QUALIFY) {
      None
    } else if matches!(self.tag(), Tag::Ident) || self.keyword_info().is_some_and(|i| i.is_col_id())
    {
      Some(self.parse_ident()?)
    } else {
      None
    };
    let name = match name {
      Some(name) => name,
      None if as_kw && self.tag() == Tag::LParen => Ident {
        name: LocalHipStr::borrowed(""),
        quoted: false,
        span: self.cur.span,
      },
      None => return Ok(None),
    };
    let column_li = self.parse_alias_column_li()?;
    Ok(Some(Alias {
      name,
      column_li,
      span: self.span_from(start),
    }))
  }

  /// Parses an optional `(name [type], ...)` alias column list.
  fn parse_alias_column_li(&mut self) -> Result<NodeList> {
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    let mut column_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.eat_tag(Tag::RParen)? {
        break;
      }
      let column = self.parse_ident_any()?;
      column_li.push(self.arena.push_ident(column));
      if !matches!(self.tag(), Tag::Comma | Tag::RParen) {
        let _ = self.parse_type_name()?;
      }
      if !self.eat_tag(Tag::Comma)? {
        self.expect_tag(Tag::RParen)?;
        break;
      }
    }
    Ok(self.arena.push_list(column_li))
  }

  /// Parses a `GROUP BY` element list.
  fn parse_group_by(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_grouping_element(false)?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses one grouping element, including `ROLLUP`, `CUBE` and `GROUPING SETS`.
  ///
  /// `nested` distinguishes the set syntax inside those clauses, where
  /// parentheses group columns, from top-level expressions such as
  /// `GROUP BY (a)::text` or the row constructor `GROUP BY (a, b)`.
  fn parse_grouping_element(&mut self, nested: bool) -> Result<NodeId> {
    self.guard(|parser| parser.parse_grouping_element_inner(nested))
  }

  /// Parses one grouping element below the depth guard.
  fn parse_grouping_element_inner(&mut self, nested: bool) -> Result<NodeId> {
    let start = self.cur.span.start();
    if self.tag() == Tag::LParen {
      if nested {
        self.bump()?;
        if self.eat_tag(Tag::RParen)? {
          return Ok(
            self
              .arena
              .push(Node::Grouping(GroupingSet::Empty(self.span_from(start)))),
          );
        }
        let first = self.parse_grouping_element(true)?;
        if !self.eat_tag(Tag::Comma)? {
          self.expect_tag(Tag::RParen)?;
          return Ok(first);
        }
        let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        item_li.push(first);
        loop {
          item_li.push(self.parse_grouping_element(true)?);
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
        let item_li = self.arena.push_list(item_li);
        return Ok(self.arena.push(Node::Grouping(GroupingSet::SetList {
          item_li,
          span: self.span_from(start),
        })));
      }
      if self.peek_is(Tag::RParen)? {
        self.bump()?;
        self.bump()?;
        return Ok(
          self
            .arena
            .push(Node::Grouping(GroupingSet::Empty(self.span_from(start)))),
        );
      }
    }
    if self.is_kw(word::ROLLUP) && self.peek_is(Tag::LParen)? {
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::Rollup {
        item_li,
        span: self.span_from(start),
      })));
    }
    if self.is_kw(word::CUBE) && self.peek_is(Tag::LParen)? {
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::Cube {
        item_li,
        span: self.span_from(start),
      })));
    }
    if self.is_kw(word::GROUPING) && self.peek_is_kw(word::SETS)? {
      self.bump()?;
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::SetList {
        item_li,
        span: self.span_from(start),
      })));
    }
    let expr = self.parse_expr()?;
    Ok(self.arena.push(Node::Grouping(GroupingSet::Expr {
      expr,
      span: self.span_from(start),
    })))
  }

  /// Parses grouping elements up to and including `)`.
  fn parse_grouping_list(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_grouping_element(true)?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(item_li))
  }

  /// Parses a `WINDOW name AS (spec), ...` list.
  fn parse_window_clause(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let start = self.cur.span.start();
      let name = self.parse_ident()?;
      self.expect_kw(word::AS)?;
      self.expect_tag(Tag::LParen)?;
      let mut window = self.parse_window_body(start)?;
      window.name = Some(name);
      item_li.push(self.arena.push(Node::Window(window)));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses a window body after `(`, consuming the closing `)`.
  pub(crate) fn parse_window_body(&mut self, start: u32) -> Result<WindowDef<'a>> {
    let base = if self.tag() == Tag::Ident {
      Some(self.parse_ident()?)
    } else {
      None
    };
    let mut partition_li = NodeList::EMPTY;
    if self.eat_kw(word::PARTITION)? {
      self.expect_kw(word::BY)?;
      let mut expr_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      loop {
        expr_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      partition_li = self.arena.push_list(expr_li);
    }
    let mut order_li = NodeList::EMPTY;
    if self.eat_kw(word::ORDER)? {
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
    }
    let frame = if self.is_kw(word::ROWS) || self.is_kw(word::RANGE) || self.is_kw(word::GROUPS) {
      Some(self.parse_frame()?)
    } else {
      None
    };
    self.expect_tag(Tag::RParen)?;
    Ok(WindowDef {
      name: None,
      base,
      partition_li,
      order_li,
      frame,
      span: self.span_from(start),
    })
  }

  /// Parses a window frame clause.
  fn parse_frame(&mut self) -> Result<FrameClause> {
    let unit = if self.eat_kw(word::ROWS)? {
      FrameUnit::Rows
    } else if self.eat_kw(word::RANGE)? {
      FrameUnit::Range
    } else {
      self.expect_kw(word::GROUPS)?;
      FrameUnit::Groups
    };
    let (start, end) = if self.eat_kw(word::BETWEEN)? {
      let start = self.parse_frame_bound()?;
      self.expect_kw(word::AND)?;
      let end = self.parse_frame_bound()?;
      (start, Some(end))
    } else {
      (self.parse_frame_bound()?, None)
    };
    let exclusion = if self.eat_kw(word::EXCLUDE)? {
      if self.eat_kw(word::CURRENT)? {
        self.expect_kw(word::ROW)?;
        FrameExclusion::CurrentRow
      } else if self.eat_kw(word::GROUP)? {
        FrameExclusion::Group
      } else if self.eat_kw(word::TIES)? {
        FrameExclusion::Ties
      } else {
        self.expect_kw(word::NO)?;
        self.expect_kw(word::OTHERS)?;
        FrameExclusion::NoOthers
      }
    } else {
      FrameExclusion::NoOthers
    };
    Ok(FrameClause {
      unit,
      start,
      end,
      exclusion,
    })
  }

  /// Parses one window frame bound.
  fn parse_frame_bound(&mut self) -> Result<FrameBound> {
    if self.eat_kw(word::UNBOUNDED)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_kw(word::PRECEDING)? {
        return Ok(FrameBound::UnboundedPreceding);
      }
      self.expect_kw(word::FOLLOWING)?;
      return Ok(FrameBound::UnboundedFollowing);
    }
    if self.eat_kw(word::CURRENT)? {
      self.expect_kw(word::ROW)?;
      return Ok(FrameBound::CurrentRow);
    }
    let expr = self.parse_expr()?;
    if self.eat_kw(word::PRECEDING)? {
      Ok(FrameBound::Preceding(Some(expr)))
    } else {
      self.expect_kw(word::FOLLOWING)?;
      Ok(FrameBound::Following(Some(expr)))
    }
  }

  /// Parses an `ORDER BY` list.
  pub(crate) fn parse_order_by(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let start = self.cur.span.start();
      let expr = self.parse_expr()?;
      let using_op = if self.eat_kw(word::USING)? {
        Some(self.take_using_operator()?)
      } else {
        None
      };
      let dir = if using_op.is_some() {
        SortDir::Default
      } else if self.eat_kw(word::ASC)? {
        SortDir::Asc
      } else if self.eat_kw(word::DESC)? {
        SortDir::Desc
      } else {
        SortDir::Default
      };
      let nulls = if self.eat_kw(word::NULLS)? {
        if self.eat_kw(word::FIRST)? {
          NullOrder::First
        } else {
          self.expect_kw(word::LAST)?;
          NullOrder::Last
        }
      } else {
        NullOrder::Default
      };
      item_li.push(self.arena.push(Node::OrderBy(OrderByItem {
        expr,
        dir,
        nulls,
        using_op,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Takes the operator after `ORDER BY ... USING`.
  fn take_using_operator(&mut self) -> Result<LocalHipStr<'a>> {
    let op = match &self.cur.kind {
      TokenKind::Operator(text) => Some(*text),
      TokenKind::Eq => Some("="),
      TokenKind::Lt => Some("<"),
      TokenKind::Gt => Some(">"),
      TokenKind::LessEquals => Some("<="),
      TokenKind::GreaterEquals => Some(">="),
      TokenKind::NotEquals => Some("<>"),
      TokenKind::Plus => Some("+"),
      TokenKind::Minus => Some("-"),
      TokenKind::Star => Some("*"),
      TokenKind::Slash => Some("/"),
      TokenKind::Percent => Some("%"),
      TokenKind::Caret => Some("^"),
      _ => None,
    };
    let Some(op) = op else {
      return Err(self.unexpected());
    };
    self.bump()?;
    Ok(LocalHipStr::borrowed(op))
  }

  /// Parses a `FETCH FIRST/NEXT` clause.
  fn parse_fetch(&mut self) -> Result<FetchClause> {
    let start = self.cur.span.start();
    self.expect_kw(word::FETCH)?;
    if !self.eat_kw(word::FIRST)? {
      self.expect_kw(word::NEXT)?;
    }
    let count = if self.is_kw(word::ROW)
      || self.is_kw(word::ROWS)
      || self.is_kw(word::ONLY)
      || self.is_kw(word::WITH)
    {
      None
    } else {
      Some(self.parse_expr()?)
    };
    if !self.eat_kw(word::ROW)? {
      self.expect_kw(word::ROWS)?;
    }
    let with_ties = if self.eat_kw(word::WITH)? {
      self.expect_kw(word::TIES)?;
      true
    } else {
      self.expect_kw(word::ONLY)?;
      false
    };
    Ok(FetchClause {
      count,
      with_ties,
      span: self.span_from(start),
    })
  }

  /// Parses the `FOR UPDATE/SHARE` strength shared by locking clauses and
  /// `ON CONFLICT DO SELECT`.
  pub(crate) fn parse_lock_strength(&mut self) -> Result<LockStrength> {
    self.expect_kw(word::FOR)?;
    if self.eat_kw(word::UPDATE)? {
      Ok(LockStrength::Update)
    } else if self.eat_kw(word::NO)? {
      self.expect_kw(word::KEY)?;
      self.expect_kw(word::UPDATE)?;
      Ok(LockStrength::NoKeyUpdate)
    } else if self.eat_kw(word::SHARE)? {
      Ok(LockStrength::Share)
    } else if self.eat_kw(word::KEY)? {
      self.expect_kw(word::SHARE)?;
      Ok(LockStrength::KeyShare)
    } else {
      Err(self.unexpected())
    }
  }

  /// Parses one `FOR UPDATE/SHARE` clause.
  pub(crate) fn parse_locking(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let strength = self.parse_lock_strength()?;
    let mut of_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_kw(word::OF)? {
      loop {
        let name_start = self.cur.span.start();
        let part_li = self.parse_name()?;
        let span = self.span_from(name_start);
        of_li.push(self.arena.push(Node::Name { part_li, span }));
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
    }
    let wait = if self.eat_kw(word::NOWAIT)? {
      LockWait::NoWait
    } else if self.eat_kw(word::SKIP)? {
      self.expect_kw(word::LOCKED)?;
      LockWait::SkipLocked
    } else {
      LockWait::Block
    };
    let of_li = self.arena.push_list(of_li);
    Ok(self.arena.push(Node::Locking(LockingClause {
      strength,
      wait,
      of_li,
      span: self.span_from(start),
    })))
  }
}
