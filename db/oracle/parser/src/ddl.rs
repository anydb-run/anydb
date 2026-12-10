//! Oracle DDL lowering for the statement families the shared IR models.
//!
//! `CREATE SEQUENCE` maps to [`DdlAction::CreateSequence`]. `CREATE [PUBLIC]
//! SYNONYM` has no shared node, so it lowers to a pass-through view over the
//! target: a synonym is a name for another object, and the view preserves that
//! resolution without inventing a private IR type.
//!
//! `COMMENT ON` is validated but emits no statement because the shared
//! statement set has no catalog-comment variant; this mirrors how the MariaDB
//! front end treats session statements that have no IR node.

use anydb_sql_ir::{
  DdlAction, DdlStmt, Error as IrError, FromItem, Ident, IrExpr, IrStmt, ObjectName, QueryStmt,
  Result as IrResult, SelectCore, SelectItem, SequenceDef, SetExpr, ViewDef,
};

use crate::stmt::Parser;

/// Parses one DDL statement and returns every IR statement it produces.
pub(crate) fn parse_ddl(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  if parser.at_word("CREATE") {
    return parse_create(parser);
  }
  if parser.at_word("COMMENT") {
    return parse_comment(parser);
  }
  Err(IrError::Unsupported("Oracle DDL statement".into()))
}

/// Parses a `CREATE` statement.
fn parse_create(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  parser.expect_word("CREATE")?;
  let or_replace = if parser.eat_word("OR") {
    parser.expect_word("REPLACE")?;
    true
  } else {
    false
  };
  let public = parser.eat_word("PUBLIC");
  if parser.eat_word("SEQUENCE") {
    if or_replace || public {
      return parser.error("invalid sequence modifier");
    }
    let name = parser.object_name()?;
    let def = parse_sequence(parser)?;
    return Ok(vec![ddl(DdlAction::CreateSequence {
      name,
      def: Box::new(def),
      if_not_exists: false,
    })]);
  }
  if parser.eat_word("SYNONYM") {
    let name = qualify_public(parser.object_name()?, public);
    parser.expect_word("FOR")?;
    let target = parser.object_name()?;
    return Ok(vec![synonym_view(name, target, or_replace)]);
  }
  Err(IrError::Unsupported("CREATE statement".into()))
}

/// Marks a public synonym with a `PUBLIC` namespace qualifier.
///
/// The shared IR has no synonym node, so the public/private distinction is
/// carried by the qualifier of the pass-through view.
fn qualify_public(mut name: ObjectName, public: bool) -> ObjectName {
  if public {
    name.part_li.insert(0, Ident::new("PUBLIC"));
  }
  name
}

/// Parses Oracle sequence options.
fn parse_sequence(parser: &mut Parser<'_>) -> IrResult<SequenceDef> {
  let mut def = SequenceDef::default();
  while !parser.at_eof() {
    if parser.eat_word("START") {
      parser.eat_word("WITH");
      def.start = parser.signed_integer()?;
    } else if parser.eat_word("INCREMENT") {
      parser.eat_word("BY");
      def.increment = parser.signed_integer()?;
    } else if parser.eat_word("MINVALUE") {
      def.min_value = Some(parser.signed_integer()?);
    } else if parser.eat_word("MAXVALUE") {
      def.max_value = Some(parser.signed_integer()?);
    } else if parser.eat_word("NOMINVALUE") {
      def.min_value = None;
    } else if parser.eat_word("NOMAXVALUE") {
      def.max_value = None;
    } else if parser.eat_word("CYCLE") {
      def.cycle = true;
    } else if parser.eat_word("NOCYCLE") {
      def.cycle = false;
    } else if parser.eat_word("CACHE") {
      let _ = parser.signed_integer()?;
    } else if parser.eat_word("NOCACHE") {
      // Cache sizing is session tuning the shared IR does not carry.
    } else if parser.eat_word("ORDER") || parser.eat_word("NOORDER") {
      // Sequence ordering has no shared IR option.
    } else {
      return parser.error("unexpected sequence option");
    }
  }
  Ok(def)
}

/// Validates `COMMENT ON TABLE|COLUMN ... IS '...'`.
fn parse_comment(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  parser.expect_word("COMMENT")?;
  parser.expect_word("ON")?;
  if !parser.eat_word("TABLE") && !parser.eat_word("COLUMN") {
    return parser.error("expected TABLE or COLUMN after COMMENT ON");
  }
  let _ = parser.object_name()?;
  parser.expect_word("IS")?;
  let _ = parser.string()?;
  Ok(Vec::new())
}

/// Lowers a synonym to a pass-through view over its target object.
fn synonym_view(name: ObjectName, target: ObjectName, or_replace: bool) -> IrStmt {
  let core = SelectCore {
    distinct: false,
    item_li: vec![SelectItem {
      expr: IrExpr::Star,
      alias: None,
    }],
    from_li: vec![FromItem::Table {
      name: target,
      alias: None,
    }],
    where_clause: None,
    group_by_li: Vec::new(),
    having: None,
  };
  let query = QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(core)),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  };
  ddl(DdlAction::CreateView {
    name,
    def: Box::new(ViewDef {
      query: Box::new(query),
      column_li: Vec::new(),
      or_replace,
    }),
    if_not_exists: false,
  })
}

/// Wraps one DDL action into a statement.
fn ddl(action: DdlAction) -> IrStmt {
  IrStmt::Ddl(Box::new(DdlStmt { action }))
}
