use core::num::NonZeroU32;

use anydb_base::{LockStrength, LockWait};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{
  Assignment, BinaryOp, ColumnDef, ConflictAction, ConflictClause, ConflictTarget, ConstraintKind,
  Cte, DdlAction, DdlStmt, DeleteStmt, FromItem, Ident, IndexColumn, IndexDef, InsertSource,
  InsertStmt, IrExpr, IrStmt, IsolationLevel, JoinCondition, JoinKind, LockingClause, MergeAction,
  MergeMatch, MergeSource, MergeStmt, MergeWhen, NullOrder, ObjectName, OrderByItem, ParamRef,
  QueryStmt, SelectCore, SelectItem, SetExpr, ShowTarget, SortDir, TableConstraint, TableDef,
  TableRef, TxnStmt, TypeMod, TypeName, UpdateStmt, WhenClause, WithClause,
};
use hipstr::LocalHipStr;

fn column(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn equal(left: IrExpr, right: IrExpr) -> IrExpr {
  IrExpr::Binary {
    op: BinaryOp::Eq,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn item(name: &str) -> SelectItem {
  SelectItem {
    expr: column(name),
    alias: None,
  }
}

fn core(item_li: Vec<SelectItem>, from_li: Vec<FromItem>) -> SetExpr {
  SetExpr::Select(Box::new(SelectCore {
    item_li,
    from_li,
    ..SelectCore::default()
  }))
}

#[test]
fn query_keeps_cte_join_filter_and_ordering() {
  let cte = Cte {
    name: Ident::new("recent"),
    column_li: vec![Ident::new("id")],
    query: Box::new(IrStmt::Select(Box::new(QueryStmt {
      body: core(vec![item("id")], Vec::new()),
      ..QueryStmt::default()
    }))),
    materialized: Some(true),
  };
  let left = FromItem::Table {
    name: ObjectName::simple("orders"),
    alias: Some(Ident::new("o")),
  };
  let right = FromItem::Table {
    name: ObjectName::simple("customers"),
    alias: Some(Ident::new("c")),
  };
  let stmt = QueryStmt {
    with: Some(Box::new(WithClause {
      recursive: true,
      cte_li: vec![cte],
    })),
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: true,
      item_li: vec![item("o_id")],
      from_li: vec![FromItem::Join {
        kind: JoinKind::Left,
        left: Box::new(left),
        right: Box::new(right),
        condition: JoinCondition::On(Box::new(equal(column("o_id"), column("c_id")))),
      }],
      where_clause: Some(Box::new(IrExpr::IsNull {
        expr: Box::new(column("deleted_at")),
        negated: true,
      })),
      group_by_li: vec![column("o_id")],
      having: Some(Box::new(IrExpr::Binary {
        op: BinaryOp::Gt,
        left: Box::new(IrExpr::FuncCall(Box::new(anydb_sql_ir::FuncCall {
          name: ObjectName::simple("count"),
          arg_li: vec![IrExpr::Star],
          distinct: false,
          filter: None,
          order_by_li: Vec::new(),
          over: None,
        }))),
        right: Box::new(IrExpr::Int(3)),
      })),
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: vec![OrderByItem {
      expr: column("o_id"),
      direction: SortDir::Desc,
      null_order: NullOrder::Last,
    }],
    limit: Some(Box::new(IrExpr::Int(10))),
    offset: Some(Box::new(IrExpr::Int(5))),
    locking_li: vec![LockingClause {
      strength: LockStrength::Update,
      of_li: Vec::new(),
      wait: LockWait::SkipLocked,
    }],
  };

  let with = stmt.with.as_deref().expect("WITH clause");
  assert!(with.recursive);
  assert_eq!(with.cte_li[0].materialized, Some(true));
  let SetExpr::Select(body) = &stmt.body else {
    panic!("expected a plain SELECT body");
  };
  assert!(body.distinct);
  match &body.from_li[0] {
    FromItem::Join {
      kind: JoinKind::Left,
      condition: JoinCondition::On(predicate),
      ..
    } => assert!(matches!(
      predicate.as_ref(),
      IrExpr::Binary {
        op: BinaryOp::Eq,
        ..
      }
    )),
    _ => panic!("expected a left join with an ON predicate"),
  }
  assert_eq!(stmt.order_by_li[0].null_order, NullOrder::Last);
  assert_eq!(stmt.limit.as_deref(), Some(&IrExpr::Int(10)));
  assert_eq!(stmt.locking_li[0].wait, LockWait::SkipLocked);
}

#[test]
fn insert_carries_values_conflict_and_returning() {
  let stmt = InsertStmt {
    with: None,
    table: ObjectName::simple("events"),
    alias: None,
    column_li: vec![Ident::new("id"), Ident::new("payload")],
    source: InsertSource::RowList(vec![
      vec![IrExpr::Int(1), IrExpr::Text(LocalHipStr::from("a"))],
      vec![IrExpr::Int(2), IrExpr::Text(LocalHipStr::from("b"))],
    ]),
    on_conflict: Some(ConflictClause {
      target: ConflictTarget::ColumnList {
        column_li: vec![Ident::new("id")],
        where_clause: None,
      },
      action: ConflictAction::DoUpdate {
        set_li: vec![Assignment {
          target: Ident::new("payload"),
          value: column("excluded_payload"),
        }],
        where_clause: None,
      },
    }),
    returning_li: vec![item("id")],
    returning_into_li: Vec::new(),
  };

  match &stmt.source {
    InsertSource::RowList(row_li) => assert_eq!(row_li.len(), 2),
    _ => panic!("expected a VALUES row list"),
  }
  match stmt.on_conflict.as_ref().map(|clause| &clause.action) {
    Some(ConflictAction::DoUpdate { set_li, .. }) => {
      assert_eq!(set_li[0].target.as_str(), "payload");
    }
    _ => panic!("expected DO UPDATE"),
  }
  assert_eq!(stmt.returning_li.len(), 1);
}

#[test]
fn update_and_delete_share_assignment_shape() {
  let assignment = Assignment {
    target: Ident::new("score"),
    value: IrExpr::Binary {
      op: BinaryOp::Add,
      left: Box::new(column("score")),
      right: Box::new(IrExpr::Int(1)),
    },
  };
  let update = UpdateStmt {
    with: None,
    table: ObjectName::simple("users"),
    alias: Some(Ident::new("u")),
    set_li: vec![assignment],
    from_li: Vec::new(),
    where_clause: Some(Box::new(equal(column("id"), IrExpr::Int(7)))),
    returning_li: vec![item("score")],
    returning_into_li: Vec::new(),
  };
  let delete = DeleteStmt {
    with: None,
    table: ObjectName::simple("users"),
    alias: None,
    using_li: Vec::new(),
    where_clause: Some(Box::new(IrExpr::InList {
      expr: Box::new(column("id")),
      item_li: vec![IrExpr::Int(1), IrExpr::Int(2)],
      negated: false,
    })),
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };

  assert_eq!(update.set_li.len(), 1);
  assert_eq!(
    update.where_clause.as_deref(),
    Some(&equal(column("id"), IrExpr::Int(7)))
  );
  assert!(delete.returning_li.is_empty());
  match delete.where_clause.as_deref() {
    Some(IrExpr::InList { item_li, .. }) => assert_eq!(item_li.len(), 2),
    _ => panic!("expected an IN list"),
  }
}

#[test]
fn merge_keeps_match_classes_and_actions() {
  let stmt = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("inventory"),
      alias: Some(Ident::new("i")),
    },
    source: MergeSource::Subquery {
      query: Box::new(QueryStmt {
        body: core(vec![item("sku")], Vec::new()),
        ..QueryStmt::default()
      }),
      alias: Ident::new("s"),
    },
    on: equal(column("i_sku"), column("s_sku")),
    when_li: vec![
      MergeWhen {
        match_kind: MergeMatch::Matched,
        condition: None,
        action: MergeAction::Update {
          set_li: vec![Assignment {
            target: Ident::new("qty"),
            value: column("s_qty"),
          }],
          delete_where: None,
        },
      },
      MergeWhen {
        match_kind: MergeMatch::NotMatchedByTarget,
        condition: Some(Box::new(IrExpr::Bool(true))),
        action: MergeAction::Insert {
          column_li: vec![Ident::new("sku")],
          value_li: vec![column("s_sku")],
        },
      },
    ],
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };

  assert_eq!(stmt.when_li.len(), 2);
  assert_eq!(stmt.when_li[0].match_kind, MergeMatch::Matched);
  match &stmt.when_li[1].action {
    MergeAction::Insert { value_li, .. } => assert_eq!(value_li.len(), 1),
    _ => panic!("expected an insert action"),
  }
}

#[test]
fn ddl_encodes_flags_on_their_variants() {
  let table = TableDef {
    column_li: vec![
      ColumnDef {
        name: Ident::new("founded"),
        type_name: TypeName::new(SqlType::Year),
        nullable: false,
        default: None,
        comment: Some(LocalHipStr::from("founding year")),
      },
      ColumnDef {
        name: Ident::new("payload"),
        type_name: TypeName::new(SqlType::Blob)
          .with_typmod(TypeMod::Length(64))
          .with_array_dim(2),
        nullable: true,
        default: None,
        comment: None,
      },
    ],
    constraint_li: vec![TableConstraint {
      name: Some(Ident::new("pk_company")),
      kind: ConstraintKind::PrimaryKey(vec![Ident::new("founded")]),
    }],
    temporary: false,
  };
  let ddl = DdlStmt {
    action: DdlAction::CreateTable {
      table: ObjectName::simple("company"),
      def: Box::new(table),
      if_not_exists: true,
    },
  };

  match &ddl.action {
    DdlAction::CreateTable {
      def, if_not_exists, ..
    } => {
      assert!(*if_not_exists);
      assert_eq!(def.column_li[0].type_name.sql_type, SqlType::Year);
      assert_eq!(def.column_li[1].type_name.typmod, TypeMod::Length(64));
      assert_eq!(def.column_li[1].type_name.array_dim, 2);
      assert!(!def.column_li[0].nullable);
      assert_eq!(
        def.constraint_li[0].name.as_ref().map(Ident::as_str),
        Some("pk_company")
      );
    }
    _ => panic!("expected CREATE TABLE"),
  }

  let index = IndexDef {
    name: Some(Ident::new("idx_company")),
    table: ObjectName::simple("company"),
    column_li: vec![IndexColumn {
      expr: column("founded"),
      direction: SortDir::Asc,
      null_order: NullOrder::First,
    }],
    unique: true,
    method: Some(LocalHipStr::from("btree")),
  };
  assert_eq!(index.table.to_dotted(), "company");
  assert_eq!(index.column_li[0].null_order, NullOrder::First);
}

#[test]
fn show_distinguishes_scalar_and_list_targets() {
  let show = anydb_sql_ir::ShowStmt {
    target: ShowTarget::TableList {
      schema: Some(Ident::new("public")),
      full: false,
    },
    filter: Some("user%".into()),
    where_clause: None,
  };
  match &show.target {
    ShowTarget::TableList { schema, full } => {
      assert_eq!(schema.as_ref().map(Ident::as_str), Some("public"));
      assert!(!full);
    }
    _ => panic!("expected SHOW TABLES"),
  }
  assert_eq!(show.filter.as_deref(), Some("user%"));
}

#[test]
fn ident_rendering_is_dialect_neutral() {
  let quoted = Ident::quoted("a\"b");
  // No dialect-owned quoting or escaping: the decoded text renders as is, and
  // the dialect adapter owns the quote delimiter and the escape rule.
  assert_eq!(quoted.to_string(), "a\"b");
  let name = ObjectName::new(vec![Ident::new("public"), quoted]);
  assert_eq!(name.to_string(), "public.a\"b");
  assert_eq!(name.to_dotted(), "public.a\"b");
}

#[test]
fn expression_carries_exact_numeric_like_and_parameter() {
  let numeric = IrExpr::Numeric(LocalHipStr::from("19.99"));
  assert!(matches!(numeric, IrExpr::Numeric(_)));

  let like = IrExpr::Like {
    expr: Box::new(column("name")),
    pattern: Box::new(IrExpr::Text(LocalHipStr::from("a%"))),
    escape: Some(Box::new(IrExpr::Text(LocalHipStr::from("\\")))),
    negated: false,
    case_insensitive: true,
  };
  match like {
    IrExpr::Like {
      escape: Some(_),
      case_insensitive: true,
      ..
    } => {}
    _ => panic!("expected an ILIKE with ESCAPE"),
  }

  let param = IrExpr::Param(ParamRef::Positional(NonZeroU32::new(1).expect("non-zero")));
  assert!(matches!(param, IrExpr::Param(ParamRef::Positional(_))));
  let named = IrExpr::Param(ParamRef::Named(LocalHipStr::from("emp_id")));
  assert!(matches!(named, IrExpr::Param(ParamRef::Named(_))));

  let between = IrExpr::Between {
    expr: Box::new(column("score")),
    low: Box::new(IrExpr::Int(1)),
    high: Box::new(IrExpr::Int(9)),
    negated: false,
    symmetric: true,
  };
  assert!(matches!(
    between,
    IrExpr::Between {
      symmetric: true,
      ..
    }
  ));

  let case = IrExpr::Case {
    operand: None,
    when_li: vec![WhenClause {
      when: IrExpr::Bool(true),
      then: IrExpr::Int(1),
    }],
    else_expr: None,
  };
  assert!(matches!(case, IrExpr::Case { .. }));
}

#[test]
fn transaction_statements_cover_begin_and_savepoint() {
  let begin = IrStmt::Transaction(TxnStmt::Begin {
    isolation: IsolationLevel::Serializable,
    read_only: true,
  });
  assert!(matches!(
    begin,
    IrStmt::Transaction(TxnStmt::Begin {
      isolation: IsolationLevel::Serializable,
      read_only: true,
    })
  ));
  let savepoint = IrStmt::Transaction(TxnStmt::Savepoint(Ident::new("sp1")));
  assert!(matches!(
    savepoint,
    IrStmt::Transaction(TxnStmt::Savepoint(_))
  ));
}

#[test]
fn deep_ir_expr_drops_iteratively_without_stack_overflow() {
  let mut expr = IrExpr::Int(1);
  for _ in 0..50_000 {
    expr = IrExpr::Binary {
      op: BinaryOp::Add,
      left: Box::new(expr),
      right: Box::new(IrExpr::Int(1)),
    };
  }
  let mut expr_depth = 0usize;
  let mut cur_expr = &expr;
  while let IrExpr::Binary {
    op: BinaryOp::Add,
    left,
    ..
  } = cur_expr
  {
    expr_depth += 1;
    cur_expr = left;
  }
  assert_eq!(expr_depth, 50_000);
  assert!(matches!(cur_expr, IrExpr::Int(1)));
  drop(expr);

  let mut nested_query = IrExpr::Int(1);
  for _ in 0..5_000 {
    nested_query = IrExpr::Subquery(Box::new(QueryStmt {
      body: SetExpr::Select(Box::new(SelectCore {
        item_li: vec![SelectItem {
          expr: nested_query,
          alias: None,
        }],
        ..SelectCore::default()
      })),
      ..QueryStmt::default()
    }));
  }
  let mut query_depth = 0usize;
  let mut cur_query = &nested_query;
  while let IrExpr::Subquery(query) = cur_query {
    let SetExpr::Select(select) = &query.body else {
      break;
    };
    query_depth += 1;
    cur_query = &select.item_li[0].expr;
  }
  assert_eq!(query_depth, 5_000);
  assert!(matches!(cur_query, IrExpr::Int(1)));
  drop(nested_query);
}
