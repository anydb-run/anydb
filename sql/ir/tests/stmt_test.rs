use anydb_base::SqlType;
use anydb_sql_ir::{
  Assignment, BinaryOp, ColumnDef, ConflictAction, ConflictClause, Cte, DdlAction, DdlStmt,
  DeleteStmt, FromItem, Ident, InsertSource, InsertStmt, IrExpr, JoinKind, MergeAction, MergeMatch,
  MergeSource, MergeStmt, MergeWhen, NullOrder, ObjectName, OrderByItem, SelectItem, SelectStmt,
  ShowStmt, ShowTarget, SortDirection, TableDef, TableRef, TypeName, UpdateStmt,
};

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

#[test]
fn select_keeps_cte_join_filter_and_ordering() {
  let cte = Cte {
    name: Ident::new("recent"),
    column_li: vec![Ident::new("id")],
    query: Box::new(SelectStmt {
      item_li: vec![item("id")],
      ..SelectStmt::default()
    }),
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
  let stmt = SelectStmt {
    with_li: vec![cte],
    distinct: true,
    item_li: vec![item("o_id")],
    from_li: vec![FromItem::Join {
      kind: JoinKind::Left,
      left: Box::new(left),
      right: Box::new(right),
      on: Some(equal(column("o_id"), column("c_id"))),
      using_li: Vec::new(),
    }],
    where_clause: Some(IrExpr::IsNull {
      expr: Box::new(column("deleted_at")),
      negated: true,
    }),
    group_by_li: vec![column("o_id")],
    having: Some(IrExpr::Binary {
      op: BinaryOp::Gt,
      left: Box::new(IrExpr::FuncCall {
        name: ObjectName::simple("count"),
        arg_li: vec![IrExpr::Star],
        distinct: false,
      }),
      right: Box::new(IrExpr::Int(3)),
    }),
    order_by_li: vec![OrderByItem {
      expr: column("o_id"),
      direction: SortDirection::Descending,
      nulls: Some(NullOrder::Last),
    }],
    limit: Some(IrExpr::Int(10)),
    offset: Some(IrExpr::Int(5)),
    ..SelectStmt::default()
  };

  assert!(stmt.distinct);
  assert_eq!(stmt.with_li.len(), 1);
  assert_eq!(stmt.with_li[0].materialized, Some(true));
  match &stmt.from_li[0] {
    FromItem::Join {
      kind: JoinKind::Left,
      on: Some(IrExpr::Binary {
        op: BinaryOp::Eq, ..
      }),
      left,
      ..
    } => match left.as_ref() {
      FromItem::Table { name, .. } => assert_eq!(name.to_dotted(), "orders"),
      _ => panic!("expected a base table on the left side"),
    },
    _ => panic!("expected a left join"),
  }
  assert_eq!(stmt.order_by_li[0].nulls, Some(NullOrder::Last));
  assert_eq!(stmt.limit, Some(IrExpr::Int(10)));
}

#[test]
fn insert_carries_values_conflict_and_returning() {
  let stmt = InsertStmt {
    with_li: Vec::new(),
    table: ObjectName::simple("events"),
    alias: None,
    column_li: vec![Ident::new("id"), Ident::new("payload")],
    source: InsertSource::RowList(vec![
      vec![IrExpr::Int(1), IrExpr::Text("a".into())],
      vec![IrExpr::Int(2), IrExpr::Text("b".into())],
    ]),
    on_conflict: Some(ConflictClause {
      column_li: vec![Ident::new("id")],
      constraint: None,
      action: ConflictAction::DoUpdate {
        set_li: vec![Assignment {
          target: Ident::new("payload"),
          value: column("excluded_payload"),
        }],
        where_clause: None,
      },
    }),
    returning_li: vec![item("id")],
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
    with_li: Vec::new(),
    table: ObjectName::simple("users"),
    alias: Some(Ident::new("u")),
    set_li: vec![assignment],
    from_li: Vec::new(),
    where_clause: Some(equal(column("id"), IrExpr::Int(7))),
    returning_li: vec![item("score")],
  };
  let delete = DeleteStmt {
    with_li: Vec::new(),
    table: ObjectName::simple("users"),
    alias: None,
    using_li: Vec::new(),
    where_clause: Some(IrExpr::InList {
      expr: Box::new(column("id")),
      item_li: vec![IrExpr::Int(1), IrExpr::Int(2)],
      negated: false,
    }),
    returning_li: Vec::new(),
  };

  assert_eq!(update.set_li.len(), 1);
  assert!(update.where_clause.is_some());
  assert!(delete.returning_li.is_empty());
  match delete.where_clause {
    Some(IrExpr::InList { item_li, .. }) => assert_eq!(item_li.len(), 2),
    _ => panic!("expected an IN list"),
  }
}

#[test]
fn merge_keeps_match_classes_and_actions() {
  let stmt = MergeStmt {
    with_li: Vec::new(),
    target: TableRef {
      name: ObjectName::simple("inventory"),
      alias: Some(Ident::new("i")),
    },
    source: MergeSource::Subquery {
      query: Box::new(SelectStmt {
        item_li: vec![item("sku")],
        ..SelectStmt::default()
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
        },
      },
      MergeWhen {
        match_kind: MergeMatch::NotMatched,
        condition: Some(IrExpr::Bool(true)),
        action: MergeAction::Insert {
          column_li: vec![Ident::new("sku")],
          value_li: vec![column("s_sku")],
        },
      },
    ],
    returning_li: Vec::new(),
  };

  assert_eq!(stmt.when_li.len(), 2);
  assert_eq!(stmt.when_li[0].match_kind, MergeMatch::Matched);
  match &stmt.when_li[1].action {
    MergeAction::Insert { value_li, .. } => assert_eq!(value_li.len(), 1),
    _ => panic!("expected an insert action"),
  }
}

#[test]
fn ddl_covers_dialect_types_and_flags() {
  let table = TableDef {
    column_li: vec![
      ColumnDef {
        name: Ident::new("founded"),
        type_name: TypeName::named(SqlType::Year, "YEAR"),
        nullable: false,
        default: None,
        comment: Some("founding year".into()),
      },
      ColumnDef {
        name: Ident::new("payload"),
        type_name: TypeName::new(SqlType::Blob),
        nullable: true,
        default: None,
        comment: None,
      },
    ],
    constraint_li: Vec::new(),
    temporary: false,
  };
  let ddl = DdlStmt::new(
    DdlAction::CreateTable(Box::new(table)),
    ObjectName::simple("company"),
  )
  .with_if_not_exists()
  .with_cascade();

  assert!(ddl.if_not_exists);
  assert!(ddl.cascade);
  match &ddl.action {
    DdlAction::CreateTable(def) => {
      assert_eq!(def.column_li[0].type_name.sql_type, SqlType::Year);
      assert_eq!(def.column_li[1].type_name.sql_type, SqlType::Blob);
      assert!(!def.column_li[0].nullable);
    }
    _ => panic!("expected CREATE TABLE"),
  }
}

#[test]
fn show_distinguishes_scalar_and_list_targets() {
  let show = ShowStmt {
    target: ShowTarget::TableList {
      schema: Some(Ident::new("public")),
    },
    filter: Some("user%".into()),
  };
  match &show.target {
    ShowTarget::TableList { schema } => {
      assert_eq!(schema.as_ref().map(Ident::as_str), Some("public"));
    }
    _ => panic!("expected SHOW TABLES"),
  }
  assert_eq!(show.filter.as_deref(), Some("user%"));
}
