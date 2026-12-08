//! Typed session, schema and Oracle nodes that replace marker text.

use anydb_base::SqlType;
use anydb_sql_ir::{
  AutoIncrement, BinaryOp, CommentStmt, CommentTarget, ConnectByClause, FuncCall, HierarchyQuery,
  Ident, IrExpr, MARK_CONNECT_BY, MARK_OUTER, MARK_PRIOR, MARK_START_WITH, NullOrder, ObjectName,
  OracleMarker, OrderByItem, OuterJoinMark, PriorOperand, QueryStmt, SetScope, SetStmt, SetValue,
  SetofColumn, SetofShape, SortDir, StorageOption, SynonymStmt, TableFunction, UseStmt,
  VarAssignment,
};

fn call(name: &str, arg_li: Vec<IrExpr>) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

#[test]
fn synonym_carries_its_namespace_and_replace_flag() {
  let synonym = SynonymStmt::Create {
    name: ObjectName::simple("emp_alias"),
    target: ObjectName::simple("emp"),
    public: true,
    or_replace: true,
  };
  match &synonym {
    SynonymStmt::Create {
      target,
      public,
      or_replace,
      ..
    } => {
      assert!(*public);
      assert!(*or_replace);
      assert_eq!(target.to_dotted(), "emp");
    }
    SynonymStmt::DropSynonym { .. } => panic!("expected a create synonym"),
  }

  let drop = SynonymStmt::DropSynonym {
    name: ObjectName::simple("emp_alias"),
    public: false,
    if_exists: true,
  };
  assert!(matches!(
    drop,
    SynonymStmt::DropSynonym {
      if_exists: true,
      ..
    }
  ));
}

#[test]
fn hierarchy_clause_keeps_prior_and_sibling_key_typed() {
  let prior = PriorOperand::new(col("manager_id"));
  let connect_by = IrExpr::Binary {
    op: BinaryOp::Eq,
    left: Box::new(prior.expr().clone()),
    right: Box::new(col("employee_id")),
  };
  let hierarchy = HierarchyQuery {
    query: QueryStmt::default(),
    connect_by: ConnectByClause {
      start_with: Some(Box::new(IrExpr::IsNull {
        expr: Box::new(col("manager_id")),
        negated: true,
      })),
      connect_by: Box::new(connect_by),
      nocycle: true,
    },
    sibling_key_li: vec![OrderByItem {
      expr: col("employee_id"),
      direction: SortDir::Asc,
      null_order: NullOrder::First,
    }],
  };
  assert!(hierarchy.connect_by.nocycle);
  assert_eq!(hierarchy.sibling_key_li.len(), 1);
  assert_eq!(prior.into_expr(), col("manager_id"));

  let marked = OuterJoinMark::new(col("department_id"));
  assert_eq!(marked.operand(), &col("department_id"));
  assert_eq!(marked.into_operand(), col("department_id"));
}

#[test]
fn legacy_marker_calls_decode_into_typed_clauses() {
  assert_eq!(
    OracleMarker::of_name(MARK_START_WITH),
    Some(OracleMarker::StartWith)
  );
  assert_eq!(
    OracleMarker::of_name(MARK_CONNECT_BY),
    Some(OracleMarker::ConnectBy)
  );
  assert_eq!(OracleMarker::of_name(MARK_PRIOR), Some(OracleMarker::Prior));
  assert_eq!(OracleMarker::of_name(MARK_OUTER), Some(OracleMarker::Outer));

  let start = call(MARK_START_WITH, vec![col("manager_id")]);
  let connect = call(MARK_CONNECT_BY, vec![col("employee_id")]);
  let residual = IrExpr::Binary {
    op: BinaryOp::Eq,
    left: Box::new(col("dept_id")),
    right: Box::new(IrExpr::Int(10)),
  };
  let filter = IrExpr::Binary {
    op: BinaryOp::And,
    left: Box::new(start),
    right: Box::new(IrExpr::Binary {
      op: BinaryOp::And,
      left: Box::new(connect),
      right: Box::new(residual.clone()),
    }),
  };
  let (kept, clause) = ConnectByClause::from_filter(Some(&filter)).expect("typed clause");
  assert_eq!(kept, Some(residual));
  let clause = clause.expect("connect by clause");
  assert_eq!(clause.start_with.as_deref(), Some(&col("manager_id")));
  assert_eq!(clause.connect_by.as_ref(), &col("employee_id"));
  assert!(!clause.nocycle);

  let prior_call = match call(MARK_PRIOR, vec![col("manager_id")]) {
    IrExpr::FuncCall(call) => call,
    _ => panic!("expected a call"),
  };
  assert_eq!(
    PriorOperand::from_call(&prior_call).map(|operand| operand.into_expr()),
    Some(col("manager_id"))
  );
  let outer_call = match call(MARK_OUTER, vec![col("dept_id")]) {
    IrExpr::FuncCall(call) => call,
    _ => panic!("expected a call"),
  };
  assert_eq!(
    OuterJoinMark::from_call(&outer_call).map(|mark| mark.into_operand()),
    Some(col("dept_id"))
  );
}

#[test]
fn storage_option_types_auto_increment_and_engine() {
  let empty = StorageOption::default();
  assert!(empty.is_empty());

  let option = StorageOption::default()
    .with_engine(Ident::new("InnoDB"))
    .with_auto_increment(AutoIncrement::new(1_000, 10));
  assert!(!option.is_empty());
  assert_eq!(option.engine.as_ref().map(Ident::as_str), Some("InnoDB"));
  assert_eq!(
    option.auto_increment,
    Some(AutoIncrement {
      start: 1_000,
      increment: 10
    })
  );
  assert_eq!(AutoIncrement::default().increment, 1);
}

#[test]
fn session_statement_keeps_scope_and_target() {
  let set = SetStmt::assign(
    SetScope::Local,
    vec![VarAssignment::new(
      ObjectName::simple("search_path"),
      IrExpr::Text("public".into()),
    )],
  );
  assert_eq!(set.scope, SetScope::Local);
  assert!(!set.reset_all);
  assert_eq!(
    set.assignment_li[0].name.last().map(Ident::as_str),
    Some("search_path")
  );
  assert_eq!(
    set.assignment_li[0].value,
    SetValue::Expr(IrExpr::Text("public".into()))
  );

  let default_set = VarAssignment::default_of(ObjectName::simple("TimeZone"));
  assert_eq!(default_set.value, SetValue::Default);
  let reset = VarAssignment::reset_of(ObjectName::simple("TimeZone"));
  assert_eq!(reset.value, SetValue::Reset);
  let reset_all = SetStmt::reset_all(SetScope::Session);
  assert!(reset_all.reset_all);
  assert!(reset_all.assignment_li.is_empty());

  let use_stmt = UseStmt {
    database: Ident::new("shop"),
  };
  assert_eq!(use_stmt.database.as_str(), "shop");

  let comment = CommentStmt {
    target: CommentTarget::Column {
      table: ObjectName::simple("emp"),
      column: Ident::new("salary"),
    },
    text: None,
  };
  match &comment.target {
    CommentTarget::Column { table, column } => {
      assert_eq!(table.to_dotted(), "emp");
      assert_eq!(column.as_str(), "salary");
    }
    _ => panic!("expected a column comment"),
  }
  assert!(comment.text.is_none());

  let target_li = [
    CommentTarget::Table(ObjectName::simple("emp")),
    CommentTarget::View(ObjectName::simple("emp_view")),
    CommentTarget::Index(ObjectName::simple("emp_idx")),
    CommentTarget::Schema(ObjectName::simple("public")),
    CommentTarget::Sequence(ObjectName::simple("emp_seq")),
  ];
  assert_eq!(target_li.len(), 5);
}

#[test]
fn listening_channels_is_a_scalar_text_table_function() {
  let func = TableFunction::listening_channels();
  assert_eq!(func.name.to_dotted(), "pg_listening_channels");
  assert!(func.arg_li.is_empty());
  assert_eq!(func.returns, SetofShape::Scalar(SqlType::Text));
  assert_eq!(func.returns.width(), Some(1));
  assert_eq!(func.returns.column_ty(0), Some(SqlType::Text));
  assert_eq!(func.returns.column_ty(1), None);
  assert_eq!(
    func.column_name(0).map(Ident::as_str),
    Some("pg_listening_channels")
  );

  let table = SetofShape::ColumnList(vec![SetofColumn::new("channel", SqlType::Text)]);
  assert_eq!(table.width(), Some(1));
  assert_eq!(SetofShape::Record.width(), None);
  assert_eq!(SetofShape::Record.column_ty(0), None);

  let record = TableFunction::new(
    ObjectName::simple("raw_rows"),
    Vec::new(),
    SetofShape::Record,
  );
  assert!(
    record.column_name(0).is_none(),
    "an untyped record declares no column names"
  );
}
