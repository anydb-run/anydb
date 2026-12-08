//! Typed session, schema and Oracle nodes that replace marker text.

use anydb_base::SqlType;
use anydb_sql_ir::{
  AutoIncrement, CommentStmt, CommentTarget, ConnectByClause, HierarchyQuery, Ident, IrExpr,
  NullOrder, ObjectName, OrderByItem, OuterJoinMark, PriorOperand, SetScope, SetStmt, SetofColumn,
  SetofShape, SortDir, StorageOption, SynonymStmt, TableFunction, UseStmt, VarAssignment,
};

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

#[test]
fn synonym_carries_its_namespace_and_replace_flag() {
  let synonym = SynonymStmt {
    name: ObjectName::simple("emp_alias"),
    target: ObjectName::simple("emp"),
    public: true,
    or_replace: true,
  };
  assert!(synonym.public);
  assert!(synonym.or_replace);
  assert_eq!(synonym.target.to_dotted(), "emp");
}

#[test]
fn hierarchy_clause_keeps_prior_and_sibling_key_typed() {
  let prior = PriorOperand::new(col("manager_id"));
  let connect_by = IrExpr::Binary {
    op: anydb_sql_ir::BinaryOp::Eq,
    left: Box::new(prior.expr().clone()),
    right: Box::new(col("employee_id")),
  };
  let hierarchy = HierarchyQuery {
    query: anydb_sql_ir::QueryStmt::default(),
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
  let set = SetStmt {
    scope: SetScope::Local,
    assignment_li: vec![VarAssignment {
      name: ObjectName::simple("search_path"),
      value: IrExpr::Text("public".into()),
    }],
  };
  assert_eq!(set.scope, SetScope::Local);
  assert_eq!(
    set.assignment_li[0].name.last().map(Ident::as_str),
    Some("search_path")
  );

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
    CommentTarget::Table(_) => panic!("expected a column comment"),
  }
  assert!(comment.text.is_none());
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
