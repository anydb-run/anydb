use anydb_sql_ir::{
  Error, FromItem, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, Result, SelectCore, SelectItem,
  SetExpr, ShowStmt, ShowTarget, SqlParserSpi, parse_sql,
};

/// Minimal dialect front end used to exercise the static dispatch contract.
struct DemoParser;

impl SqlParserSpi for DemoParser {
  type ParseOpt = ();

  fn parse_sql_with(sql: &str, _opt: &Self::ParseOpt) -> Result<Vec<IrStmt>> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
      return Err(Error::EmptyInput);
    }
    let lowered = trimmed.to_ascii_lowercase();
    match lowered.as_str() {
      "show tables" => Ok(vec![IrStmt::Show(Box::new(ShowStmt {
        target: ShowTarget::TableList {
          schema: None,
          full: false,
        },
        filter: None,
        where_clause: None,
      }))]),
      "select 1" => Ok(vec![IrStmt::Select(Box::new(QueryStmt {
        body: SetExpr::Select(Box::new(SelectCore {
          item_li: vec![SelectItem {
            expr: IrExpr::Int(1),
            alias: None,
          }],
          from_li: vec![FromItem::Table {
            name: ObjectName::simple("dual"),
            alias: Some(Ident::new("d")),
          }],
          ..SelectCore::default()
        })),
        ..QueryStmt::default()
      }))]),
      _ => Err(Error::Syntax {
        offset: 0,
        message: "unsupported demo statement".into(),
      }),
    }
  }
}

#[test]
fn dispatches_to_the_selected_parser() {
  let stmt_li = parse_sql::<DemoParser>("SELECT 1").expect("demo parser accepts SELECT 1");
  assert_eq!(stmt_li.len(), 1);
  match &stmt_li[0] {
    IrStmt::Select(query) => {
      let SetExpr::Select(core) = &query.body else {
        panic!("expected a plain SELECT body");
      };
      assert_eq!(core.item_li.len(), 1);
      assert_eq!(core.from_li.len(), 1);
    }
    _ => panic!("expected a SELECT statement"),
  }

  let show_li = parse_sql::<DemoParser>("  SHOW TABLES  ").expect("trimmed input is accepted");
  match &show_li[0] {
    IrStmt::Show(show) => assert_eq!(
      show.target,
      ShowTarget::TableList {
        schema: None,
        full: false
      }
    ),
    _ => panic!("expected a SHOW statement"),
  }
}

#[test]
fn propagates_parser_errors() {
  assert_eq!(
    parse_sql::<DemoParser>("   ").unwrap_err(),
    Error::EmptyInput
  );
  assert!(matches!(
    parse_sql::<DemoParser>("DROP TABLE t").unwrap_err(),
    Error::Syntax { .. }
  ));
}
