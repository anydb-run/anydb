//! `r4e1c1` regression: `REFERENCES` clauses keep their referential actions.

use anydb_pg_parser::{
  AlterActionKind, AlterObject, ColPrivilege, Constraint, CreateObject, ErrorKind, Node, Parsed,
  RefMatch, Stmt, parse,
};
use anydb_sql_ir::ReferentialAction;

/// `(match_type, on_update, on_delete)` of one `REFERENCES` constraint.
type RefSpec = (
  Option<RefMatch>,
  Option<ReferentialAction>,
  Option<ReferentialAction>,
);

/// Constraint bodies of the single `CREATE TABLE` statement in declaration
/// order, table constraints flattened after their column constraints.
fn constraint_li<'a>(sql: &str, parsed: &'a Parsed<'a>) -> Vec<&'a Constraint> {
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE, got {sql}");
  };
  let CreateObject::Table(def) = &create.object else {
    panic!("expected CREATE TABLE, got {sql}");
  };
  parsed
    .arena
    .list_slice(def.element_li)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Column(column) => Some(
        parsed
          .arena
          .list_slice(column.constraint_li)
          .iter()
          .filter_map(|&cid| match parsed.arena.node(cid) {
            Node::Constraint { node, .. } => Some(node),
            _ => None,
          })
          .collect::<Vec<&Constraint>>(),
      ),
      Node::TableConstraint(table) => Some(vec![&table.constraint]),
      _ => None,
    })
    .flatten()
    .collect()
}

/// `(match_type, on_update, on_delete)` of the single `REFERENCES` constraint.
fn reference_spec(sql: &str, parsed: &Parsed<'_>) -> RefSpec {
  let mut found = constraint_li(sql, parsed)
    .into_iter()
    .filter(|node| matches!(node, Constraint::References { .. }));
  let Some(node) = found.next() else {
    panic!("no REFERENCES constraint in {sql}");
  };
  assert!(found.next().is_none(), "duplicate REFERENCES in {sql}");
  let Constraint::References {
    match_type,
    on_update,
    on_delete,
    ..
  } = node
  else {
    panic!("filtered above");
  };
  (*match_type, *on_update, *on_delete)
}

/// Parses one statement and extracts its `REFERENCES` spec.
fn spec_of(sql: &str) -> RefSpec {
  let parsed = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
  reference_spec(sql, &parsed)
}

#[test]
fn column_references_keep_actions_and_match() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) MATCH FULL \
             ON UPDATE CASCADE ON DELETE SET NULL)";
  assert_eq!(
    spec_of(sql),
    (
      Some(RefMatch::Full),
      Some(ReferentialAction::Cascade),
      Some(ReferentialAction::SetNull)
    )
  );
}

#[test]
fn clauses_accept_any_order() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) ON DELETE SET NULL \
             ON UPDATE CASCADE MATCH PARTIAL)";
  assert_eq!(
    spec_of(sql),
    (
      Some(RefMatch::Partial),
      Some(ReferentialAction::Cascade),
      Some(ReferentialAction::SetNull)
    )
  );
}

#[test]
fn missing_clauses_stay_implicit() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id))";
  assert_eq!(spec_of(sql), (None, None, None));
}

#[test]
fn explicit_defaults_parse_explicitly() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) MATCH SIMPLE \
             ON UPDATE NO ACTION ON DELETE NO ACTION)";
  assert_eq!(
    spec_of(sql),
    (
      Some(RefMatch::Simple),
      Some(ReferentialAction::NoAction),
      Some(ReferentialAction::NoAction)
    )
  );
}

#[test]
fn table_level_foreign_key_keeps_actions() {
  let sql = "CREATE TABLE child (id bigint, pid bigint, \
             FOREIGN KEY (pid) REFERENCES parent (id) ON UPDATE RESTRICT ON DELETE CASCADE)";
  assert_eq!(
    spec_of(sql),
    (
      None,
      Some(ReferentialAction::Restrict),
      Some(ReferentialAction::Cascade)
    )
  );
}

#[test]
fn set_default_and_restrict_parse() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) ON UPDATE SET DEFAULT)";
  assert_eq!(
    spec_of(sql),
    (None, Some(ReferentialAction::SetDefault), None)
  );
}

#[test]
fn set_null_column_list_tolerated() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) ON DELETE SET NULL (pid))";
  assert_eq!(spec_of(sql), (None, None, Some(ReferentialAction::SetNull)));
}

#[test]
fn deferrable_attributes_follow_the_actions() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) ON DELETE CASCADE \
             DEFERRABLE INITIALLY DEFERRED)";
  assert_eq!(spec_of(sql), (None, None, Some(ReferentialAction::Cascade)));
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) NOT DEFERRABLE)";
  assert_eq!(spec_of(sql), (None, None, None));
}

#[test]
fn repeated_or_unknown_clauses_error() {
  for sql in [
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     ON DELETE CASCADE ON DELETE SET NULL)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     ON UPDATE RESTRICT ON UPDATE CASCADE)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     MATCH FULL MATCH SIMPLE)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     ON DELETE BOGUS)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     MATCH BOGUS)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     ON BOGUS CASCADE)",
    "CREATE TABLE child (pid bigint REFERENCES parent (id) \
     ON DELETE)",
  ] {
    let Err(err) = parse(sql) else {
      panic!("expected syntax error for: {sql}");
    };
    assert_eq!(err.kind, ErrorKind::Syntax, "{sql}: {err}");
  }
}

#[test]
fn column_not_valid_is_accepted() {
  // PostgreSQL accepts `NOT VALID` on a column `REFERENCES`; the catalog
  // model has no carrier for it, so it must parse without erroring.
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) NOT VALID)";
  assert_eq!(spec_of(sql), (None, None, None));
}

#[test]
fn not_valid_following_the_actions_is_accepted() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) \
             ON DELETE SET NULL NOT VALID)";
  assert_eq!(spec_of(sql), (None, None, Some(ReferentialAction::SetNull)));
}

#[test]
fn table_level_not_valid_is_accepted() {
  let sql = "CREATE TABLE child (id bigint, pid bigint, \
             FOREIGN KEY (pid) REFERENCES parent (id) NOT VALID)";
  assert_eq!(spec_of(sql), (None, None, None));
}

#[test]
fn not_null_after_references_stays_a_constraint() {
  let sql = "CREATE TABLE child (pid bigint REFERENCES parent (id) NOT NULL)";
  let parsed = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
  let constraint_li = constraint_li(sql, &parsed);
  assert_eq!(constraint_li.len(), 2, "{sql}");
  assert!(matches!(constraint_li[0], Constraint::References { .. }));
  assert!(matches!(constraint_li[1], Constraint::NotNull));
}

#[test]
fn enforcement_is_preserved_and_must_not_repeat() {
  for (attr, expected) in [
    ("", None),
    ("ENFORCED", Some(true)),
    ("NOT ENFORCED", Some(false)),
  ] {
    for fk in [
      "a int CONSTRAINT fk REFERENCES p",
      "a int, FOREIGN KEY(a) REFERENCES p",
    ] {
      let sql = format!(
        "CREATE TABLE t ({fk} MATCH FULL ON DELETE CASCADE ON UPDATE CASCADE {attr}, b int)"
      );
      let parsed = parse(&sql).unwrap();
      let constraints = constraint_li(&sql, &parsed);
      let [Constraint::References { enforced, .. }] = constraints.as_slice() else {
        panic!("expected a single reference: {sql}");
      };
      assert_eq!(*enforced, expected);
      assert_eq!(
        reference_spec(&sql, &parsed),
        (
          Some(RefMatch::Full),
          Some(ReferentialAction::Cascade),
          Some(ReferentialAction::Cascade)
        )
      );
    }
  }
  for attr in [
    "ENFORCED ENFORCED",
    "ENFORCED NOT ENFORCED",
    "NOT ENFORCED NOT ENFORCED",
    "NOT",
  ] {
    let sql = format!("CREATE TABLE t (a int REFERENCES p {attr})");
    assert!(parse(&sql).is_err(), "{sql}");
  }
}

#[test]
fn grant_and_revoke_column_privileges_parse_structurally() {
  let sql = "GRANT REFERENCES (id, code) ON public.p TO fk_u";
  let parsed = parse(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
  let Stmt::Grant(grant) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected GRANT, got {sql}");
  };
  assert!(!grant.revoke);
  assert!(grant.privilege_li.is_empty());
  assert_eq!(
    grant.col_privilege_li,
    vec![ColPrivilege {
      privilege: String::from("references"),
      col_li: vec![String::from("id"), String::from("code")],
    }]
  );

  let mixed = "GRANT SELECT, REFERENCES (id), INSERT (id, code) ON p TO fk_u";
  let mparsed = parse(mixed).unwrap_or_else(|err| panic!("{mixed}: {err}"));
  let Stmt::Grant(mgrant) = mparsed.stmt(mparsed.stmt_li[0]) else {
    panic!("expected GRANT");
  };
  let priv_li: Vec<&str> = mparsed
    .arena
    .list_slice(mgrant.privilege_li)
    .iter()
    .filter_map(|&id| match mparsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect();
  assert_eq!(priv_li, vec!["select"]);
  assert_eq!(
    mgrant.col_privilege_li,
    vec![
      ColPrivilege {
        privilege: String::from("references"),
        col_li: vec![String::from("id")],
      },
      ColPrivilege {
        privilege: String::from("insert"),
        col_li: vec![String::from("id"), String::from("code")],
      },
    ]
  );

  let rev = "REVOKE ALL PRIVILEGES (id, code) ON p FROM fk_u";
  let rparsed = parse(rev).unwrap_or_else(|err| panic!("{rev}: {err}"));
  let Stmt::Grant(rgrant) = rparsed.stmt(rparsed.stmt_li[0]) else {
    panic!("expected REVOKE");
  };
  assert!(rgrant.revoke);
  assert!(rgrant.privilege_li.is_empty());
  assert_eq!(
    rgrant.col_privilege_li,
    vec![ColPrivilege {
      privilege: String::from("all"),
      col_li: vec![String::from("id"), String::from("code")],
    }]
  );
}

#[test]
fn alter_constraint_parses_as_generic_alter_table_action() {
  let sql = "ALTER TABLE c ALTER CONSTRAINT fk_p DEFERRABLE INITIALLY DEFERRED";
  let parsed = parse(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER");
  };
  let AlterObject::Table(def) = &alter.object else {
    panic!("expected ALTER TABLE");
  };
  let action_li: Vec<_> = parsed
    .arena
    .list_slice(def.action_li)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::AlterAction(action) => Some(action),
      _ => None,
    })
    .collect();
  assert_eq!(action_li.len(), 1);
  assert_eq!(action_li[0].kind, AlterActionKind::Generic);
}
