//! Structured DDL coverage: row-security toggles, enum value actions,
//! sequence options and the typed privilege nodes of `GRANT`.

use anydb_pg_parser::{
  AlterAction, AlterActionDetail, AlterActionKind, AlterObject, AlterTriggerAction, CreateObject,
  DropBehavior, Expr, ExprAstId, GrantFamily, GrantObject, Literal, Node, PartitionBound,
  Privilege, RlsToggle, SequenceOwner, Stmt, TablePartition, TriggerEnable, TriggerTarget,
  TriggerTiming, UnaryOp, parse,
};

fn only_stmt<'a>(sql: &'a str, parsed: &'a anydb_pg_parser::Parsed<'a>) -> &'a Stmt<'a> {
  assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
  parsed.stmt(parsed.stmt_li[0])
}

/// Borrowed action entries of the single `ALTER` statement.
fn alter_action_li<'a>(
  sql: &'a str,
  parsed: &'a anydb_pg_parser::Parsed<'a>,
) -> Vec<&'a AlterAction> {
  let Stmt::Alter(alter) = only_stmt(sql, parsed) else {
    panic!("expected ALTER, got {sql}");
  };
  let table = match &alter.object {
    AlterObject::Table(table)
    | AlterObject::Index(table)
    | AlterObject::View(table)
    | AlterObject::Sequence(table)
    | AlterObject::Type(table) => table,
    _ => panic!("expected ALTER TABLE-ish object, got {sql}"),
  };
  parsed
    .arena
    .list_slice(table.action_li)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::AlterAction(action) => Some(action),
      _ => None,
    })
    .collect()
}

/// Text of a string-literal expression handle.
fn literal_text(parsed: &anydb_pg_parser::Parsed<'_>, expr: Option<ExprAstId>) -> Option<String> {
  match parsed.expr(expr?) {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.as_str().to_string()),
    _ => None,
  }
}

/// Integer value of a numeric literal or a negated numeric literal.
fn spec_int(parsed: &anydb_pg_parser::Parsed<'_>, expr: Option<ExprAstId>) -> Option<i64> {
  let id = expr?;
  match parsed.expr(id) {
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => text.parse().ok(),
    Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    } => match parsed.expr(*expr) {
      Expr::Literal {
        lit: Literal::Number { text, .. },
        ..
      } => text.parse::<i64>().ok().map(|v| -v),
      _ => None,
    },
    _ => None,
  }
}

#[test]
fn row_level_security_actions_are_typed() {
  let sql = "ALTER TABLE t ENABLE ROW LEVEL SECURITY";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::RowLevelSecurity);
  assert_eq!(
    action.detail,
    AlterActionDetail::RowLevelSecurity(RlsToggle::Enable)
  );
  assert_eq!(action.tail, "");
  assert_eq!(action.span.slice(sql), "ENABLE ROW LEVEL SECURITY");

  let sql = "ALTER TABLE t DISABLE ROW LEVEL SECURITY";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(
    action.detail,
    AlterActionDetail::RowLevelSecurity(RlsToggle::Disable)
  );

  let sql = "ALTER TABLE t FORCE ROW LEVEL SECURITY";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(
    action.detail,
    AlterActionDetail::RowLevelSecurity(RlsToggle::Force)
  );

  let sql = "ALTER TABLE t NO FORCE ROW LEVEL SECURITY";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::RowLevelSecurity);
  assert_eq!(
    action.detail,
    AlterActionDetail::RowLevelSecurity(RlsToggle::NoForce)
  );
  assert_eq!(action.tail, "");
  assert_eq!(action.span.slice(sql), "NO FORCE ROW LEVEL SECURITY");
}

#[test]
fn alter_column_markers_keep_the_verbatim_tail() {
  let sql = "ALTER TABLE t ALTER COLUMN c SET DEFAULT 5";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::AlterColumn);
  let AlterActionDetail::SetDefault(expr) = action.detail else {
    panic!("expected a typed SET DEFAULT payload");
  };
  assert!(matches!(parsed.expr(expr), Expr::Literal { .. }));
  assert!(action.definition.is_some());
  assert_eq!(action.tail, "");
  assert_eq!(action.span.slice(sql), "ALTER COLUMN c SET DEFAULT 5");

  let sql = "ALTER TABLE t ALTER COLUMN c SET NOT NULL";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.detail, AlterActionDetail::SetNotNull);
  assert!(action.definition.is_none());
  assert_eq!(action.tail, "SET NOT NULL");
  assert_eq!(action.span.slice(sql), "ALTER COLUMN c SET NOT NULL");

  let sql = "ALTER TABLE t ALTER COLUMN c DROP DEFAULT";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.detail, AlterActionDetail::DropDefault);
  assert_eq!(action.tail, "DROP DEFAULT");

  let sql = "ALTER TABLE t ALTER COLUMN c DROP NOT NULL";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.detail, AlterActionDetail::DropNotNull);
  assert_eq!(action.tail, "DROP NOT NULL");
}

#[test]
fn enum_value_actions_are_typed_and_keep_span_text() {
  let sql = "ALTER TYPE mood ADD VALUE IF NOT EXISTS 'meh' AFTER 'ok'";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::Generic);
  let AlterActionDetail::AddEnumValue {
    if_not_exists,
    label,
    anchor,
  } = &action.detail
  else {
    panic!("expected a typed ADD VALUE payload");
  };
  assert!(*if_not_exists);
  assert_eq!(literal_text(&parsed, *label).as_deref(), Some("meh"));
  let anchor = anchor.as_ref().expect("AFTER anchor");
  assert!(anchor.after);
  assert_eq!(literal_text(&parsed, anchor.label).as_deref(), Some("ok"));
  assert_eq!(action.tail, "");
  assert_eq!(
    action.span.slice(sql),
    "ADD VALUE IF NOT EXISTS 'meh' AFTER 'ok'"
  );

  let sql = "ALTER TYPE mood ADD VALUE 'wow' BEFORE 'sad'";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  let AlterActionDetail::AddEnumValue {
    if_not_exists,
    label,
    anchor,
  } = &action.detail
  else {
    panic!("expected a typed ADD VALUE payload");
  };
  assert!(!*if_not_exists);
  assert_eq!(literal_text(&parsed, *label).as_deref(), Some("wow"));
  let anchor = anchor.as_ref().expect("BEFORE anchor");
  assert!(!anchor.after);

  let sql = "ALTER TYPE mood RENAME VALUE 'sad' TO 'blue'";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::Rename);
  let AlterActionDetail::RenameEnumValue { old, new } = &action.detail else {
    panic!("expected a typed RENAME VALUE payload");
  };
  assert_eq!(literal_text(&parsed, *old).as_deref(), Some("sad"));
  assert_eq!(literal_text(&parsed, *new).as_deref(), Some("blue"));
  assert_eq!(action.tail, "");
  assert_eq!(action.span.slice(sql), "RENAME VALUE 'sad' TO 'blue'");
}

#[test]
fn unmodelled_actions_keep_their_tail_text() {
  let cases = [
    (
      "ALTER TABLE t SET SCHEMA s",
      AlterActionKind::Set,
      "SET SCHEMA s",
      "SCHEMA s",
    ),
    (
      "ALTER TABLE t SET (fillfactor = 70)",
      AlterActionKind::Set,
      "SET (fillfactor = 70)",
      "(fillfactor = 70)",
    ),
    (
      "ALTER TABLE t RESET (fillfactor)",
      AlterActionKind::Reset,
      "RESET (fillfactor)",
      "(fillfactor)",
    ),
    (
      "ALTER TABLE t RENAME TO t2",
      AlterActionKind::Rename,
      "RENAME TO t2",
      "TO t2",
    ),
    (
      "ALTER TABLE t ADD value int",
      AlterActionKind::Generic,
      "ADD value int",
      "value int",
    ),
  ];
  for (sql, kind, span_text, tail) in cases {
    let parsed = parse(sql).expect("parse");
    let action_li = alter_action_li(sql, &parsed);
    let [action] = action_li.as_slice() else {
      panic!("expected one action for {sql}");
    };
    assert_eq!(action.kind, kind, "{sql}");
    assert_eq!(action.detail, AlterActionDetail::None, "{sql}");
    assert_eq!(action.tail, tail, "{sql}");
    assert_eq!(action.span.slice(sql), span_text, "{sql}");
  }
}

#[test]
fn sequence_options_round_trip_through_the_spec() {
  let sql = "CREATE SEQUENCE s AS int8 INCREMENT BY 2 START WITH 10 \
             MINVALUE 1 MAXVALUE 100 CACHE 3 CYCLE OWNED BY t.c";
  let parsed = parse(sql).expect("parse");
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Sequence(def) = &create.object else {
    panic!("expected CREATE SEQUENCE");
  };
  let spec = &def.spec;
  assert!(spec.data_type.is_some());
  assert_eq!(spec_int(&parsed, spec.increment), Some(2));
  assert_eq!(spec_int(&parsed, spec.start), Some(10));
  assert_eq!(spec_int(&parsed, spec.min_value), Some(1));
  assert!(!spec.no_min_value);
  assert_eq!(spec_int(&parsed, spec.max_value), Some(100));
  assert!(!spec.no_max_value);
  assert_eq!(spec_int(&parsed, spec.cache), Some(3));
  assert_eq!(spec.cycle, Some(true));
  match spec.owned_by {
    Some(SequenceOwner::Column(name_li)) => {
      let part_text = parsed
        .arena
        .list_slice(name_li)
        .iter()
        .filter_map(|&id| match parsed.arena.node(id) {
          Node::Ident(ident) => Some(ident.as_str().to_string()),
          _ => None,
        })
        .collect::<Vec<_>>();
      assert_eq!(part_text, ["t", "c"]);
    }
    _ => panic!("expected OWNED BY t.c"),
  }

  let sql = "CREATE SEQUENCE s INCREMENT -1 NO MINVALUE NO MAXVALUE NO CYCLE OWNED BY NONE";
  let parsed = parse(sql).expect("parse");
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Sequence(def) = &create.object else {
    panic!("expected CREATE SEQUENCE");
  };
  let spec = &def.spec;
  assert_eq!(spec_int(&parsed, spec.increment), Some(-1));
  assert!(spec.no_min_value);
  assert!(spec.no_max_value);
  assert!(spec.min_value.is_none() && spec.max_value.is_none());
  assert_eq!(spec.cycle, Some(false));
  assert!(matches!(spec.owned_by, Some(SequenceOwner::NoOwner)));
}

#[test]
fn grant_nodes_carry_typed_privileges_and_schema_families() {
  let sql = "GRANT SELECT, INSERT, UPDATE ON TABLE t TO alice WITH GRANT OPTION";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert!(grant.privilege_set.contains(Privilege::Select));
  assert!(grant.privilege_set.contains(Privilege::Insert));
  assert!(grant.privilege_set.contains(Privilege::Update));
  assert!(!grant.privilege_set.contains(Privilege::Delete));
  assert!(grant.all_in_schema.is_none());
  assert_eq!(grant.object, Some(GrantObject::Table));

  let sql = "GRANT ALL PRIVILEGES ON DATABASE d TO alice";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert!(grant.privilege_set.contains(Privilege::All));
  assert_eq!(grant.object, Some(GrantObject::Database));

  let sql = "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA s TO alice";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  // The legacy kind stays `Generic` so downstream text matching keeps working.
  assert_eq!(grant.object, Some(GrantObject::Generic));
  assert_eq!(grant.all_in_schema, Some(GrantFamily::Function));
  assert!(grant.privilege_set.contains(Privilege::Execute));
  let schema_name = parsed
    .arena
    .list_slice(grant.object_li)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Name { part_li, .. } => parsed
        .arena
        .list_slice(*part_li)
        .iter()
        .filter_map(|&pid| match parsed.arena.node(pid) {
          Node::Ident(ident) => Some(ident.as_str().to_string()),
          _ => None,
        })
        .next(),
      _ => None,
    })
    .collect::<Vec<_>>();
  assert_eq!(schema_name, ["s"]);

  let sql = "GRANT SELECT ON ALL SEQUENCES IN SCHEMA s, t TO alice";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert_eq!(grant.all_in_schema, Some(GrantFamily::Sequence));
  assert_eq!(parsed.arena.list_slice(grant.object_li).len(), 2);

  let sql = "GRANT USAGE ON ALL ROUTINES IN SCHEMA s TO alice";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert_eq!(grant.all_in_schema, Some(GrantFamily::Routine));

  let sql = "GRANT ALL ON ALL TABLES IN SCHEMA s TO alice";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert_eq!(grant.all_in_schema, Some(GrantFamily::Table));
  assert!(grant.privilege_set.contains(Privilege::All));

  let sql = "REVOKE GRANT OPTION FOR EXECUTE ON FUNCTION f() FROM alice CASCADE";
  let parsed = parse(sql).expect("parse");
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected REVOKE");
  };
  assert!(grant.revoke && grant.grant_option);
  assert!(grant.privilege_set.contains(Privilege::Execute));
  assert_eq!(grant.object, Some(GrantObject::Function));
}

#[test]
fn trigger_ddl_clauses_and_alter_trigger_roundtrip_ast() {
  let sql = "CREATE OR REPLACE TRIGGER audit_upd \
             AFTER UPDATE OF a, b ON public.orders \
             REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows \
             FOR EACH STATEMENT \
             WHEN (true) \
             EXECUTE FUNCTION public.audit_fn('x', 1)";
  let parsed = parse(sql).expect("parse trigger");
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Trigger(def) = &create.object else {
    panic!("expected CREATE TRIGGER");
  };
  assert!(def.or_replace);
  assert!(!def.is_constraint);
  assert_eq!(def.timing, Some(TriggerTiming::After));
  assert!(!def.for_each_row);
  assert_eq!(def.update_col_li.len(), 2);
  assert!(def.referencing_old.is_some());
  assert!(def.referencing_new.is_some());
  assert!(!def.referencing_has_row);
  assert!(def.when.is_some());
  assert_eq!(parsed.arena.list_slice(def.arg_li).len(), 2);

  let row_ref_sql = "CREATE TRIGGER r_ref AFTER INSERT ON orders \
                     REFERENCING NEW ROW AS nr FOR EACH ROW EXECUTE FUNCTION fn()";
  let row_ref_parsed = parse(row_ref_sql).expect("parse row referencing trigger");
  let Stmt::Create(row_ref_create) = only_stmt(row_ref_sql, &row_ref_parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Trigger(row_ref_def) = &row_ref_create.object else {
    panic!("expected CREATE TRIGGER");
  };
  assert!(row_ref_def.referencing_has_row);
  assert!(row_ref_def.referencing_new.is_some());

  let csql = "CREATE CONSTRAINT TRIGGER fk_chk \
              AFTER INSERT OR UPDATE ON child \
              FROM parent \
              DEFERRABLE INITIALLY DEFERRED \
              FOR EACH ROW EXECUTE FUNCTION chk_fn()";
  let cparsed = parse(csql).expect("parse constraint trigger");
  let Stmt::Create(ccreate) = only_stmt(csql, &cparsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Trigger(cdef) = &ccreate.object else {
    panic!("expected CREATE CONSTRAINT TRIGGER");
  };
  assert!(cdef.is_constraint);
  assert!(cdef.from_table.is_some());
  assert_eq!(cdef.deferrable, Some(true));
  assert_eq!(cdef.initially_deferred, Some(true));
  assert!(cdef.for_each_row);

  for (alter_sql, expected_enable, expected_target) in [
    (
      "ALTER TABLE orders ENABLE TRIGGER tr_a",
      TriggerEnable::Origin,
      TriggerTarget::Named,
    ),
    (
      "ALTER TABLE orders ENABLE REPLICA TRIGGER ALL",
      TriggerEnable::Replica,
      TriggerTarget::All,
    ),
    (
      "ALTER TABLE orders ENABLE ALWAYS TRIGGER USER",
      TriggerEnable::Always,
      TriggerTarget::User,
    ),
    (
      "ALTER TABLE orders DISABLE TRIGGER tr_a",
      TriggerEnable::Disabled,
      TriggerTarget::Named,
    ),
  ] {
    let aparsed = parse(alter_sql).expect("parse alter table trigger");
    let action_li = alter_action_li(alter_sql, &aparsed);
    assert_eq!(action_li.len(), 1, "{alter_sql}");
    assert_eq!(action_li[0].kind, AlterActionKind::TriggerState);
    assert_eq!(
      action_li[0].detail,
      AlterActionDetail::TriggerState {
        enable: expected_enable,
        target: expected_target,
      }
    );
  }

  let rsql = "ALTER TRIGGER tr_a ON public.orders RENAME TO tr_b";
  let rparsed = parse(rsql).expect("parse alter trigger rename");
  let Stmt::Alter(ralter) = only_stmt(rsql, &rparsed) else {
    panic!("expected ALTER");
  };
  let AlterObject::Trigger(rdef) = &ralter.object else {
    panic!("expected ALTER TRIGGER");
  };
  assert!(matches!(rdef.action, AlterTriggerAction::Rename(_)));
}

#[test]
fn partition_and_owner_actions_are_structured() {
  let sql = "ALTER TABLE t OWNER TO r";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  assert_eq!(action_li[0].kind, AlterActionKind::Owner);
  let AlterActionDetail::Owner(role_li) = action_li[0].detail else {
    panic!("expected structured owner role");
  };
  assert_eq!(parsed.arena.list_slice(role_li).len(), 1);
  assert_eq!(action_li[0].tail, "");

  let sql = "ALTER TABLE t ATTACH PARTITION p FOR VALUES FROM (1) TO (10)";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  assert_eq!(action_li[0].kind, AlterActionKind::AttachPartition);
  let AlterActionDetail::AttachPartition { bound, .. } = &action_li[0].detail else {
    panic!("expected structured attach partition");
  };
  assert!(matches!(bound, Some(PartitionBound::Range { .. })));
  assert_eq!(action_li[0].tail, "");

  let sql = "ALTER TABLE t DETACH PARTITION s1.\"p 1\";";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  assert_eq!(action_li[0].kind, AlterActionKind::DetachPartition);
  let AlterActionDetail::DetachPartition { child } = &action_li[0].detail else {
    panic!("expected structured detach partition");
  };
  assert_eq!(parsed.arena.list_slice(*child).len(), 2);
}

#[test]
fn partition_list_bound_keeps_literal_commas() {
  let sql = "CREATE TABLE child PARTITION OF parent FOR VALUES IN ('a,b', 'TOMORROW')";
  let parsed = parse(sql).expect("parse");
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Table(table) = &create.object else {
    panic!("expected CREATE TABLE");
  };
  let Some(TablePartition::Of(of)) = &table.partition else {
    panic!("expected PARTITION OF");
  };
  let PartitionBound::List { value_li } = &of.bound else {
    panic!("expected LIST bound");
  };
  assert_eq!(parsed.arena.list_slice(*value_li).len(), 2);
}

#[test]
fn validate_constraint_action_is_typed() {
  let sql = "ALTER TABLE t VALIDATE CONSTRAINT chk_pos";
  let parsed = parse(sql).expect("parse");
  let action_li = alter_action_li(sql, &parsed);
  let [action] = action_li.as_slice() else {
    panic!("expected one action");
  };
  assert_eq!(action.kind, AlterActionKind::ValidateConstraint);
  assert_eq!(action.detail, AlterActionDetail::None);
  assert_eq!(action.tail, "");
  let name_li: Vec<&str> = parsed
    .arena
    .list_slice(action.name)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect();
  assert_eq!(name_li, vec!["chk_pos"]);
  assert_eq!(action.span.slice(sql), "VALIDATE CONSTRAINT chk_pos");
}

#[test]
fn sequence_persistence_and_rule_firing_are_typed() {
  for (keyword, logged) in [("LOGGED", true), ("UNLOGGED", false)] {
    let sql = format!("ALTER SEQUENCE s SET {keyword}");
    let parsed = parse(&sql).unwrap();
    let actions = alter_action_li(&sql, &parsed);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].detail, AlterActionDetail::SequenceLogged(logged));
  }
  for (kind, enable) in [
    ("ENABLE", TriggerEnable::Origin),
    ("ENABLE REPLICA", TriggerEnable::Replica),
    ("ENABLE ALWAYS", TriggerEnable::Always),
    ("DISABLE", TriggerEnable::Disabled),
  ] {
    let sql = format!("ALTER TABLE t {kind} RULE rule1");
    let parsed = parse(&sql).unwrap();
    let actions = alter_action_li(&sql, &parsed);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].detail, AlterActionDetail::RuleState(enable));
    let [name] = parsed.arena.list_slice(actions[0].name) else {
      panic!("expected one rule");
    };
    assert!(matches!(parsed.arena.node(*name), Node::Ident(id) if id.as_str()=="rule1"));
  }
  for sql in [
    "ALTER SEQUENCE s SET",
    "ALTER SEQUENCE s SET LOGGED UNLOGGED",
    "ALTER SEQUENCE s CACHE 42 SET LOGGED",
    "ALTER TABLE t ENABLE REPLICA RULE",
    "ALTER TABLE t ENABLE RULE r extra",
    "ALTER TABLE t DISABLE ALWAYS RULE r",
  ] {
    assert!(parse(sql).is_err(), "{sql}");
  }
}

#[test]
fn default_privilege_object_and_schema_list_are_preserved() {
  use anydb_pg_parser::DefaultPrivilegeObject;
  for (keyword, expected) in [
    ("SCHEMAS", DefaultPrivilegeObject::Schema),
    ("TYPES", DefaultPrivilegeObject::Type),
    ("LARGE OBJECTS", DefaultPrivilegeObject::LargeObject),
  ] {
    for (verb, prep, revoke) in [("GRANT", "TO", false), ("REVOKE", "FROM", true)] {
      let sql =
        format!("ALTER DEFAULT PRIVILEGES FOR ROLE alice {verb} ALL ON {keyword} {prep} public");
      let parsed = parse(&sql).unwrap();
      let Stmt::Alter(alter) = only_stmt(&sql, &parsed) else {
        panic!("expected ALTER");
      };
      let AlterObject::DefaultPrivileges(def) = &alter.object else {
        panic!("expected privileges");
      };
      assert_eq!(def.object, expected);
      assert_eq!(def.revoke, revoke);
      assert!(def.owner_role.is_some());
    }
  }
  let sql = "ALTER DEFAULT PRIVILEGES IN SCHEMA a,a,b GRANT SELECT ON TABLES TO public,public";
  let parsed = parse(sql).unwrap();
  let Stmt::Alter(alter) = only_stmt(sql, &parsed) else {
    panic!("expected ALTER");
  };
  let AlterObject::DefaultPrivileges(def) = &alter.object else {
    panic!("expected privileges");
  };
  assert_eq!(def.object, DefaultPrivilegeObject::Table);
  assert_eq!(parsed.arena.list_slice(def.schema.unwrap()).len(), 3);
  assert_eq!(parsed.arena.list_slice(def.grantee_li).len(), 2);
  for clause in [
    "GRANT ALL ON LARGE TO public",
    "GRANT ALL ON TYPES TO",
    "GRANT ON TYPES TO public",
    "IN SCHEMA a, GRANT SELECT ON TABLES TO public",
  ] {
    assert!(
      parse(&format!("ALTER DEFAULT PRIVILEGES {clause}")).is_err(),
      "{clause}"
    );
  }
}

#[test]
fn ur7_20_default_privilege_modifier_and_owner_list() {
  for (action, revoke, option, behavior) in [
    ("GRANT SELECT ON TABLES TO bob", false, false, None),
    (
      "GRANT ALL PRIVILEGES ON TABLES TO bob WITH GRANT OPTION",
      false,
      true,
      None,
    ),
    ("REVOKE SELECT ON TABLES FROM bob", true, false, None),
    (
      "REVOKE GRANT OPTION FOR SELECT ON TABLES FROM bob",
      true,
      true,
      None,
    ),
    (
      "REVOKE SELECT ON TABLES FROM bob CASCADE",
      true,
      false,
      Some(DropBehavior::Cascade),
    ),
    (
      "REVOKE GRANT OPTION FOR SELECT ON TABLES FROM bob RESTRICT",
      true,
      true,
      Some(DropBehavior::Restrict),
    ),
  ] {
    let sql = format!("ALTER DEFAULT PRIVILEGES FOR ROLE alice,carol {action}");
    let parsed = parse(&sql).unwrap();
    let Stmt::Alter(alter) = only_stmt(&sql, &parsed) else {
      panic!("expected ALTER");
    };
    let AlterObject::DefaultPrivileges(def) = &alter.object else {
      panic!("expected default privileges");
    };
    assert_eq!(
      (def.revoke, def.grant_option, def.behavior),
      (revoke, option, behavior),
      "{sql}"
    );
    let owner_li = parsed.arena.list_slice(def.owner_role.unwrap());
    assert_eq!(owner_li.len(), 2);
    for (&id, name) in owner_li.iter().zip(["alice", "carol"]) {
      assert!(matches!(parsed.arena.node(id), Node::Ident(i) if i.as_str() == name));
    }
  }
  for action in [
    "GRANT SELECT ON TABLES TO bob CASCADE",
    "GRANT SELECT ON TABLES TO bob RESTRICT",
    "REVOKE SELECT ON TABLES FROM bob WITH GRANT OPTION",
    "REVOKE GRANT OPTION SELECT ON TABLES FROM bob",
    "GRANT SELECT INSERT ON TABLES TO bob",
    "FOR ROLE alice FOR USER carol GRANT SELECT ON TABLES TO bob",
    "FOR ROLE alice.carol GRANT SELECT ON TABLES TO bob",
  ] {
    let sql = format!("ALTER DEFAULT PRIVILEGES {action}");
    assert!(
      matches!(parse(&sql), Err(err) if err.sqlstate() == "42601"),
      "{sql}"
    );
  }
}

#[test]
fn ul1_26_membership_options_do_not_become_grantees() {
  for (sql, expected) in [
    (
      r#"GRANT "inherit" TO "with", "set" WITH INHERIT FALSE, SET TRUE, ADMIN OPTION"#,
      (Some(true), Some(false), Some(true)),
    ),
    (
      r#"REVOKE INHERIT OPTION FOR "inherit" FROM "with", "set" CASCADE"#,
      (None, Some(false), None),
    ),
    (r#"GRANT "inherit" TO "with", "set""#, (None, None, None)),
    (r#"REVOKE "inherit" FROM "with", "set""#, (None, None, None)),
  ] {
    let parsed = parse(sql).expect("parse membership");
    let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
      panic!("expected membership statement for {sql}");
    };
    assert!(grant.object.is_none() && !grant.grant_option, "{sql}");
    assert_eq!(
      parsed.arena.list_slice(grant.privilege_li).len(),
      1,
      "{sql}"
    );
    assert_eq!(parsed.arena.list_slice(grant.role_li).len(), 2, "{sql}");
    let opts = (
      grant.role_options.admin(),
      grant.role_options.inherit(),
      grant.role_options.set_role(),
    );
    assert_eq!(opts, expected, "{sql}");
  }
  for sql in [
    "GRANT owner_a TO member_a WITH INHERIT TRUE, INHERIT FALSE",
    "GRANT owner_a TO member_a WITH INHERIT",
    "GRANT owner_a TO member_a WITH INHERIT FALSE, SET",
    "GRANT owner_a TO member_a WITH ADMIN OPTION member_b",
    r#"GRANT owner_a TO member_a WITH "inherit" FALSE"#,
    "REVOKE INHERIT OPTION owner_a FROM member_a",
    r#"REVOKE "inherit" OPTION FOR owner_a FROM member_a"#,
  ] {
    assert!(parse(sql).is_err(), "{sql}");
  }
}
