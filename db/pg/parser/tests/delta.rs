//! Issue 15 delta: orgs and logical replication DDL.

use anydb_pg_parser::{
  AlterObject, AstArena, CreateObject, DropKind, DropStmt, ErrorKind, Node, NodeList, OrgAction,
  PublicationAction, RoleDef, Stmt, SubscriptionAction, parse,
};

mod common;

/// Parses `sql` and returns it, failing the test when rejected.
macro_rules! parsed {
  ($sql:expr) => {
    match parse($sql) {
      Ok(parsed) => parsed,
      Err(error) => {
        panic!("{}: {error}", $sql);
      }
    }
  };
}

#[test]
fn org_ddl_and_session() {
  let parsed = parsed!("CREATE ORG IF NOT EXISTS acme WITH (region = 'us', shard = 3)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE ORG");
  };
  let CreateObject::Org(org) = &create.object else {
    panic!("expected org object");
  };
  assert!(org.if_not_exists);
  assert_eq!(parsed.arena.list_slice(org.name).len(), 1);
  assert_eq!(parsed.arena.list_slice(org.option_li).len(), 2);

  let parsed = parsed!("ALTER ORG IF EXISTS acme SET (region = 'eu')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER ORG");
  };
  let AlterObject::Org(org) = &alter.object else {
    panic!("expected ALTER ORG");
  };
  assert_eq!(org.action, OrgAction::Set);
  assert_eq!(parsed.arena.list_slice(org.option_li).len(), 1);
  let option = parsed.arena.list_slice(org.option_li)[0];
  let Node::Option(option) = parsed.arena.node(option) else {
    panic!("expected org option");
  };
  assert_eq!(option.name.as_str(), "region");

  let parsed = parsed!("ALTER ORG acme RENAME TO acme2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER ORG");
  };
  let AlterObject::Org(org) = &alter.object else {
    panic!("expected ALTER ORG");
  };
  assert_eq!(org.action, OrgAction::Rename);
  assert!(org.new_name.is_some());

  let parsed = parsed!("DROP ORG IF EXISTS acme CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP ORG");
  };
  assert_eq!(drop.kind, DropKind::Org);
  assert!(drop.if_exists);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 1);

  let parsed = parsed!("USE ORG acme");
  let Stmt::UseOrg(use_org) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected USE ORG");
  };
  assert_eq!(parsed.arena.list_slice(use_org.name).len(), 1);

  for sql in [
    "SET org = 'acme'",
    "SET search_path TO app, public",
    "SET statement_timeout = 5000",
    "SET lock_timeout = 100",
    "SET transaction_timeout = 1000",
    "SET idle_in_transaction_session_timeout = 1000",
    "SET idle_session_timeout = 1000",
    "SHOW org",
    "RESET org",
  ] {
    let parsed = parsed!(sql);
    assert!(matches!(
      parsed.stmt(parsed.stmt_li[0]),
      Stmt::Set(_) | Stmt::Show(_) | Stmt::Reset(_)
    ));
  }

  let parsed = parsed!("SET org = 'acme'");
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SET");
  };
  let name = parsed.arena.list_slice(set.name)[0];
  let Node::Ident(name) = parsed.arena.node(name) else {
    panic!("expected SET name");
  };
  assert_eq!(name.as_str(), "org");
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);
}

#[test]
fn publication_ddl() {
  let parsed = parsed!("CREATE PUBLICATION everything FOR ALL TABLES WITH (publish = 'insert')");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    panic!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed =
    parsed!("CREATE PUBLICATION p FOR TABLE t (a, b) WHERE (a > 0), u WHERE (b IS NOT NULL)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    panic!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);
  let first = parsed.arena.list_slice(publication.table_li)[0];
  let Node::PublicationTable(table) = parsed.arena.node(first) else {
    panic!("expected publication table");
  };
  assert_eq!(parsed.arena.list_slice(table.column_li).len(), 2);
  assert!(table.where_clause.is_some());

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLES IN SCHEMA app, audit");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    panic!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 2);

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLE t1, TABLES IN SCHEMA s1");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    panic!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t1, t2)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    panic!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.except_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLES IN SCHEMA s1");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p SET ALL TABLES, ALL SEQUENCES");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetTable);
  assert!(publication.all_relation && publication.all_sequence);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO CURRENT_USER");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  let Some(owner) = publication.owner.as_ref() else {
    panic!("expected publication owner");
  };
  let owner = parsed.arena.list_slice(*owner)[0];
  let Node::Ident(owner) = parsed.arena.node(owner) else {
    panic!("expected owner name");
  };
  assert_eq!(owner.as_str(), "current_user");

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLE t (a), u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p SET (publish = 'update')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetOption);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p DROP TABLE t, u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::DropTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  assert!(publication.owner.is_some());

  let parsed = parsed!("ALTER PUBLICATION p RENAME TO p2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    panic!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Rename);
  assert!(publication.new_name.is_some());

  let parsed = parsed!("DROP PUBLICATION IF EXISTS p, q CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP PUBLICATION");
  };
  assert_eq!(drop.kind, DropKind::Publication);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 2);
}

#[test]
fn subscription_ddl() {
  let parsed = parsed!(
    "CREATE SUBSCRIPTION s CONNECTION 'host=localhost dbname=app' PUBLICATION p, q \
     WITH (copy_data = true)"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE SUBSCRIPTION");
  };
  let CreateObject::Subscription(subscription) = &create.object else {
    panic!("expected subscription");
  };
  assert!(subscription.conninfo.is_some());
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s CONNECTION 'host=db2'");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Connection);
  assert!(subscription.conninfo.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s SET PUBLICATION p, q WITH (refresh = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetPublication);
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s REFRESH PUBLICATION WITH (copy_data = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::RefreshPublication);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  for (sql, action) in [
    ("ALTER SUBSCRIPTION s ENABLE", SubscriptionAction::Enable),
    ("ALTER SUBSCRIPTION s DISABLE", SubscriptionAction::Disable),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
      panic!("expected ALTER SUBSCRIPTION");
    };
    let AlterObject::Subscription(subscription) = &alter.object else {
      panic!("expected ALTER SUBSCRIPTION");
    };
    assert_eq!(subscription.action, action);
  }

  let parsed = parsed!("ALTER SUBSCRIPTION s SET (slot_name = 's_slot')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetOption);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Owner);
  assert!(subscription.owner.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s RENAME TO s2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    panic!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Rename);
  assert!(subscription.new_name.is_some());

  let parsed = parsed!("DROP SUBSCRIPTION IF EXISTS s RESTRICT");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP SUBSCRIPTION");
  };
  assert_eq!(drop.kind, DropKind::Subscription);
  assert!(drop.if_exists);
}

#[test]
fn base0_admin_ddl_parsing() {
  let drop_db = parsed!(r#"DROP DATABASE IF EXISTS "site$1" WITH (FORCE)"#);
  let Stmt::Drop(drop) = drop_db.stmt(drop_db.stmt_li[0]) else {
    panic!("expected DROP DATABASE");
  };
  assert_eq!(drop.kind, DropKind::Database);
  assert!(drop.if_exists);
  assert!(drop.force);
  let names = drop_db.arena.list_slice(drop.name_li);
  assert_eq!(names.len(), 1);
  let Node::Name { part_li, .. } = drop_db.arena.node(names[0]) else {
    panic!("expected database name node");
  };
  let parts = drop_db.arena.list_slice(*part_li);
  assert_eq!(parts.len(), 1);
  let Node::Ident(ident) = drop_db.arena.node(parts[0]) else {
    panic!("expected database ident");
  };
  assert_eq!(ident.name.as_str(), "site$1");

  let drop_owned = parsed!(r#"DROP OWNED BY "site$1$sub""#);
  assert!(matches!(
    drop_owned.stmt(drop_owned.stmt_li[0]),
    Stmt::Drop(DropStmt {
      kind: DropKind::Owned,
      ..
    })
  ));

  let reassign = parsed!(r#"REASSIGN OWNED BY "site$1$sub" TO "site$1""#);
  assert!(matches!(
    reassign.stmt(reassign.stmt_li[0]),
    Stmt::ReassignOwned(_)
  ));

  for sql in [
    r#"CREATE OPERATOR CLASS public.u64_minmax_ops DEFAULT FOR TYPE public.u64 USING brin AS OPERATOR 1 <, FUNCTION 1 brin_minmax_opcinfo(internal)"#,
    r#"ALTER DATABASE "site$tpl" IS_TEMPLATE = true ALLOW_CONNECTIONS = false"#,
    r#"ALTER DATABASE "site$1" OWNER TO "site$1""#,
    r#"ALTER ROLE "site$1$app" SET role = 'site$1'"#,
    r#"ALTER ROLE "site$1$app" NOLOGIN"#,
    r#"ALTER ROLE "site$1$app" WITH PASSWORD 'secret'"#,
    r#"ALTER SCHEMA public OWNER TO "site$1""#,
    r#"ALTER DEFAULT PRIVILEGES FOR ROLE "site$1" IN SCHEMA public GRANT SELECT ON TABLES TO "site$1$ro""#,
    r#"ALTER TABLE public.uid OWNER TO "site$1""#,
    r#"ALTER VIEW public.v OWNER TO "site$1""#,
    r#"ALTER MATERIALIZED VIEW public.mv OWNER TO "site$1""#,
    r#"ALTER SEQUENCE public.uid_id_seq OWNER TO "site$1""#,
    r#"ALTER FUNCTION public.f(u64) OWNER TO "site$1""#,
    r#"ALTER PROCEDURE public.p(u64) OWNER TO "site$1""#,
    r#"ALTER AGGREGATE public.a(u64) OWNER TO "site$1""#,
    r#"GRANT CONNECT, TEMP ON DATABASE "site$1" TO "site$1""#,
    r#"GRANT SELECT ON ALL TABLES IN SCHEMA public TO "site$1$ro""#,
    r#"GRANT "site$1" TO "site$1$app""#,
    r#"REVOKE CREATE ON SCHEMA public FROM PUBLIC"#,
  ] {
    let _ = parsed!(sql);
  }
}

#[test]
fn drop_database_with_options_is_strict() {
  // `WITH` must be followed by a parenthesised option list for DROP DATABASE.
  let err = parse("DROP DATABASE app WITH").expect_err("expected syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);
  // A bare `WITH (FORCE)` is accepted only for databases.
  let err = parse("DROP TABLE app WITH (FORCE)").expect_err("expected syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);
  // Unknown options are rejected instead of being skipped silently.
  let err = parse("DROP DATABASE app WITH (BOGUS)").expect_err("expected syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);

  let parsed = parsed!("DROP DATABASE app WITH (FORCE)");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP DATABASE");
  };
  assert!(drop.force);
  assert_eq!(drop.kind, DropKind::Database);
}

fn role_word_li(arena: &AstArena<'_>, list: NodeList) -> Vec<(String, bool)> {
  arena
    .list_slice(list)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Ident(ident) => (ident.as_str().to_owned(), ident.quoted),
      other => panic!("expected Node::Ident, got {other:?}"),
    })
    .collect()
}

#[test]
fn lg5_34_role_user_ast_spans_and_next_stmt() {
  struct RoleCase<'a> {
    sql: &'a str,
    is_create: bool,
    stmt_text: &'a str,
    def_text: &'a str,
    name: &'a [(&'a str, bool)],
    options: &'a [(&'a str, bool)],
    next_sql: &'a str,
  }

  let cases = [
    RoleCase {
      sql: r#"CREATE ROLE "Admin" WITH LOGIN "CustomOpt" SELECT; SELECT 1"#,
      is_create: true,
      stmt_text: r#"CREATE ROLE "Admin" WITH LOGIN "CustomOpt" SELECT"#,
      def_text: r#"ROLE "Admin" WITH LOGIN "CustomOpt" SELECT"#,
      name: &[("Admin", true)],
      options: &[("login", false), ("CustomOpt", true), ("select", false)],
      next_sql: "SELECT 1",
    },
    RoleCase {
      sql: r#"CREATE USER app_user NOCREATEDB "WITH" PASSWORD 'secret'; SELECT 2"#,
      is_create: true,
      stmt_text: r#"CREATE USER app_user NOCREATEDB "WITH" PASSWORD 'secret'"#,
      def_text: r#"USER app_user NOCREATEDB "WITH" PASSWORD 'secret'"#,
      name: &[("app_user", false)],
      options: &[("nocreatedb", false), ("WITH", true), ("password", false)],
      next_sql: "SELECT 2",
    },
    RoleCase {
      sql: r#"ALTER ROLE select WITH SUPERUSER "Tag"; SELECT 3"#,
      is_create: false,
      stmt_text: r#"ALTER ROLE select WITH SUPERUSER "Tag""#,
      def_text: r#"ROLE select WITH SUPERUSER "Tag""#,
      name: &[("select", false)],
      options: &[("superuser", false), ("Tag", true)],
      next_sql: "SELECT 3",
    },
    RoleCase {
      sql: r#"ALTER USER "SvcUser" NOLOGIN WHERE; SELECT 4"#,
      is_create: false,
      stmt_text: r#"ALTER USER "SvcUser" NOLOGIN WHERE"#,
      def_text: r#"USER "SvcUser" NOLOGIN WHERE"#,
      name: &[("SvcUser", true)],
      options: &[("nologin", false), ("where", false)],
      next_sql: "SELECT 4",
    },
    RoleCase {
      sql: "CREATE ROLE bare_role; SELECT 5",
      is_create: true,
      stmt_text: "CREATE ROLE bare_role",
      def_text: "ROLE bare_role",
      name: &[("bare_role", false)],
      options: &[],
      next_sql: "SELECT 5",
    },
  ];

  for case in cases {
    let parsed = parsed!(case.sql);
    assert_eq!(parsed.stmt_li.len(), 2, "{}", case.sql);

    let (stmt_span, def): (_, &RoleDef) = match parsed.stmt(parsed.stmt_li[0]) {
      Stmt::Create(create) if case.is_create => match &create.object {
        CreateObject::Role(def) => (create.span, def),
        other => panic!("{}: expected CreateObject::Role, got {other:?}", case.sql),
      },
      Stmt::Alter(alter) if !case.is_create => match &alter.object {
        AlterObject::Role(def) => (alter.span, def),
        other => panic!("{}: expected AlterObject::Role, got {other:?}", case.sql),
      },
      other => panic!("{}: unexpected stmt {other:?}", case.sql),
    };

    assert_eq!(stmt_span.slice(case.sql), case.stmt_text, "{}", case.sql);
    assert_eq!(def.span.slice(case.sql), case.def_text, "{}", case.sql);

    let want_name: Vec<(String, bool)> = case
      .name
      .iter()
      .map(|(s, q)| ((*s).to_owned(), *q))
      .collect();
    let want_opts: Vec<(String, bool)> = case
      .options
      .iter()
      .map(|(s, q)| ((*s).to_owned(), *q))
      .collect();
    assert_eq!(
      role_word_li(&parsed.arena, def.name),
      want_name,
      "{}",
      case.sql
    );
    assert_eq!(
      role_word_li(&parsed.arena, def.option_li),
      want_opts,
      "{}",
      case.sql
    );

    let Stmt::Select(next) = parsed.stmt(parsed.stmt_li[1]) else {
      panic!("{}: expected trailing SELECT", case.sql);
    };
    let next_start = case.sql.find(case.next_sql).expect("next stmt offset") as u32;
    assert_eq!(next.span.start(), next_start, "{}", case.sql);
    assert_eq!(next.span.slice(case.sql), case.next_sql, "{}", case.sql);
  }
}

#[test]
fn lg5_34_show_reset_ast_spans_and_next_stmt() {
  struct WordStmtCase {
    sql: &'static str,
    is_show: bool,
    stmt_text: &'static str,
    name: &'static [(&'static str, bool)],
    next_sql: &'static str,
  }

  let cases = [
    WordStmtCase {
      sql: r#"SHOW "CustomVar" SELECT; SELECT 1"#,
      is_show: true,
      stmt_text: r#"SHOW "CustomVar" SELECT"#,
      name: &[("CustomVar", true), ("select", false)],
      next_sql: "SELECT 1",
    },
    WordStmtCase {
      sql: r#"SHOW TIME ZONE; SELECT 2"#,
      is_show: true,
      stmt_text: "SHOW TIME ZONE",
      name: &[("time", false), ("zone", false)],
      next_sql: "SELECT 2",
    },
    WordStmtCase {
      sql: r#"RESET "CustomVar" WHERE; SELECT 3"#,
      is_show: false,
      stmt_text: r#"RESET "CustomVar" WHERE"#,
      name: &[("CustomVar", true), ("where", false)],
      next_sql: "SELECT 3",
    },
    WordStmtCase {
      sql: r#"RESET ALL; SELECT 4"#,
      is_show: false,
      stmt_text: "RESET ALL",
      name: &[("all", false)],
      next_sql: "SELECT 4",
    },
  ];

  for case in cases {
    let parsed = parsed!(case.sql);
    assert_eq!(parsed.stmt_li.len(), 2, "{}", case.sql);

    let (stmt_span, name) = match parsed.stmt(parsed.stmt_li[0]) {
      Stmt::Show(show) if case.is_show => (show.span, show.name),
      Stmt::Reset(reset) if !case.is_show => (reset.span, reset.name),
      other => panic!("{}: unexpected stmt {other:?}", case.sql),
    };
    assert_eq!(stmt_span.slice(case.sql), case.stmt_text, "{}", case.sql);

    let want_name: Vec<(String, bool)> = case
      .name
      .iter()
      .map(|(s, q)| ((*s).to_owned(), *q))
      .collect();
    assert_eq!(role_word_li(&parsed.arena, name), want_name, "{}", case.sql);

    let Stmt::Select(next) = parsed.stmt(parsed.stmt_li[1]) else {
      panic!("{}: expected trailing SELECT", case.sql);
    };
    let next_start = case.sql.find(case.next_sql).expect("next stmt offset") as u32;
    assert_eq!(next.span.start(), next_start, "{}", case.sql);
    assert_eq!(next.span.slice(case.sql), case.next_sql, "{}", case.sql);
  }
}

#[test]
fn gv8_06_database_opts_structured_ast() {
  let parsed = parsed!(
    "CREATE DATABASE owner WITH TEMPLATE tpl_db OWNER alice ALLOW_CONNECTIONS = false IS_TEMPLATE = true"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE DATABASE");
  };
  let CreateObject::Database(def) = &create.object else {
    panic!("expected CreateObject::Database");
  };
  assert_eq!(def.opts.template.as_deref(), Some("tpl_db"));
  assert_eq!(def.opts.owner.as_deref(), Some("alice"));
  assert_eq!(def.opts.allow_connections, Some(false));
  assert_eq!(def.opts.is_template, Some(true));

  let parsed = parsed!(
    "ALTER DATABASE owner ALLOW_CONNECTIONS = false SET statement_timeout = '2s' RESET lock_timeout"
  );
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER DATABASE");
  };
  let AlterObject::Database(def) = &alter.object else {
    panic!("expected AlterObject::Database");
  };
  assert_eq!(def.opts.allow_connections, Some(false));
  assert_eq!(
    def.opts.set_param_li,
    vec![(String::from("statement_timeout"), String::from("2s"))]
  );
  assert_eq!(def.opts.reset_param_li, vec![String::from("lock_timeout")]);

  let parsed = parsed!("ALTER DATABASE app RENAME TO app_v2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER DATABASE");
  };
  let AlterObject::Database(def) = &alter.object else {
    panic!("expected AlterObject::Database");
  };
  assert_eq!(def.opts.rename_to.as_deref(), Some("app_v2"));

  let parsed = parsed!("DROP DATABASE with_force_named");
  let Stmt::Drop(drop_plain) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP DATABASE");
  };
  assert_eq!(drop_plain.kind, DropKind::Database);
  assert!(!drop_plain.force);

  let parsed = parsed!("DROP DATABASE app WITH (FORCE)");
  let Stmt::Drop(drop_force) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected DROP DATABASE WITH FORCE");
  };
  assert_eq!(drop_force.kind, DropKind::Database);
  assert!(drop_force.force);

  for (sql, want_force) in [
    ("DROP DATABASE app WITH (FORCE TRUE)", true),
    ("DROP DATABASE app WITH (FORCE FALSE)", false),
    ("DROP DATABASE app (FORCE)", true),
    ("DROP DATABASE app (FORCE FALSE)", false),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Drop(stmt) = parsed.stmt(parsed.stmt_li[0]) else {
      panic!("expected DROP DATABASE for {sql}");
    };
    assert_eq!(stmt.kind, DropKind::Database);
    assert_eq!(stmt.force, want_force, "{sql}");
  }

  let parsed = parsed!("ALTER DATABASE app SET search_path = s1, s2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER DATABASE SET search_path");
  };
  let AlterObject::Database(def) = &alter.object else {
    panic!("expected AlterObject::Database");
  };
  assert_eq!(
    def.opts.set_param_li,
    vec![(String::from("search_path"), String::from("s1, s2"))]
  );

  let parsed = parsed!("ALTER DATABASE app SET statement_timeout FROM CURRENT");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER DATABASE FROM CURRENT");
  };
  let AlterObject::Database(def) = &alter.object else {
    panic!("expected AlterObject::Database");
  };
  assert_eq!(
    def.opts.from_current_li,
    vec![String::from("statement_timeout")]
  );
}
