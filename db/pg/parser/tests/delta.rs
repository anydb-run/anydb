//! Issue 15 delta: tenants, logical replication, vector indexes and utility
//! statements.

use anydb_parser::{
  AlterActionKind, AlterObject, Constraint, CreateObject, DiscardKind, DropKind, ExplainOption,
  Expr, FromItem, IndexElem, Node, PublicationAction, ReplicationCmd, ReplicationKind, SetExpr,
  Stmt, SubscriptionAction, TenantAction, parse, parse_replication_cmd,
};

mod common;

/// Parses `sql` and returns it, failing the test when it is rejected.
macro_rules! parsed {
  ($sql:expr) => {
    match parse($sql) {
      Ok(parsed) => parsed,
      Err(error) => {
        unreachable!("{}: {error}", $sql);
      }
    }
  };
}

/// Parses `sql` as a replication command, failing the test when rejected.
macro_rules! repl {
  ($sql:expr) => {
    match parse_replication_cmd($sql) {
      Ok(cmd) => cmd,
      Err(error) => {
        unreachable!("{}: {error}", $sql);
      }
    }
  };
}

#[test]
fn tenant_ddl_and_session() {
  let parsed = parsed!("CREATE TENANT IF NOT EXISTS acme WITH (region = 'us', shard = 3)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE TENANT");
  };
  let CreateObject::Tenant(tenant) = &create.object else {
    unreachable!("expected tenant object");
  };
  assert!(tenant.if_not_exists);
  assert_eq!(parsed.arena.list_slice(tenant.name).len(), 1);
  assert_eq!(parsed.arena.list_slice(tenant.option_li).len(), 2);

  let parsed = parsed!("ALTER TENANT IF EXISTS acme SET (region = 'eu')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER TENANT");
  };
  let AlterObject::Tenant(tenant) = &alter.object else {
    unreachable!("expected ALTER TENANT");
  };
  assert_eq!(tenant.action, TenantAction::Set);
  assert_eq!(parsed.arena.list_slice(tenant.option_li).len(), 1);
  let option = parsed.arena.list_slice(tenant.option_li)[0];
  let Node::Option(option) = parsed.arena.node(option) else {
    unreachable!("expected tenant option");
  };
  assert_eq!(option.name.as_str(), "region");

  let parsed = parsed!("ALTER TENANT acme RENAME TO acme2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER TENANT");
  };
  let AlterObject::Tenant(tenant) = &alter.object else {
    unreachable!("expected ALTER TENANT");
  };
  assert_eq!(tenant.action, TenantAction::Rename);
  assert!(tenant.new_name.is_some());

  let parsed = parsed!("DROP TENANT IF EXISTS acme CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP TENANT");
  };
  assert_eq!(drop.kind, DropKind::Tenant);
  assert!(drop.if_exists);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 1);

  let parsed = parsed!("USE TENANT acme");
  let Stmt::UseTenant(use_tenant) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected USE TENANT");
  };
  assert_eq!(parsed.arena.list_slice(use_tenant.name).len(), 1);

  for sql in [
    "SET tenant = 'acme'",
    "SET search_path TO app, public",
    "SET statement_timeout = 5000",
    "SET lock_timeout = 100",
    "SET transaction_timeout = 1000",
    "SET idle_in_transaction_session_timeout = 1000",
    "SET idle_session_timeout = 1000",
    "SHOW tenant",
    "RESET tenant",
  ] {
    let parsed = parsed!(sql);
    assert!(matches!(
      parsed.stmt(parsed.stmt_li[0]),
      Stmt::Set(_) | Stmt::Show(_) | Stmt::Reset(_)
    ));
  }

  let parsed = parsed!("SET tenant = 'acme'");
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SET");
  };
  let name = parsed.arena.list_slice(set.name)[0];
  let Node::Ident(name) = parsed.arena.node(name) else {
    unreachable!("expected SET name");
  };
  assert_eq!(name.as_str(), "tenant");
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);
}

#[test]
fn publication_ddl() {
  let parsed = parsed!("CREATE PUBLICATION everything FOR ALL TABLES WITH (publish = 'insert')");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed =
    parsed!("CREATE PUBLICATION p FOR TABLE t (a, b) WHERE (a > 0), u WHERE (b IS NOT NULL)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);
  let first = parsed.arena.list_slice(publication.table_li)[0];
  let Node::PublicationTable(table) = parsed.arena.node(first) else {
    unreachable!("expected publication table");
  };
  assert_eq!(parsed.arena.list_slice(table.column_li).len(), 2);
  assert!(table.where_clause.is_some());

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLES IN SCHEMA app, audit");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 2);

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLE t1, TABLES IN SCHEMA s1");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t1, t2)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.except_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLES IN SCHEMA s1");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p SET ALL TABLES, ALL SEQUENCES");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetTable);
  assert!(publication.all_relation && publication.all_sequence);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO CURRENT_USER");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  let Some(owner) = publication.owner.as_ref() else {
    unreachable!("expected publication owner");
  };
  let owner = parsed.arena.list_slice(*owner)[0];
  let Node::Ident(owner) = parsed.arena.node(owner) else {
    unreachable!("expected owner name");
  };
  assert_eq!(owner.as_str(), "current_user");

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLE t (a), u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p SET (publish = 'update')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetOption);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p DROP TABLE t, u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::DropTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  assert!(publication.owner.is_some());

  let parsed = parsed!("ALTER PUBLICATION p RENAME TO p2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Rename);
  assert!(publication.new_name.is_some());

  let parsed = parsed!("DROP PUBLICATION IF EXISTS p, q CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP PUBLICATION");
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
    unreachable!("expected CREATE SUBSCRIPTION");
  };
  let CreateObject::Subscription(subscription) = &create.object else {
    unreachable!("expected subscription");
  };
  assert!(subscription.conninfo.is_some());
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s CONNECTION 'host=db2'");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Connection);
  assert!(subscription.conninfo.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s SET PUBLICATION p, q WITH (refresh = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetPublication);
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s REFRESH PUBLICATION WITH (copy_data = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::RefreshPublication);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  for (sql, action) in [
    ("ALTER SUBSCRIPTION s ENABLE", SubscriptionAction::Enable),
    ("ALTER SUBSCRIPTION s DISABLE", SubscriptionAction::Disable),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
      unreachable!("expected ALTER SUBSCRIPTION");
    };
    let AlterObject::Subscription(subscription) = &alter.object else {
      unreachable!("expected ALTER SUBSCRIPTION");
    };
    assert_eq!(subscription.action, action);
  }

  let parsed = parsed!("ALTER SUBSCRIPTION s SET (slot_name = 's_slot')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetOption);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Owner);
  assert!(subscription.owner.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s RENAME TO s2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Rename);
  assert!(subscription.new_name.is_some());

  let parsed = parsed!("DROP SUBSCRIPTION IF EXISTS s RESTRICT");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP SUBSCRIPTION");
  };
  assert_eq!(drop.kind, DropKind::Subscription);
  assert!(drop.if_exists);
}

#[test]
fn replication_protocol() {
  let cmd = repl!("IDENTIFY_SYSTEM");
  assert!(matches!(cmd, ReplicationCmd::IdentifySystem { .. }));

  let cmd = repl!("TIMELINE_HISTORY 42");
  let ReplicationCmd::TimelineHistory { tli, .. } = cmd else {
    unreachable!("expected TIMELINE_HISTORY");
  };
  assert_eq!(tli, 42);

  let cmd = repl!(
    "CREATE_REPLICATION_SLOT slot1 TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export', TWO_PHASE)"
  );
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert!(slot.temporary);
  assert_eq!(slot.kind, ReplicationKind::Logical);
  assert_eq!(slot.plugin, Some("pgoutput"));
  assert_eq!(slot.option_li.len(), 2);
  assert_eq!(slot.option_li[0].name, "SNAPSHOT");
  assert_eq!(slot.option_li[0].value.as_deref(), Some("export"));
  assert_eq!(slot.option_li[1].name, "TWO_PHASE");
  assert!(slot.option_li[1].value.is_none());

  let cmd = repl!("CREATE_REPLICATION_SLOT slot2 PHYSICAL EXPORT_SNAPSHOT");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert!(!slot.temporary);
  assert_eq!(slot.kind, ReplicationKind::Physical);
  assert!(slot.plugin.is_none());
  assert_eq!(slot.option_li.len(), 1);
  assert_eq!(slot.option_li[0].name, "EXPORT_SNAPSHOT");

  let cmd = repl!("CREATE_REPLICATION_SLOT slot2 PHYSICAL RESERVE_WAL");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li.len(), 1);
  assert_eq!(slot.option_li[0].name, "RESERVE_WAL");

  for flag in ["NOEXPORT_SNAPSHOT", "USE_SNAPSHOT"] {
    let sql = format!("CREATE_REPLICATION_SLOT slot3 LOGICAL pgoutput {flag}");
    let cmd = repl!(sql.as_str());
    let ReplicationCmd::CreateSlot(slot) = cmd else {
      unreachable!("expected CREATE_REPLICATION_SLOT");
    };
    assert_eq!(slot.option_li.len(), 1);
    assert_eq!(slot.option_li[0].name, flag);
  }

  let cmd = repl!("DROP_REPLICATION_SLOT slot1 WAIT");
  let ReplicationCmd::DropSlot(slot) = cmd else {
    unreachable!("expected DROP_REPLICATION_SLOT");
  };
  assert_eq!(slot.slot_name, "slot1");
  assert!(slot.wait);

  let cmd = repl!(
    "START_REPLICATION SLOT slot1 LOGICAL 0/16B6C50 (proto_version '1', publication_names 'pub')"
  );
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert_eq!(start.slot_name, Some("slot1"));
  assert_eq!(start.kind, Some(ReplicationKind::Logical));
  assert_eq!(start.lsn, "0/16B6C50");
  assert_eq!(start.option_li.len(), 2);
  assert_eq!(start.option_li[0].value.as_deref(), Some("1"));
  assert_eq!(start.option_li[1].value.as_deref(), Some("pub"));

  let cmd = repl!("START_REPLICATION PHYSICAL 0/0");
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert!(start.slot_name.is_none());
  assert_eq!(start.kind, Some(ReplicationKind::Physical));
  assert_eq!(start.lsn, "0/0");
  assert!(start.option_li.is_empty());

  let cmd = repl!("START_REPLICATION PHYSICAL 0/16B3748 TIMELINE 1");
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert_eq!(start.lsn, "0/16B3748");
  assert_eq!(start.timeline, Some(1));
}

#[test]
fn replication_protocol_errors() {
  for sql in [
    "START_REPLICATION PHYSICAL not_an_lsn",
    "START_REPLICATION PHYSICAL 0/zzz",
    "START_REPLICATION PHYSICAL 0/123456789",
    "START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1' publication_names 'pub')",
    "CREATE_REPLICATION_SLOT s",
    "CREATE_REPLICATION_SLOT s PHYSICAL bogus",
  ] {
    assert!(parse_replication_cmd(sql).is_err(), "{sql}");
  }
}

#[test]
fn vector_operator_and_index() {
  for (sql, op) in [
    ("SELECT embedding <-> '[1,2,3]' AS dist FROM t", "<->"),
    ("SELECT embedding <=> '[1,2,3]' FROM t", "<=>"),
    ("SELECT embedding <#> '[1,2,3]' FROM t", "<#>"),
    ("SELECT embedding <+> '[1,2,3]' FROM t", "<+>"),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
      unreachable!("expected SELECT");
    };
    let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
      unreachable!("expected select core");
    };
    let target = parsed.arena.list_slice(core.target_li)[0];
    let Node::Target(target) = parsed.arena.node(target) else {
      unreachable!("expected target");
    };
    let Expr::Binary { op: actual, .. } = parsed.arena.expr(target.expr) else {
      unreachable!("expected binary expression");
    };
    assert_eq!(actual.as_str(), op);
  }

  let parsed = parsed!(
    "SELECT * FROM t WHERE embedding <=> $1 < 0.5 ORDER BY embedding <-> '[1,2,3]' LIMIT 10"
  );
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SELECT");
  };
  let Node::OrderBy(item) = parsed
    .arena
    .node(parsed.arena.list_slice(select.order_li)[0])
  else {
    unreachable!("expected ORDER BY item");
  };
  let Expr::Binary { op, .. } = parsed.arena.expr(item.expr) else {
    unreachable!("expected binary order key");
  };
  assert_eq!(op.as_str(), "<->");

  let parsed = parsed!(
    "CREATE INDEX idx ON items USING hnsw (embedding vector_cosine_ops) \
     WITH (m = 16, ef_construction = 64)"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    unreachable!("expected index");
  };
  assert_eq!(parsed.arena.list_slice(index.method).len(), 1);
  assert_eq!(parsed.arena.list_slice(index.option_li).len(), 2);
  let method = parsed.arena.list_slice(index.method)[0];
  let Node::Ident(method) = parsed.arena.node(method) else {
    unreachable!("expected index method");
  };
  assert_eq!(method.as_str(), "hnsw");
  let Node::IndexElem(IndexElem { opclass, .. }) = parsed
    .arena
    .node(parsed.arena.list_slice(index.element_li)[0])
  else {
    unreachable!("expected index element");
  };
  assert_eq!(parsed.arena.list_slice(*opclass).len(), 1);
  let opclass = parsed.arena.list_slice(*opclass)[0];
  let Node::Ident(opclass) = parsed.arena.node(opclass) else {
    unreachable!("expected operator class");
  };
  assert_eq!(opclass.as_str(), "vector_cosine_ops");

  let parsed = parsed!(
    "CREATE UNIQUE INDEX CONCURRENTLY idx ON items USING ivfflat \
     (embedding vector_l2_ops DESC NULLS LAST) INCLUDE (id) WITH (lists = 100) WHERE id > 0"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    unreachable!("expected index");
  };
  assert!(index.unique && index.concurrently);
  assert_eq!(parsed.arena.list_slice(index.include_li).len(), 1);
  assert!(index.where_clause.is_some());

  let parsed = parsed!("CREATE INDEX idx ON items USING hnsw (embedding vector_ip_ops)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    unreachable!("expected index");
  };
  let Node::IndexElem(IndexElem { opclass, .. }) = parsed
    .arena
    .node(parsed.arena.list_slice(index.element_li)[0])
  else {
    unreachable!("expected index element");
  };
  let opclass = parsed.arena.list_slice(*opclass)[0];
  let Node::Ident(opclass) = parsed.arena.node(opclass) else {
    unreachable!("expected operator class");
  };
  assert_eq!(opclass.as_str(), "vector_ip_ops");
}

#[test]
fn unique_nulls_and_virtual_column() {
  let parsed = parsed!(
    "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 1) VIRTUAL, \
     UNIQUE NULLS NOT DISTINCT (a))"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE TABLE");
  };
  let CreateObject::Table(table) = &create.object else {
    unreachable!("expected table");
  };
  let column = parsed.arena.list_slice(table.element_li)[1];
  let Node::Column(column) = parsed.arena.node(column) else {
    unreachable!("expected column");
  };
  let constraint = parsed.arena.list_slice(column.constraint_li)[0];
  let Node::Constraint { node, .. } = parsed.arena.node(constraint) else {
    unreachable!("expected constraint");
  };
  assert!(matches!(
    node,
    Constraint::Generated {
      stored: Some(false),
      ..
    }
  ));

  let parsed = parsed!("ALTER TABLE t ADD CONSTRAINT uq UNIQUE NULLS NOT DISTINCT (a)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER TABLE");
  };
  let AlterObject::Table(table) = &alter.object else {
    unreachable!("expected ALTER TABLE");
  };
  let action = parsed.arena.list_slice(table.action_li)[0];
  let Node::AlterAction(action) = parsed.arena.node(action) else {
    unreachable!("expected ALTER TABLE action");
  };
  assert_eq!(action.kind, AlterActionKind::AddConstraint);
  assert!(action.definition.is_some());
}

#[test]
fn ordinality_in_from_clause() {
  let parsed = parsed!("SELECT * FROM unnest(a) WITH ORDINALITY AS u(x, n)");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    unreachable!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    unreachable!("expected FROM item");
  };
  assert!(*with_ordinality);

  let parsed = parsed!("SELECT * FROM pg_catalog.unnest(a) WITH ORDINALITY AS u(x, n)");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    unreachable!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    unreachable!("expected FROM item");
  };
  assert!(*with_ordinality);

  let parsed =
    parsed!("SELECT * FROM ROWS FROM (unnest(a), generate_series(1, 3)) WITH ORDINALITY");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    unreachable!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    unreachable!("expected FROM item");
  };
  assert!(*with_ordinality);
}

#[test]
fn explain_option_list() {
  let parsed =
    parsed!("EXPLAIN (ANALYZE, BUFFERS, MEMORY, SERIALIZE BINARY, TIKV, FORMAT JSON) SELECT 1");
  let Stmt::Explain(explain) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected EXPLAIN");
  };
  let option_li = parsed.arena.list_slice(explain.option_li);
  assert_eq!(option_li.len(), 6);
  let mut name_li = Vec::new();
  for id in option_li {
    let Node::ExplainOption(ExplainOption { name, .. }) = parsed.arena.node(*id) else {
      unreachable!("expected EXPLAIN option");
    };
    name_li.push(name.as_str());
  }
  assert_eq!(
    name_li,
    [
      "analyze",
      "buffers",
      "memory",
      "serialize",
      "tikv",
      "format"
    ]
  );
}

#[test]
fn soft_keyword_identifier() {
  let parsed = parsed!("SELECT tenant, use FROM t");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    unreachable!("expected select core");
  };
  assert_eq!(parsed.arena.list_slice(core.target_li).len(), 2);

  let parsed = parsed!("CREATE TABLE tenant (use int)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE TABLE");
  };
  let CreateObject::Table(table) = &create.object else {
    unreachable!("expected table");
  };
  assert_eq!(parsed.arena.list_slice(table.element_li).len(), 1);
  let column = parsed.arena.list_slice(table.element_li)[0];
  let Node::Column(column) = parsed.arena.node(column) else {
    unreachable!("expected column");
  };
  assert_eq!(column.name.as_str(), "use");
}

#[test]
fn modelled_statement_trailing_junk_is_rejected() {
  for sql in [
    "CREATE TENANT acme bogus",
    "ALTER TENANT acme SET (region = 'eu') bogus",
    "CREATE PUBLICATION p FOR TABLE t bogus",
    "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p bogus",
    "ALTER PUBLICATION p OWNER TO alice bogus",
    "ALTER SUBSCRIPTION s ENABLE bogus",
    "VACUUM t bogus",
    "ANALYZE t bogus",
    "CALL p() bogus",
    "REFRESH MATERIALIZED VIEW mv bogus",
    "DISCARD ALL bogus",
    "DISCARD bogus",
  ] {
    assert!(parse(sql).is_err(), "{sql}");
  }
}

#[test]
fn multi_statement_simple_query() {
  let parsed = parsed!(
    "SELECT ';'; SELECT $$a;b$$; SELECT E'a\\';b'; SELECT 1 /* outer ; /* inner ; */ still ; */; \
     SELECT 2 -- trailing ;\n; ; SELECT 3"
  );
  assert_eq!(parsed.stmt_li.len(), 6);

  let parsed = parsed!(";;;");
  assert!(parsed.stmt_li.is_empty());
}

#[test]
fn structured_utility_stmt() {
  let parsed = parsed!("VACUUM (FULL, ANALYZE, VERBOSE) t (a, b), u");
  let Stmt::Vacuum(vacuum) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected VACUUM");
  };
  assert_eq!(parsed.arena.list_slice(vacuum.option_li).len(), 3);
  assert_eq!(parsed.arena.list_slice(vacuum.table_li).len(), 2);

  let parsed = parsed!("VACUUM FULL FREEZE t");
  let Stmt::Vacuum(vacuum) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected VACUUM");
  };
  assert_eq!(parsed.arena.list_slice(vacuum.option_li).len(), 2);
  assert_eq!(parsed.arena.list_slice(vacuum.table_li).len(), 1);

  let parsed = parsed!("ANALYZE VERBOSE t (a)");
  let Stmt::Analyze(analyze) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ANALYZE");
  };
  assert_eq!(parsed.arena.list_slice(analyze.option_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(analyze.table_li).len(), 1);

  let parsed = parsed!("ANALYSE");
  assert!(matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Analyze(_)));

  let parsed = parsed!("REFRESH MATERIALIZED VIEW CONCURRENTLY mv WITH DATA");
  let Stmt::RefreshMaterializedView(refresh) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected REFRESH MATERIALIZED VIEW");
  };
  assert!(refresh.concurrently);
  assert_eq!(refresh.with_data, Some(true));

  let parsed = parsed!("REFRESH MATERIALIZED VIEW mv WITH NO DATA");
  let Stmt::RefreshMaterializedView(refresh) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected REFRESH MATERIALIZED VIEW");
  };
  assert_eq!(refresh.with_data, Some(false));

  let parsed = parsed!("CALL app.refresh(1, 'x')");
  let Stmt::Call(call) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CALL");
  };
  assert_eq!(parsed.arena.list_slice(call.function).len(), 2);
  assert_eq!(parsed.arena.list_slice(call.arg_li).len(), 2);

  let parsed = parsed!("CALL app.refresh(a => 1)");
  let Stmt::Call(call) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CALL");
  };
  assert_eq!(parsed.arena.list_slice(call.arg_li).len(), 1);

  let parsed = parsed!("UNLISTEN channel1");
  let Stmt::Unlisten(unlisten) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected UNLISTEN");
  };
  assert!(!unlisten.star);
  assert_eq!(parsed.arena.list_slice(unlisten.name).len(), 1);

  let parsed = parsed!("UNLISTEN *");
  let Stmt::Unlisten(unlisten) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected UNLISTEN");
  };
  assert!(unlisten.star);

  for (sql, kind) in [
    ("DISCARD ALL", DiscardKind::All),
    ("DISCARD PLANS", DiscardKind::Plan),
    ("DISCARD SEQUENCES", DiscardKind::Sequence),
    ("DISCARD TEMP", DiscardKind::Temporary),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Discard(discard) = parsed.stmt(parsed.stmt_li[0]) else {
      unreachable!("expected DISCARD");
    };
    assert_eq!(discard.kind, kind);
  }
}

#[test]
fn replication_commands_accept_semicolons_and_boolean_options() {
  let cmd = repl!("IDENTIFY_SYSTEM;");
  assert!(matches!(cmd, ReplicationCmd::IdentifySystem { .. }));

  let cmd = repl!("DROP_REPLICATION_SLOT slot1;");
  let ReplicationCmd::DropSlot(slot) = cmd else {
    unreachable!("expected DROP_REPLICATION_SLOT");
  };
  assert_eq!(slot.slot_name, "slot1");

  let cmd =
    repl!("CREATE_REPLICATION_SLOT slot1 LOGICAL pgoutput (TWO_PHASE true, RESERVE_WAL off)");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li[0].value.as_deref(), Some("true"));
  assert_eq!(slot.option_li[1].value.as_deref(), Some("off"));

  let cmd = repl!("CREATE_REPLICATION_SLOT slot1 LOGICAL pgoutput (SNAPSHOT 'it''s')");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li[0].value.as_deref(), Some("it's"));
}
