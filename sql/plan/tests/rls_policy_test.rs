//! Protocol-neutral row-security policy selection.

use anydb_base::{DatabaseId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_plan::{
  PolicyMeta, TableSnapshot, policy_applies, select_policy,
  test_support::{SharedTableSpec, shared_table},
};
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

fn table(name: &str, policy_li: Vec<PolicyMeta>) -> TableSnapshot {
  let mut snapshot = shared_table(SharedTableSpec {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name,
    scope_id: ScopeId::new(1),
    phys_table_id: 1,
    col_li: &[("id", SqlType::Int8)],
  });
  snapshot.policy_li = policy_li;
  snapshot
}

fn policy(
  name: &str,
  command: PolicyCommand,
  permissive: bool,
  role_li: Vec<&str>,
  using: Option<&str>,
  check: Option<&str>,
) -> PolicyMeta {
  PolicyMeta {
    table_id: TableId::new(1),
    name: LocalHipStr::from(name),
    using_expr: using.map(LocalHipStr::from),
    check_expr: check.map(LocalHipStr::from),
    enabled: true,
    permissive,
    command,
    role_li: role_li.into_iter().map(LocalHipStr::from).collect(),
  }
}

fn sample_table() -> TableSnapshot {
  table(
    "doc",
    vec![
      policy(
        "everyone",
        PolicyCommand::All,
        true,
        Vec::new(),
        Some("true"),
        None,
      ),
      policy(
        "analyst_read",
        PolicyCommand::Select,
        false,
        vec!["analyst"],
        Some("owner = current_user"),
        Some("owner = current_user"),
      ),
      policy(
        "auditor_insert",
        PolicyCommand::Insert,
        true,
        vec!["auditor"],
        None,
        Some("true"),
      ),
    ],
  )
}

#[test]
fn policy_split_by_command_role_and_combination() {
  let table = sample_table();
  let is_member = |user: &str, role: &str| user == "alice" && role == "analyst";

  let select = select_policy(&table, PolicyCommand::Select, "alice", is_member);
  assert_eq!(select.len(), 2);
  assert_eq!(select.permissive_li.len(), 1);
  assert_eq!(select.restrictive_li.len(), 1);
  assert_eq!(select.permissive_li[0].name.as_str(), "everyone");
  assert_eq!(select.restrictive_li[0].name.as_str(), "analyst_read");
  // Permissive predicates are evaluated before restrictive ones.
  let using_li: Vec<&str> = select.using_expr_li().collect();
  assert_eq!(using_li, ["true", "owner = current_user"]);
  // `everyone` has no `WITH CHECK`, so its `USING` predicate also guards writes.
  let check_li: Vec<&str> = select.check_expr_li().collect();
  assert_eq!(check_li, ["true", "owner = current_user"]);

  // A command only matches its own policies plus `ALL`.
  let update = select_policy(&table, PolicyCommand::Update, "alice", is_member);
  assert_eq!(update.len(), 1);
  assert_eq!(update.permissive_li[0].name.as_str(), "everyone");

  let insert = select_policy(&table, PolicyCommand::Insert, "alice", is_member);
  assert_eq!(insert.len(), 1, "auditor is not a member");
  let insert = select_policy(&table, PolicyCommand::Insert, "bob", |user, role| {
    user == "bob" && role == "auditor"
  });
  assert_eq!(insert.len(), 2);
}

#[test]
fn direct_role_name_and_disabled_policy() {
  let mut disabled = policy(
    "disabled",
    PolicyCommand::All,
    true,
    Vec::new(),
    Some("false"),
    None,
  );
  disabled.enabled = false;
  assert!(!policy_applies(
    &disabled,
    PolicyCommand::Select,
    "alice",
    |_, _| false
  ));
  let table = table("closed", vec![disabled]);
  assert!(select_policy(&table, PolicyCommand::Select, "alice", |_, _| false).is_empty());

  let named = policy(
    "named",
    PolicyCommand::Delete,
    true,
    vec!["alice"],
    Some("true"),
    None,
  );
  assert!(policy_applies(
    &named,
    PolicyCommand::Delete,
    "alice",
    |_, _| false
  ));
  assert!(!policy_applies(
    &named,
    PolicyCommand::Delete,
    "bob",
    |_, _| false
  ));
  assert!(!policy_applies(
    &named,
    PolicyCommand::Select,
    "alice",
    |_, _| false
  ));
}

#[test]
fn check_falls_back_to_using_and_the_public_role_applies() {
  let table = table(
    "shared_doc",
    vec![policy(
      "all_users",
      PolicyCommand::Select,
      true,
      vec!["PUBLIC"],
      Some("visible"),
      None,
    )],
  );
  let policy = &table.policy_li[0];
  assert!(policy_applies(
    policy,
    PolicyCommand::Select,
    "bob",
    |_, _| false
  ));
  let selection = select_policy(&table, PolicyCommand::Select, "bob", |_, _| false);
  assert_eq!(selection.len(), 1);
  assert_eq!(selection.check_expr_li().collect::<Vec<_>>(), ["visible"]);
}

#[test]
fn a_table_without_policy_selects_nothing() {
  let table = table("plain", Vec::new());
  let selection = select_policy(&table, PolicyCommand::All, "alice", |_, _| false);
  assert!(selection.is_empty());
  assert_eq!(selection.len(), 0);
  assert_eq!(selection.using_expr_li().count(), 0);
  assert_eq!(selection.check_expr_li().count(), 0);
}
