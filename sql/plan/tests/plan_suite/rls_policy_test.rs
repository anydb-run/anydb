//! Protocol-neutral row-security policy selection.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};
use anydb_plan::{
  PolicyMeta, PolicyRequest, PolicySelection, PolicySet, PolicyState, SecurityMode, TableSnapshot,
  evaluate_policy, policy_applies,
  rls::{Cmd, RlsExpr, SecurityBarrier, cmd_applies},
  select_policy, select_using_policy,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

use crate::support::{SharedTableSpec, shared_table};

/// Permissive `USING` predicates of every branch, in evaluation order.
fn permissive_using_li<'a>(set: &'a PolicySet<'a>) -> Vec<&'a str> {
  set
    .using_li
    .iter()
    .flat_map(PolicySelection::permissive_using_li)
    .collect()
}

/// Permissive `WITH CHECK` predicates of every branch, in evaluation order.
fn permissive_check_li<'a>(set: &'a PolicySet<'a>) -> Vec<&'a str> {
  set
    .check_li
    .iter()
    .flat_map(PolicySelection::permissive_check_li)
    .collect()
}

fn table(name: &str, policy_li: Vec<PolicyMeta>) -> TableSnapshot {
  let mut snapshot = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name,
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
  // Permissive predicates combine with OR; restrictive ones with AND.
  assert_eq!(select.permissive_using_li().collect::<Vec<_>>(), ["true"]);
  assert_eq!(
    select.restrictive_using_li().collect::<Vec<_>>(),
    ["owner = current_user"]
  );
  // `everyone` has no `WITH CHECK`, so its `USING` predicate also guards writes.
  assert_eq!(select.permissive_check_li().collect::<Vec<_>>(), ["true"]);
  assert_eq!(
    select.restrictive_check_li().collect::<Vec<_>>(),
    ["owner = current_user"]
  );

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
      PolicyCommand::All,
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
  assert_eq!(
    selection.permissive_check_li().collect::<Vec<_>>(),
    ["visible"]
  );
}

#[test]
fn a_table_without_policy_selects_nothing() {
  let table = table("plain", Vec::new());
  let selection = select_policy(&table, PolicyCommand::All, "alice", |_, _| false);
  assert!(selection.is_empty());
  assert_eq!(selection.len(), 0);
  assert!(selection.is_default_deny());
  assert_eq!(selection.permissive_using_li().count(), 0);
  assert_eq!(selection.restrictive_using_li().count(), 0);
  assert_eq!(selection.permissive_check_li().count(), 0);
  assert_eq!(selection.restrictive_check_li().count(), 0);
}

/// Enables row security on a policy table, with optional `FORCE` and owner.
fn rls_table(name: &str, policy_li: Vec<PolicyMeta>, force_rls: bool) -> TableSnapshot {
  let mut snapshot = table(name, policy_li);
  snapshot.meta.rls = true;
  snapshot.meta.force_rls = force_rls;
  snapshot.meta.owner = RoleId::new(7);
  snapshot
}

fn request<'a>(table: &'a TableSnapshot, operation: Cmd) -> PolicyRequest<'a> {
  PolicyRequest {
    table,
    operation,
    user: "alice",
    bypass_rls: false,
    is_owner: false,
    reads_column: true,
    security: SecurityMode::invoker(),
  }
}

#[test]
fn two_permissive_are_ored_and_one_restrictive_is_anded() {
  let table = rls_table(
    "doc",
    vec![
      policy(
        "self_read",
        PolicyCommand::Select,
        true,
        Vec::new(),
        Some("owner = current_user"),
        None,
      ),
      policy(
        "team_read",
        PolicyCommand::Select,
        true,
        Vec::new(),
        Some("team = current_team"),
        None,
      ),
      policy(
        "not_deleted",
        PolicyCommand::Select,
        false,
        Vec::new(),
        Some("deleted_at IS NULL"),
        None,
      ),
    ],
    true,
  );
  let selection = select_policy(&table, PolicyCommand::Select, "alice", |_, _| false);
  assert_eq!(selection.state, PolicyState::Applied);
  assert_eq!(selection.permissive_li.len(), 2);
  assert_eq!(selection.restrictive_li.len(), 1);
  assert_eq!(
    selection.permissive_using_li().collect::<Vec<_>>(),
    ["owner = current_user", "team = current_team"]
  );
  assert_eq!(
    selection.restrictive_using_li().collect::<Vec<_>>(),
    ["deleted_at IS NULL"]
  );
}

#[test]
fn row_security_without_a_permissive_policy_is_default_deny() {
  let table = rls_table(
    "doc",
    vec![policy(
      "not_deleted",
      PolicyCommand::Select,
      false,
      Vec::new(),
      Some("deleted_at IS NULL"),
      None,
    )],
    true,
  );
  let set = evaluate_policy(&request(&table, Cmd::Select), |_, _| false);
  assert_eq!(set.state, PolicyState::DefaultDeny);
  assert!(set.is_default_deny());
  assert!(!set.is_bypassed());
  assert_eq!(set.using_li.len(), 1);
  assert_eq!(set.check_li.len(), 0);
}

#[test]
fn insert_policy_never_falls_back_to_its_using_clause() {
  let table = rls_table(
    "doc",
    vec![
      policy(
        "insert_audit",
        PolicyCommand::Insert,
        true,
        Vec::new(),
        Some("org = current_org"),
        None,
      ),
      policy(
        "all_check",
        PolicyCommand::All,
        true,
        Vec::new(),
        Some("visible"),
        None,
      ),
    ],
    true,
  );
  let selection = select_policy(&table, PolicyCommand::Insert, "alice", |_, _| false);
  // The INSERT policy contributes no check, so only the ALL policy's USING
  // fallback remains.
  assert_eq!(
    selection.permissive_check_li().collect::<Vec<_>>(),
    ["visible"]
  );

  let only_insert = rls_table(
    "doc",
    vec![policy(
      "insert_audit",
      PolicyCommand::Insert,
      true,
      Vec::new(),
      Some("org = current_org"),
      None,
    )],
    true,
  );
  let set = evaluate_policy(&request(&only_insert, Cmd::Insert), |_, _| false);
  // A check branch with no permissive check is default-deny, not an implicit
  // pass through the INSERT policy's USING clause.
  assert_eq!(set.state, PolicyState::DefaultDeny);
  assert!(permissive_check_li(&set).is_empty());
}

#[test]
fn a_check_only_policy_never_widens_select() {
  let table = rls_table(
    "doc",
    vec![policy(
      "write_only",
      PolicyCommand::All,
      true,
      Vec::new(),
      None,
      Some("valid"),
    )],
    true,
  );
  // A `FOR ALL ... WITH CHECK (...)` policy has no `USING` clause, so it must
  // not authorize a read through an empty predicate list.
  let selection = select_using_policy(&table, PolicyCommand::Select, "alice", |_, _| false);
  assert!(selection.is_empty());
  assert!(selection.is_default_deny());

  let set = evaluate_policy(&request(&table, Cmd::Select), |_, _| false);
  assert_eq!(set.state, PolicyState::DefaultDeny);
  assert_eq!(set.using_li.len(), 1);
  assert!(set.using_li[0].is_default_deny());

  // The same policy still contributes its `WITH CHECK` to a write.
  let insert = evaluate_policy(&request(&table, Cmd::Insert), |_, _| false);
  assert_eq!(insert.state, PolicyState::Applied);
  assert_eq!(permissive_check_li(&insert), ["valid"]);
}

#[test]
fn force_rls_overrides_the_table_owner() {
  let table = rls_table(
    "doc",
    vec![policy(
      "everyone",
      PolicyCommand::All,
      true,
      Vec::new(),
      Some("true"),
      Some("true"),
    )],
    false,
  );
  let mut owner_request = request(&table, Cmd::Select);
  owner_request.is_owner = true;
  // A plain owner bypasses row security.
  assert!(evaluate_policy(&owner_request, |_, _| false).is_bypassed());

  let mut forced = rls_table("doc", table.policy_li.clone(), true);
  forced.meta.owner = table.meta.owner;
  let mut forced_request = request(&forced, Cmd::Select);
  forced_request.is_owner = true;
  // FORCE ROW LEVEL SECURITY applies the policies even to the owner.
  let set = evaluate_policy(&forced_request, |_, _| false);
  assert_eq!(set.state, PolicyState::Applied);
  assert!(!set.is_bypassed());

  let mut bypass = request(&forced, Cmd::Select);
  bypass.bypass_rls = true;
  assert!(evaluate_policy(&bypass, |_, _| false).is_bypassed());
}

#[test]
fn a_definer_view_uses_the_owner_identity_and_privileges() {
  let table = rls_table(
    "doc",
    vec![policy(
      "owner_only",
      PolicyCommand::Select,
      true,
      vec!["owner_role"],
      Some("true"),
      None,
    )],
    true,
  );
  let mut definer = request(&table, Cmd::Select);
  definer.user = "alice";
  definer.bypass_rls = false;
  definer.security = SecurityMode::definer("owner_role", true, false);
  let set = evaluate_policy(&definer, |user, role| {
    user == "owner_role" && role == "owner_role"
  });
  // The definer owner holds BYPASSRLS, so the policy is skipped entirely.
  assert!(set.is_bypassed());

  definer.security = SecurityMode::definer("owner_role", false, false);
  let set = evaluate_policy(&definer, |user, role| {
    user == "owner_role" && role == "owner_role"
  });
  assert_eq!(set.state, PolicyState::Applied);
  let selection = &set.using_li[0];
  assert_eq!(selection.permissive_li[0].name.as_str(), "owner_only");
}

#[test]
fn update_and_delete_add_the_select_read_fence() {
  let table = rls_table(
    "doc",
    vec![
      policy(
        "read",
        PolicyCommand::Select,
        true,
        Vec::new(),
        Some("visible"),
        None,
      ),
      policy(
        "write",
        PolicyCommand::Update,
        true,
        Vec::new(),
        Some("editable"),
        Some("editable"),
      ),
      policy(
        "remove",
        PolicyCommand::Delete,
        true,
        Vec::new(),
        Some("removable"),
        None,
      ),
    ],
    true,
  );
  let update = evaluate_policy(&request(&table, Cmd::Update), |_, _| false);
  assert_eq!(update.using_li.len(), 2);
  assert_eq!(update.check_li.len(), 1);
  assert_eq!(permissive_using_li(&update), ["visible", "editable"]);

  let delete = evaluate_policy(&request(&table, Cmd::Delete), |_, _| false);
  assert_eq!(delete.using_li.len(), 2);
  assert_eq!(delete.check_li.len(), 0);
  assert_eq!(permissive_using_li(&delete), ["visible", "removable"]);

  let mut insert_only = request(&table, Cmd::Update);
  insert_only.reads_column = false;
  let update = evaluate_policy(&insert_only, |_, _| false);
  assert_eq!(update.using_li.len(), 1);
  assert_eq!(permissive_using_li(&update), ["editable"]);
}

#[test]
fn cmd_applies_and_leakproof_barrier_keep_unsafe_predicates_local() {
  assert!(cmd_applies(PolicyCommand::Select, Cmd::Merge));
  assert!(cmd_applies(
    PolicyCommand::Select,
    Cmd::InsertOnConflictUpdate
  ));
  assert!(!cmd_applies(PolicyCommand::Select, Cmd::Insert));
  assert!(!cmd_applies(PolicyCommand::Select, Cmd::Delete));

  let barrier = SecurityBarrier::new(&RlsExpr::and_li(vec![
    RlsExpr::pred("org_ok", true),
    RlsExpr::pred("secret", false),
  ]));
  assert!(barrier.barrier);
  assert!(barrier.pushdown.is_leakproof());
  assert!(!barrier.local.is_leakproof());

  let unsafe_filter = barrier.plan_user(RlsExpr::pred("user_secret", false));
  assert!(unsafe_filter.pushdown.is_leakproof());
  assert!(!unsafe_filter.policy_local.is_leakproof());
  assert!(!unsafe_filter.user_local.is_leakproof());
  assert!(unsafe_filter.user_local.contains_pred("user_secret"));
  assert!(!unsafe_filter.policy_local.contains_pred("user_secret"));
  assert!(!unsafe_filter.pushdown.contains_pred("user_secret"));
  assert!(unsafe_filter.barrier);

  let safe_filter = barrier.plan_user(RlsExpr::pred("user_safe", true));
  assert!(safe_filter.pushdown.is_leakproof());
  assert!(safe_filter.pushdown.contains_pred("user_safe"));
  assert!(safe_filter.user_local.is_true());
  assert!(safe_filter.barrier);

  let safe_barrier = SecurityBarrier::new(&RlsExpr::pred("safe", true));
  assert!(!safe_barrier.barrier);

  let leakproof_barrier = SecurityBarrier::new(&RlsExpr::pred("opaque", false).into_leakproof());
  assert!(!leakproof_barrier.barrier);
  assert!(leakproof_barrier.pushdown.is_leakproof());

  let or_barrier = SecurityBarrier::new(&RlsExpr::or_li(vec![
    RlsExpr::pred("safe", true),
    RlsExpr::pred("opaque", false),
  ]));
  assert!(or_barrier.barrier);
  assert!(or_barrier.pushdown.is_true());
  assert!(or_barrier.local.contains_pred("opaque"));
}
