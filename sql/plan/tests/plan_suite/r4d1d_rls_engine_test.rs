//! The typed planner and the catalog-facing selection run one fact engine.
//!
//! The same policy facts are expressed twice: once as catalog `PolicyMeta`
//! rows with predicate text, once as typed `RlsPolicy` rows with
//! [`RlsExpr`] predicates. Both worlds must agree on bypass, default-deny,
//! selected policy ids and row visibility, which only holds when the
//! selection rules come from `select::group_rows` instead of two parallel
//! implementations.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};
use anydb_plan::{
  PolicyMeta, PolicyRequest, PolicySet, PolicyState, SecurityMode, TableSnapshot, evaluate_policy,
  rls::{Cmd, RlsError, RlsExpr, RlsPlanner, RlsPolicy, RlsRequest, RlsRow},
  select_using_policy,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

use crate::support::{SharedTableSpec, shared_table};

const TABLE_ID: u64 = 42;
/// Session user `alice`, a member of the `analyst` role.
const ALICE: RoleId = RoleId(11);
const ANALYST: RoleId = RoleId(12);

/// Catalog ids make text rows and typed rows comparable by name.
const ALL_READ: u64 = 1;
const ANALYST_SELECT: u64 = 2;
const INSERT_CHECK: u64 = 3;
const CHECK_ONLY_ALL: u64 = 4;

fn table(policy_li: Vec<PolicyMeta>) -> TableSnapshot {
  let mut snapshot = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(TABLE_ID),
    name: "doc",
    phys_table_id: 1,
    col_li: &[("id", SqlType::Int8)],
  });
  snapshot.meta.rls = true;
  snapshot.meta.force_rls = true;
  snapshot.policy_li = policy_li;
  snapshot
}

/// Builds one catalog policy row from the shared fact tuple.
fn meta_policy(
  name: &str,
  command: PolicyCommand,
  permissive: bool,
  role_li: &[&str],
  using: Option<&str>,
  check: Option<&str>,
) -> PolicyMeta {
  PolicyMeta {
    table_id: TableId::new(TABLE_ID),
    name: LocalHipStr::from(name),
    using_expr: using.map(LocalHipStr::from),
    check_expr: check.map(LocalHipStr::from),
    enabled: true,
    permissive,
    command,
    role_li: role_li
      .iter()
      .map(|role| LocalHipStr::from(*role))
      .collect(),
  }
}

/// Builds the matching typed policy row.
fn rls_policy(
  id: u64,
  command: PolicyCommand,
  permissive: bool,
  role_li: &[RoleId],
  using: Option<RlsExpr>,
  check: Option<RlsExpr>,
) -> RlsPolicy {
  let mut policy = if permissive {
    RlsPolicy::permissive(id, TABLE_ID, command)
  } else {
    RlsPolicy::restrictive(id, TABLE_ID, command)
  };
  policy.role_li = role_li.to_vec();
  if let Some(using) = using {
    policy = policy.with_using(using);
  }
  if let Some(check) = check {
    policy = policy.with_check(check);
  }
  policy
}

/// The one policy fact set, expressed in both worlds.
fn facts() -> (Vec<PolicyMeta>, Vec<RlsPolicy>) {
  let meta_li = vec![
    meta_policy(
      "all_read",
      PolicyCommand::All,
      true,
      &[],
      Some("p_all"),
      None,
    ),
    meta_policy(
      "analyst_select",
      PolicyCommand::Select,
      false,
      &["analyst"],
      Some("p_analyst"),
      None,
    ),
    meta_policy(
      "insert_check",
      PolicyCommand::Insert,
      true,
      &[],
      Some("p_insert"),
      Some("c_insert"),
    ),
    // A `FOR ALL ... WITH CHECK` policy contributes no `USING`, so it must
    // never widen a read; both worlds have to deny the read.
    meta_policy(
      "check_only_all",
      PolicyCommand::All,
      true,
      &[],
      None,
      Some("c_only"),
    ),
  ];
  let pred = |name: &str| RlsExpr::pred(name, true);
  let rls_li = vec![
    rls_policy(
      ALL_READ,
      PolicyCommand::All,
      true,
      &[],
      Some(pred("p_all")),
      None,
    ),
    rls_policy(
      ANALYST_SELECT,
      PolicyCommand::Select,
      false,
      &[ANALYST],
      Some(pred("p_analyst")),
      None,
    ),
    rls_policy(
      INSERT_CHECK,
      PolicyCommand::Insert,
      true,
      &[],
      Some(pred("p_insert")),
      Some(pred("c_insert")),
    ),
    rls_policy(
      CHECK_ONLY_ALL,
      PolicyCommand::All,
      true,
      &[],
      None,
      Some(pred("c_only")),
    ),
  ];
  (meta_li, rls_li)
}

/// Identity adapters of the two worlds: `alice` inherits `analyst`.
fn is_member(user: &str, role: &str) -> bool {
  user == "alice" && role == "analyst"
}

fn text_request<'a>(table: &'a TableSnapshot, operation: Cmd) -> PolicyRequest<'a> {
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

fn typed_request<'a>(rls_li: &'a [RlsPolicy], cmd: Cmd) -> RlsRequest<'a> {
  RlsRequest::new(TABLE_ID, ALICE, cmd, rls_li)
    .with_force_rls(true)
    .with_reads_column(true)
    .with_role_member_li(&[ANALYST])
}

/// Catalog id of a policy name.
fn id_of(name: &str) -> u64 {
  match name {
    "all_read" => ALL_READ,
    "analyst_select" => ANALYST_SELECT,
    "insert_check" => INSERT_CHECK,
    "check_only_all" => CHECK_ONLY_ALL,
    _ => panic!("unknown policy name {name}"),
  }
}

/// Sorted ids of every policy a text-side policy set selected.
fn set_id_li(text: &PolicySet<'_>) -> Vec<u64> {
  let mut id_li: Vec<u64> = text
    .using_li
    .iter()
    .chain(text.check_li.iter())
    .flat_map(|selection| selection.iter())
    .map(|policy| id_of(policy.name.as_str()))
    .collect();
  id_li.sort_unstable();
  id_li.dedup();
  id_li
}

fn full_row() -> RlsRow {
  RlsRow::new()
    .with_pred("p_all", true)
    .with_pred("p_analyst", true)
    .with_pred("p_insert", true)
    .with_pred("c_insert", true)
    .with_pred("c_only", true)
}

#[test]
fn select_state_ids_and_visibility_agree_in_both_worlds() {
  let (meta_li, rls_li) = facts();
  let table = table(meta_li);

  let text = evaluate_policy(&text_request(&table, Cmd::Select), is_member);
  let plan = RlsPlanner::compile(&typed_request(&rls_li, Cmd::Select)).expect("compile");

  assert_eq!(text.state, PolicyState::Applied);
  assert!(!text.is_bypassed());
  assert!(!text.is_default_deny());
  assert!(!plan.bypassed);
  // The compiled read filter is neither missing nor `FALSE`.
  assert!(!plan.using.as_ref().map(RlsExpr::is_false).unwrap_or(true));

  assert_eq!(set_id_li(&text), [ALL_READ, ANALYST_SELECT]);
  let mut applied = plan.applied_policy_li.clone();
  applied.sort_unstable();
  assert_eq!(applied, [ALL_READ, ANALYST_SELECT]);

  // Row visibility follows the same combination: permissive OR, restrictive
  // AND.
  assert!(plan.visible(&full_row()).expect("eval"));
  let denied = full_row().with_pred("p_analyst", false);
  assert!(!plan.visible(&denied).expect("eval"));
}

#[test]
fn a_check_only_all_policy_denies_reads_in_both_worlds() {
  // Isolate the check-only policy: with it as the only row, no permissive
  // policy contributes a `USING` predicate.
  let (mut meta_li, mut rls_li) = facts();
  meta_li.retain(|policy| policy.name.as_str() == "check_only_all");
  rls_li.retain(|policy| policy.id == CHECK_ONLY_ALL);
  let table = table(meta_li);

  // Text side: the `USING`-filtered selection is empty and default-deny.
  let using = select_using_policy(&table, PolicyCommand::Select, "alice", is_member);
  assert!(using.is_default_deny());
  let text = evaluate_policy(&text_request(&table, Cmd::Select), is_member);
  assert_eq!(text.state, PolicyState::DefaultDeny);

  // Typed side: the planner compiles `FALSE` for the same reason.
  let plan = RlsPlanner::compile(&typed_request(&rls_li, Cmd::Select)).expect("compile");
  assert!(plan.using.as_ref().is_some_and(RlsExpr::is_false));
  assert!(!plan.visible(&full_row()).expect("eval"));
}

#[test]
fn insert_check_branches_agree_in_both_worlds() {
  let (meta_li, rls_li) = facts();
  let table = table(meta_li);

  let text = evaluate_policy(&text_request(&table, Cmd::Insert), is_member);
  let plan = RlsPlanner::compile(&typed_request(&rls_li, Cmd::Insert)).expect("compile");

  assert_eq!(text.state, PolicyState::Applied);
  assert!(!plan.bypassed);
  // `INSERT` runs no `USING` branch in either world.
  assert!(text.using_li.is_empty());
  assert!(plan.using.is_none());

  // Every `ALL` policy guards the write through its `USING` fallback, so the
  // check branch spans three permissive policies on both sides.
  assert_eq!(set_id_li(&text), [ALL_READ, INSERT_CHECK, CHECK_ONLY_ALL]);
  let mut applied = plan.applied_policy_li.clone();
  applied.sort_unstable();
  assert_eq!(applied, [ALL_READ, INSERT_CHECK, CHECK_ONLY_ALL]);

  assert_eq!(plan.enforce_check(&full_row()), Ok(()));
  let bad = RlsRow::new();
  let err = plan
    .enforce_check(&bad)
    .expect_err("empty row must fail missing predicate");
  assert!(matches!(
    err,
    RlsError::MissingPredicate(ref name) if name.as_ref() == "p_all"
  ));
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn update_reads_the_select_fence_in_both_worlds() {
  let (meta_li, rls_li) = facts();
  let table = table(meta_li);

  let text = evaluate_policy(&text_request(&table, Cmd::Update), is_member);
  let plan = RlsPlanner::compile(&typed_request(&rls_li, Cmd::Update)).expect("compile");

  assert_eq!(text.state, PolicyState::Applied);
  assert_eq!(text.using_li.len(), 2, "SELECT plus UPDATE fence");
  assert_eq!(text.check_li.len(), 1);
  assert_eq!(set_id_li(&text), [ALL_READ, ANALYST_SELECT, CHECK_ONLY_ALL]);
  let mut applied = plan.applied_policy_li.clone();
  applied.sort_unstable();
  assert_eq!(applied, [ALL_READ, ANALYST_SELECT, CHECK_ONLY_ALL]);

  // The `ALL` policy's `USING` fallback also guards the update write.
  assert_eq!(plan.enforce(Cmd::Update, &full_row()), Ok(()));
  let bad = RlsRow::new()
    .with_pred("p_all", false)
    .with_pred("p_analyst", false);
  let err = plan
    .enforce(Cmd::Update, &bad)
    .expect_err("denied row without check predicate must fail");
  assert!(matches!(
    err,
    RlsError::MissingPredicate(ref name) if name.as_ref() == "c_only"
  ));
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn bypass_flags_agree_in_both_worlds() {
  let (meta_li, rls_li) = facts();
  let table = table(meta_li);

  // The owner under `FORCE ROW LEVEL SECURITY` keeps the policies applied in
  // both worlds.
  let mut owner_text = text_request(&table, Cmd::Select);
  owner_text.is_owner = true;
  assert!(!evaluate_policy(&owner_text, is_member).is_bypassed());
  let owner_plan =
    RlsPlanner::compile(&typed_request(&rls_li, Cmd::Select).with_owner(true)).expect("compile");
  assert!(!owner_plan.bypassed);

  // Plain `BYPASSRLS` skips the policies in both worlds.
  let mut bypass_text = text_request(&table, Cmd::Select);
  bypass_text.bypass_rls = true;
  assert!(evaluate_policy(&bypass_text, is_member).is_bypassed());
  let bypass_plan =
    RlsPlanner::compile(&typed_request(&rls_li, Cmd::Select).with_bypass(true)).expect("compile");
  assert!(bypass_plan.bypassed);
  assert!(bypass_plan.using.is_none());

  // The `USING`-filtered read path still names the two read policies.
  let mut read_id_li: Vec<u64> =
    select_using_policy(&table, PolicyCommand::Select, "alice", is_member)
      .iter()
      .map(|policy| id_of(policy.name.as_str()))
      .collect();
  read_id_li.sort_unstable();
  assert_eq!(read_id_li, [ALL_READ, ANALYST_SELECT]);
}
