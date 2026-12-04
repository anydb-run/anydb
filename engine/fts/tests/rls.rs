//! Policy composition, `WITH CHECK`, `LEAKPROOF` barrier and scope isolation.

use anydb_base::{RoleId, ScopeId};
use anydb_fts::{
  Error,
  rls::{
    Cmd, PlanCacheKey, PolicyCmd, RlsExpr, RlsPlanner, RlsPolicy, RlsRequest, RlsRow, SecurityMode,
  },
};

const TABLE: u64 = 100;
const ROLE: RoleId = RoleId(1);

fn permissive(id: u64, cmd: PolicyCmd, using: Option<RlsExpr>) -> RlsPolicy {
  let mut policy = RlsPolicy::permissive(id, TABLE, cmd);
  policy.using_expr = using;
  policy
}

fn restrictive(id: u64, cmd: PolicyCmd, using: RlsExpr) -> RlsPolicy {
  RlsPolicy::restrictive(id, TABLE, cmd).with_using(using)
}

#[test]
fn permissive_or_and_restrictive_and() {
  let policy_li = vec![
    permissive(10, PolicyCmd::Select, Some(RlsExpr::pred("a", true))),
    permissive(11, PolicyCmd::Select, Some(RlsExpr::pred("b", true))),
    restrictive(12, PolicyCmd::Select, RlsExpr::pred("c", true)),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert_eq!(plan.applied_policy_li, [10, 11, 12]);
  assert!(!plan.bypassed);

  let visible = |a: bool, b: bool, c: bool| {
    let row = RlsRow::new()
      .with_pred("a", a)
      .with_pred("b", b)
      .with_pred("c", c);
    plan.visible(&row).expect("eval")
  };
  assert!(visible(true, false, true));
  assert!(visible(false, true, true));
  assert!(!visible(false, false, true));
  assert!(!visible(true, true, false));
}

#[test]
fn role_mismatch_is_default_deny() {
  let policy_li = vec![
    permissive(1, PolicyCmd::Select, Some(RlsExpr::pred("a", true))).with_role_li(vec![RoleId(2)]),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.applied_policy_li.is_empty());
  let row = RlsRow::new().with_pred("a", true);
  assert!(!plan.visible(&row).expect("eval"));
}

#[test]
fn insert_with_check_raises_42501() {
  let policy_li =
    vec![RlsPolicy::permissive(7, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ok", true))];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.using.is_none());

  let good = RlsRow::new().with_pred("ok", true);
  assert!(plan.enforce(Cmd::Insert, &good).is_ok());

  let bad = RlsRow::new().with_pred("ok", false);
  let err = plan
    .enforce(Cmd::Insert, &bad)
    .expect_err("check must fail");
  assert!(matches!(err, Error::RlsViolation { .. }));
  assert_eq!(err.sqlstate(), "42501");

  // COPY FROM shares INSERT check semantics.
  let err = plan.enforce(Cmd::CopyFrom, &bad).expect_err("copy check");
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn rls_without_policies_is_default_deny() {
  let policy_li: Vec<RlsPolicy> = Vec::new();
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  let row = RlsRow::new();
  let err = plan.enforce(Cmd::Insert, &row).expect_err("default deny");
  assert!(matches!(err, Error::RlsDefaultDeny));
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn update_without_with_check_falls_back_to_using() {
  let policy_li = vec![permissive(
    3,
    PolicyCmd::Update,
    Some(RlsExpr::pred("old_ok", true)),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Update, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.check.is_some());

  let row = RlsRow::new().with_pred("old_ok", true);
  assert!(plan.enforce(Cmd::Update, &row).is_ok());
  let row = RlsRow::new().with_pred("old_ok", false);
  assert!(plan.enforce(Cmd::Update, &row).is_err());
}

#[test]
fn on_conflict_update_needs_insert_and_update_checks() {
  let policy_li = vec![
    RlsPolicy::permissive(1, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ins_ok", true)),
    RlsPolicy::permissive(2, TABLE, PolicyCmd::Update)
      .with_using(RlsExpr::pred("upd_old", true))
      .with_check(RlsExpr::pred("upd_ok", true)),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::InsertOnConflictUpdate, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");

  assert_eq!(plan.branch_check_li.len(), 2);
  assert_eq!(plan.branch_using_li.len(), 2);

  // The INSERT branch evaluates only the INSERT check.
  let insert_row = RlsRow::new().with_pred("ins_ok", true);
  assert!(plan.enforce_branch(PolicyCmd::Insert, &insert_row).is_ok());
  let bad_insert = RlsRow::new().with_pred("ins_ok", false);
  let err = plan
    .enforce_branch(PolicyCmd::Insert, &bad_insert)
    .expect_err("insert branch");
  assert_eq!(err.sqlstate(), "42501");

  // The conflict-update branch evaluates only the UPDATE check and USING.
  let update_row = RlsRow::new()
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert!(plan.enforce_branch(PolicyCmd::Update, &update_row).is_ok());
  assert!(
    plan
      .visible_branch(PolicyCmd::Update, &update_row)
      .expect("using")
  );
  let bad_update = RlsRow::new()
    .with_pred("upd_ok", false)
    .with_pred("upd_old", true);
  assert!(plan.enforce_branch(PolicyCmd::Update, &bad_update).is_err());

  // The conservative combined check still requires both predicates.
  let both = RlsRow::new()
    .with_pred("ins_ok", true)
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert!(plan.enforce(Cmd::InsertOnConflictUpdate, &both).is_ok());
}

#[test]
fn leakproof_barrier_keeps_unsafe_predicates_local() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::and_li(vec![
      RlsExpr::pred("tenant_ok", true),
      RlsExpr::pred("secret", false),
    ])),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.barrier.barrier);
  assert!(plan.barrier.pushdown.is_leakproof());
  assert!(!plan.barrier.local.is_leakproof());

  let unsafe_user = RlsExpr::pred("user_secret", false);
  let filter = plan.barrier.plan_user(unsafe_user.clone());
  assert!(filter.pushdown.is_leakproof());
  assert!(!filter.local.is_leakproof());
  assert!(filter.local.contains_pred("user_secret"));
  assert!(!filter.pushdown.contains_pred("user_secret"));
  assert!(filter.barrier, "the merged plan still needs a barrier");

  let safe_user = RlsExpr::pred("user_safe", true);
  let filter = plan.barrier.plan_user(safe_user);
  assert!(filter.pushdown.is_leakproof());
  assert!(filter.pushdown.contains_pred("user_safe"));
  assert!(
    filter.barrier,
    "a leakproof qualifier joins the pushdown side"
  );

  // A fully leakproof policy needs no barrier at all.
  let policy_li = vec![permissive(
    2,
    PolicyCmd::Select,
    Some(RlsExpr::pred("safe", true)),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.barrier.barrier);

  // A catalog `LEAKPROOF` policy flag makes its whole expression pushable.
  let policy_li =
    vec![permissive(3, PolicyCmd::Select, Some(RlsExpr::pred("opaque", false))).leakproof()];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.barrier.barrier);
  assert!(plan.barrier.pushdown.is_leakproof());

  // A disjunction with one non-leakproof branch stays entirely local.
  let policy_li = vec![permissive(
    4,
    PolicyCmd::Select,
    Some(RlsExpr::or_li(vec![
      RlsExpr::pred("safe", true),
      RlsExpr::pred("opaque", false),
    ])),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.barrier.barrier);
  assert!(plan.barrier.pushdown.is_true());
  assert!(plan.barrier.local.contains_pred("opaque"));
}

#[test]
fn mode_a_scope_stays_below_bypass_rls() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::pred("denied", false)),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_bypass(true)
    .with_scope(Some(ScopeId(5)));
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.bypassed);
  assert!(plan.applied_policy_li.is_empty());
  assert_eq!(plan.using, Some(RlsExpr::Scope(ScopeId(5))));
  assert_eq!(plan.barrier.pushdown, RlsExpr::Scope(ScopeId(5)));

  assert!(
    plan
      .visible(&RlsRow::new().with_scope(Some(ScopeId(5))))
      .expect("eval")
  );
  assert!(
    !plan
      .visible(&RlsRow::new().with_scope(Some(ScopeId(6))))
      .expect("eval")
  );

  let insert = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li)
    .with_bypass(true)
    .with_scope(Some(ScopeId(5)));
  let plan = RlsPlanner::compile(&insert).expect("compile");
  let err = plan
    .enforce(Cmd::Insert, &RlsRow::new().with_scope(Some(ScopeId(6))))
    .expect_err("scope violation");
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn plan_cache_key_tracks_role_bypass_and_version() {
  let policy_li = vec![permissive(1, PolicyCmd::Select, None)];
  let base = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li).with_version(7);
  let key = RlsPlanner::compile(&base).expect("compile").cache_key;
  assert_eq!(
    key,
    RlsPlanner::compile(&base).expect("recompile").cache_key
  );

  let role = RlsRequest::new(TABLE, RoleId(2), Cmd::Select, &policy_li).with_version(7);
  assert_ne!(key, RlsPlanner::compile(&role).expect("role").cache_key);
  let bypass = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_version(7)
    .with_bypass(true);
  assert_ne!(key, RlsPlanner::compile(&bypass).expect("bypass").cache_key);
  let version = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li).with_version(8);
  assert_ne!(
    key,
    RlsPlanner::compile(&version).expect("version").cache_key
  );
  let scoped = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_version(7)
    .with_scope(Some(ScopeId(5)));
  assert_ne!(
    key,
    RlsPlanner::compile(&scoped).expect("scope").cache_key,
    "a cached plan must not cross a Mode A scope"
  );

  let expected = PlanCacheKey {
    role_id: ROLE,
    bypass_rls: false,
    policy_version: 7,
    mode_a_scope: None,
  };
  assert_eq!(key, expected);
}

#[test]
fn security_definer_uses_the_view_owner() {
  let policy_li = vec![
    permissive(1, PolicyCmd::Select, Some(RlsExpr::pred("owner_ok", true)))
      .with_role_li(vec![RoleId(2)]),
  ];
  let invoker = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&invoker).expect("compile");
  assert!(plan.applied_policy_li.is_empty());
  assert_eq!(plan.effective_role, ROLE);
  assert!(plan.using.is_some());
  assert!(
    !plan
      .visible(&RlsRow::new().with_pred("owner_ok", true))
      .expect("eval")
  );

  let definer = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(SecurityMode::definer(RoleId(2), false, false));
  let plan = RlsPlanner::compile(&definer).expect("compile");
  assert_eq!(plan.effective_role, RoleId(2));
  assert_eq!(plan.applied_policy_li, [1]);
  assert!(
    plan
      .visible(&RlsRow::new().with_pred("owner_ok", true))
      .expect("eval")
  );
}

#[test]
fn security_definer_uses_owner_privileges_not_invoker() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::pred("owner_ok", false)),
  )];

  // The invoker owns the table and has BYPASSRLS, but the definer owner does
  // not: the invoker's privileges must never elevate the function.
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_bypass(true)
    .with_owner(true)
    .with_security(SecurityMode::definer(RoleId(2), false, false));
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.bypassed);
  assert!(!plan.cache_key.bypass_rls);
  assert_eq!(plan.applied_policy_li, [1]);

  // Conversely, the owner's BYPASSRLS applies even when the invoker lacks it.
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(SecurityMode::definer(RoleId(2), true, false));
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.bypassed);
  assert!(plan.applied_policy_li.is_empty());

  // The owner's table ownership bypasses unless FORCE ROW LEVEL SECURITY.
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(SecurityMode::definer(RoleId(2), false, true));
  assert!(RlsPlanner::compile(&req).expect("compile").bypassed);
  let forced = req.with_force_rls(true);
  assert!(!RlsPlanner::compile(&forced).expect("compile").bypassed);
}

#[test]
fn check_violation_names_the_policy_that_contributed_the_check() {
  let policy_li = vec![
    RlsPolicy::permissive(5, TABLE, PolicyCmd::Update).with_using(RlsExpr::pred("upd_old", true)),
    RlsPolicy::permissive(6, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ins_ok", true)),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::InsertOnConflictUpdate, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert_eq!(plan.applied_policy_li, [5, 6]);

  // Policy 5 appears first because the UPDATE `USING` branch sees it, but it
  // contributes no INSERT check; the violation must name policy 6.
  let bad = RlsRow::new().with_pred("ins_ok", false);
  match plan.enforce_branch(PolicyCmd::Insert, &bad) {
    Err(Error::RlsViolation { policy_id }) => assert_eq!(policy_id, 6),
    other => panic!("expected an INSERT check violation, got {other:?}"),
  }
}

#[test]
fn table_owner_bypasses_unless_force_rls() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::pred("denied", false)),
  )];
  let owner = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li).with_owner(true);
  assert!(RlsPlanner::compile(&owner).expect("compile").bypassed);

  let forced = owner.with_force_rls(true);
  let plan = RlsPlanner::compile(&forced).expect("compile");
  assert!(!plan.bypassed);
  assert!(
    !plan
      .visible(&RlsRow::new().with_pred("denied", false))
      .expect("eval")
  );
}

#[test]
fn merge_exposes_per_action_branches() {
  let policy_li = vec![
    RlsPolicy::permissive(1, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ins_ok", true)),
    RlsPolicy::permissive(2, TABLE, PolicyCmd::Update)
      .with_using(RlsExpr::pred("upd_old", true))
      .with_check(RlsExpr::pred("upd_ok", true)),
    RlsPolicy::permissive(3, TABLE, PolicyCmd::Delete).with_using(RlsExpr::pred("del_old", true)),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Merge, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");

  let using_cmd_li: Vec<PolicyCmd> = plan.branch_using_li.iter().map(|(cmd, _)| *cmd).collect();
  assert_eq!(
    using_cmd_li,
    [PolicyCmd::Select, PolicyCmd::Update, PolicyCmd::Delete]
  );
  let check_cmd_li: Vec<PolicyCmd> = plan.branch_check_li.iter().map(|(cmd, _)| *cmd).collect();
  assert_eq!(check_cmd_li, [PolicyCmd::Insert, PolicyCmd::Update]);

  let insert_row = RlsRow::new().with_pred("ins_ok", true);
  assert!(plan.enforce_branch(PolicyCmd::Insert, &insert_row).is_ok());
  let update_row = RlsRow::new()
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert!(plan.enforce_branch(PolicyCmd::Update, &update_row).is_ok());
  let delete_row = RlsRow::new().with_pred("del_old", true);
  assert!(
    plan
      .visible_branch(PolicyCmd::Delete, &delete_row)
      .expect("delete using")
  );
  let hidden = RlsRow::new().with_pred("del_old", false);
  assert!(
    !plan
      .visible_branch(PolicyCmd::Delete, &hidden)
      .expect("delete using")
  );
}
