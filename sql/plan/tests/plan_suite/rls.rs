//! Policy composition, `WITH CHECK`, role inheritance, the `LEAKPROOF`
//! barrier.

use anydb_base::RoleId;
use anydb_plan::rls::{
  Cmd, PlanCacheKey, RlsError, RlsExpr, RlsPlanner, RlsPolicy, RlsRequest, RlsRow, RlsSecurity,
  cmd_applies,
};
use anydb_sql_ir::PolicyCommand as PolicyCmd;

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
fn policy_cmd_select_applies_to_merge_and_on_conflict_update() {
  assert!(cmd_applies(PolicyCmd::Select, Cmd::Merge));
  assert!(cmd_applies(PolicyCmd::Select, Cmd::InsertOnConflictUpdate));
  assert!(!cmd_applies(PolicyCmd::Select, Cmd::Insert));
  assert!(!cmd_applies(PolicyCmd::Select, Cmd::Delete));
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
fn inherited_role_membership_applies_group_policies() {
  // The role owns no policy itself; a group role grants both a permissive and
  // a restrictive policy, so skipping inheritance would both leak and bypass.
  let policy_li = vec![
    permissive(2, PolicyCmd::Select, Some(RlsExpr::pred("member_ok", true)))
      .with_role_li(vec![RoleId(10)]),
    restrictive(3, PolicyCmd::Select, RlsExpr::pred("not_secret", true))
      .with_role_li(vec![RoleId(10)]),
  ];
  let member_li = [RoleId(10)];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_role_member_li(&member_li)
    .with_member_version(4);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert_eq!(plan.applied_policy_li, [2, 3]);
  assert_eq!(plan.cache_key.role_member_version, 4);
  assert!(
    plan
      .visible(
        &RlsRow::new()
          .with_pred("member_ok", true)
          .with_pred("not_secret", true)
      )
      .expect("eval")
  );
  assert!(
    !plan
      .visible(
        &RlsRow::new()
          .with_pred("member_ok", true)
          .with_pred("not_secret", false)
      )
      .expect("eval"),
    "a member must not bypass a restrictive group policy"
  );
}

#[test]
fn insert_with_check_raises_42501() {
  let policy_li =
    vec![RlsPolicy::permissive(7, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ok", true))];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.using.is_none());

  let good = RlsRow::new().with_pred("ok", true);
  assert_eq!(plan.enforce(Cmd::Insert, &good), Ok(()));

  let bad = RlsRow::new().with_pred("ok", false);
  let err = plan
    .enforce(Cmd::Insert, &bad)
    .expect_err("check must fail");
  assert!(matches!(err, RlsError::PolicyViolation { policy_id: 7 }));
  assert_eq!(err.sqlstate(), "42501");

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
  assert!(matches!(err, RlsError::DefaultDeny));
  assert_eq!(err.sqlstate(), "42501");
}

#[test]
fn empty_with_check_is_default_deny_not_allow_all() {
  // An INSERT policy with only a USING qual has no effective check qual, so it
  // must be skipped; zero contributing permissive policies deny every row.
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Insert,
    Some(RlsExpr::pred("ignored", true)),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  let row = RlsRow::new().with_pred("ignored", true);
  assert!(matches!(
    plan.enforce(Cmd::Insert, &row),
    Err(RlsError::DefaultDeny)
  ));

  // A policy with no expressions at all is equally default-deny.
  let policy_li = vec![RlsPolicy::permissive(2, TABLE, PolicyCmd::Insert)];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(matches!(
    plan.enforce(Cmd::Insert, &RlsRow::new()),
    Err(RlsError::DefaultDeny)
  ));
}

#[test]
fn explicit_false_check_is_attributed_to_its_policy() {
  let policy_li =
    vec![RlsPolicy::permissive(9, TABLE, PolicyCmd::Insert).with_check(RlsExpr::False)];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  match plan.enforce(Cmd::Insert, &RlsRow::new()) {
    Err(RlsError::PolicyViolation { policy_id }) => assert_eq!(policy_id, 9),
    other => panic!("expected an explicit false check violation, got {other:?}"),
  }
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
  assert_eq!(plan.enforce(Cmd::Update, &row), Ok(()));
  let row = RlsRow::new().with_pred("old_ok", false);
  assert_eq!(
    plan.enforce(Cmd::Update, &row),
    Err(RlsError::PolicyViolation { policy_id: 3 })
  );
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
  assert_eq!(
    plan.branch_using_li.len(),
    1,
    "no column read means no SELECT branch"
  );

  let insert_row = RlsRow::new().with_pred("ins_ok", true);
  assert_eq!(plan.enforce_branch(PolicyCmd::Insert, &insert_row), Ok(()));
  let bad_insert = RlsRow::new().with_pred("ins_ok", false);
  let err = plan
    .enforce_branch(PolicyCmd::Insert, &bad_insert)
    .expect_err("insert branch");
  assert_eq!(err.sqlstate(), "42501");

  let update_row = RlsRow::new()
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert_eq!(plan.enforce_branch(PolicyCmd::Update, &update_row), Ok(()));
  assert!(
    plan
      .visible_branch(PolicyCmd::Update, &update_row)
      .expect("using")
  );
  let bad_update = RlsRow::new()
    .with_pred("upd_ok", false)
    .with_pred("upd_old", true);
  assert_eq!(
    plan.enforce_branch(PolicyCmd::Update, &bad_update),
    Err(RlsError::PolicyViolation { policy_id: 2 })
  );

  let both = RlsRow::new()
    .with_pred("ins_ok", true)
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert_eq!(plan.enforce(Cmd::InsertOnConflictUpdate, &both), Ok(()));
}

#[test]
fn column_reading_update_also_applies_select_policies() {
  let policy_li = vec![
    permissive(1, PolicyCmd::Update, Some(RlsExpr::pred("upd_ok", true))),
    restrictive(2, PolicyCmd::Select, RlsExpr::pred("visible", true)),
  ];
  let plain = RlsRequest::new(TABLE, ROLE, Cmd::Update, &policy_li);
  let plan = RlsPlanner::compile(&plain).expect("plain update");
  assert_eq!(
    plan
      .branch_using_li
      .iter()
      .map(|(cmd, _)| *cmd)
      .collect::<Vec<_>>(),
    [PolicyCmd::Update],
    "a write-only update does not run SELECT policies"
  );
  assert_eq!(plan.applied_policy_li, [1]);

  let reading = plain.with_reads_column(true);
  let plan = RlsPlanner::compile(&reading).expect("column read");
  assert_eq!(
    plan
      .branch_using_li
      .iter()
      .map(|(cmd, _)| *cmd)
      .collect::<Vec<_>>(),
    [PolicyCmd::Select, PolicyCmd::Update]
  );
  assert_eq!(plan.applied_policy_li, [1, 2]);
  assert!(
    !plan
      .visible_branch(
        PolicyCmd::Select,
        &RlsRow::new().with_pred("visible", false)
      )
      .expect("select using"),
    "a restrictive FOR SELECT policy must filter a column-reading update"
  );
}

#[test]
fn leakproof_barrier_keeps_unsafe_predicates_local() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::and_li(vec![
      RlsExpr::pred("org_ok", true),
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
  assert!(!filter.policy_local.is_leakproof());
  assert!(!filter.user_local.is_leakproof());
  assert!(filter.user_local.contains_pred("user_secret"));
  assert!(!filter.policy_local.contains_pred("user_secret"));
  assert!(!filter.pushdown.contains_pred("user_secret"));
  assert!(filter.barrier, "the merged plan still needs a barrier");

  let safe_user = RlsExpr::pred("user_safe", true);
  let filter = plan.barrier.plan_user(safe_user);
  assert!(filter.pushdown.is_leakproof());
  assert!(filter.pushdown.contains_pred("user_safe"));
  assert!(filter.user_local.is_true());
  assert!(
    filter.barrier,
    "the policy-local stage still needs a barrier"
  );

  let policy_li = vec![permissive(
    2,
    PolicyCmd::Select,
    Some(RlsExpr::pred("safe", true)),
  )];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.barrier.barrier);

  let policy_li =
    vec![permissive(3, PolicyCmd::Select, Some(RlsExpr::pred("opaque", false))).leakproof()];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.barrier.barrier);
  assert!(plan.barrier.pushdown.is_leakproof());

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
fn plan_cache_key_tracks_role_bypass_rls_and_membership() {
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
  // ENABLE/DISABLE ROW LEVEL SECURITY must not share a cached plan, even
  // though both compile to a bypassed plan.
  let disabled = base.clone().with_rls_enabled(false);
  let disabled_plan = RlsPlanner::compile(&disabled).expect("disabled");
  assert!(disabled_plan.bypassed);
  assert!(disabled_plan.cache_key.bypass_rls);
  assert!(!disabled_plan.cache_key.rls_enabled);
  assert_ne!(key, disabled_plan.cache_key);

  let other_cmd = RlsRequest::new(TABLE, ROLE, Cmd::Update, &policy_li).with_version(7);
  assert_ne!(key, RlsPlanner::compile(&other_cmd).expect("cmd").cache_key);

  let member_li = [RoleId(10)];
  let membership = base
    .clone()
    .with_role_member_li(&member_li)
    .with_member_version(3);
  assert_ne!(
    key,
    RlsPlanner::compile(&membership)
      .expect("membership")
      .cache_key
  );

  let upd = RlsRequest::new(TABLE, ROLE, Cmd::Update, &policy_li).with_version(7);
  let upd_read = upd.clone().with_reads_column(true);
  assert_ne!(
    RlsPlanner::compile(&upd).expect("upd").cache_key,
    RlsPlanner::compile(&upd_read).expect("upd_read").cache_key
  );

  for cmd in [Cmd::Delete, Cmd::InsertOnConflictUpdate] {
    let plain = RlsRequest::new(TABLE, ROLE, cmd, &policy_li).with_version(7);
    let reading = plain.clone().with_reads_column(true);
    assert_ne!(
      RlsPlanner::compile(&plain).expect("plain").cache_key,
      RlsPlanner::compile(&reading).expect("reading").cache_key
    );
  }

  let policy_with_select = vec![
    permissive(1, PolicyCmd::Delete, Some(RlsExpr::pred("del_ok", true))),
    restrictive(2, PolicyCmd::Select, RlsExpr::pred("visible", true)),
  ];
  let del_plain = RlsRequest::new(TABLE, ROLE, Cmd::Delete, &policy_with_select).with_version(7);
  let del_read = del_plain.clone().with_reads_column(true);
  let del_plain_plan = RlsPlanner::compile(&del_plain).expect("del plain");
  let del_read_plan = RlsPlanner::compile(&del_read).expect("del read");
  assert_ne!(del_plain_plan.cache_key, del_read_plan.cache_key);
  let hidden_row = RlsRow::new()
    .with_pred("del_ok", true)
    .with_pred("visible", false);
  assert!(
    del_plain_plan.visible(&hidden_row).expect("del plain"),
    "write-only DELETE without reads_column does not run FOR SELECT"
  );
  assert!(
    !del_read_plan.visible(&hidden_row).expect("del read"),
    "column-reading DELETE must enforce restrictive FOR SELECT"
  );

  let expected = PlanCacheKey {
    role_id: ROLE,
    bypass_rls: false,
    policy_version: 7,
    table_id: TABLE,
    cmd: Cmd::Select,
    rls_enabled: true,
    reads_column: false,
    role_member_version: 0,
  };
  assert_eq!(key, expected);
}

#[test]
fn security_definer_uses_the_view_owner() {
  let policy_li = vec![
    permissive(1, PolicyCmd::Select, Some(RlsExpr::pred("owner_ok", true)))
      .with_role_li(vec![RoleId(2)]),
  ];
  let owner_member_li = [RoleId(10)];
  let invoker = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li);
  let plan = RlsPlanner::compile(&invoker).expect("compile");
  assert!(plan.applied_policy_li.is_empty());
  assert_eq!(plan.effective_role, ROLE);
  assert_eq!(plan.using, Some(RlsExpr::False));
  assert!(
    !plan
      .visible(&RlsRow::new().with_pred("owner_ok", true))
      .expect("eval")
  );

  let definer = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(RlsSecurity::definer(RoleId(2), false, false))
    .with_owner_role_member_li(&owner_member_li);
  let plan = RlsPlanner::compile(&definer).expect("compile");
  assert_eq!(plan.effective_role, RoleId(2));
  assert_eq!(plan.applied_policy_li, [1]);
  assert!(
    plan
      .visible(&RlsRow::new().with_pred("owner_ok", true))
      .expect("eval")
  );

  // The definer owner's inherited memberships select the owner's policies too.
  let group_policy = vec![
    permissive(2, PolicyCmd::Select, Some(RlsExpr::pred("group_ok", true)))
      .with_role_li(vec![RoleId(10)]),
  ];
  let definer = RlsRequest::new(TABLE, ROLE, Cmd::Select, &group_policy)
    .with_security(RlsSecurity::definer(RoleId(2), false, false))
    .with_role_member_li(&[RoleId(10)])
    .with_owner_role_member_li(&owner_member_li);
  let plan = RlsPlanner::compile(&definer).expect("compile");
  assert_eq!(plan.applied_policy_li, [2]);
}

#[test]
fn security_definer_uses_owner_privileges_not_invoker() {
  let policy_li = vec![permissive(
    1,
    PolicyCmd::Select,
    Some(RlsExpr::pred("owner_ok", false)),
  )];

  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_bypass(true)
    .with_owner(true)
    .with_security(RlsSecurity::definer(RoleId(2), false, false));
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(!plan.bypassed);
  assert!(!plan.cache_key.bypass_rls);
  assert_eq!(plan.applied_policy_li, [1]);

  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(RlsSecurity::definer(RoleId(2), true, false));
  let plan = RlsPlanner::compile(&req).expect("compile");
  assert!(plan.bypassed);
  assert!(plan.applied_policy_li.is_empty());

  let req = RlsRequest::new(TABLE, ROLE, Cmd::Select, &policy_li)
    .with_security(RlsSecurity::definer(RoleId(2), false, true));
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

  let bad = RlsRow::new().with_pred("ins_ok", false);
  match plan.enforce_branch(PolicyCmd::Insert, &bad) {
    Err(RlsError::PolicyViolation { policy_id }) => assert_eq!(policy_id, 6),
    other => panic!("expected an INSERT check violation, got {other:?}"),
  }
}

#[test]
fn restrictive_failure_names_the_restrictive_policy() {
  let policy_li = vec![
    RlsPolicy::permissive(5, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("ok", true)),
    RlsPolicy::restrictive(7, TABLE, PolicyCmd::Insert).with_check(RlsExpr::pred("restrict", true)),
  ];
  let req = RlsRequest::new(TABLE, ROLE, Cmd::Insert, &policy_li);
  let plan = RlsPlanner::compile(&req).expect("compile");
  let row = RlsRow::new()
    .with_pred("ok", true)
    .with_pred("restrict", false);
  match plan.enforce(Cmd::Insert, &row) {
    Err(RlsError::PolicyViolation { policy_id }) => assert_eq!(policy_id, 7),
    other => panic!("expected a restrictive check violation, got {other:?}"),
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
  let check_cmd_li: Vec<PolicyCmd> = plan
    .branch_check_li
    .iter()
    .map(|branch| branch.cmd)
    .collect();
  assert_eq!(check_cmd_li, [PolicyCmd::Insert, PolicyCmd::Update]);

  let insert_row = RlsRow::new().with_pred("ins_ok", true);
  assert_eq!(plan.enforce_branch(PolicyCmd::Insert, &insert_row), Ok(()));
  let update_row = RlsRow::new()
    .with_pred("upd_ok", true)
    .with_pred("upd_old", true);
  assert_eq!(plan.enforce_branch(PolicyCmd::Update, &update_row), Ok(()));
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
