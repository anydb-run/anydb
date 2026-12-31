#[test]
fn deferred_autoid_stays_safe_outside_probe_keys() -> TestResult {
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let cluster = MockKvCluster::new();
  let auto = deferred_auto_id(
    auto_id_cache(&cluster)?,
    AutoIdKey::column(1, 2, 0, 3),
    AutoIdKind::Int8,
    2,
    true,
  );
  let projection = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
  let arbiter = [ColId::new(1)];
  let free = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Const(text("x")))],
      where_clause: None,
    },
    using_filter: None,
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  let host = BaseHost::new(store.meta().clone());
  assert!(
    !host.defer_auto_id(&auto, Some(&free), None, &projection, &[ColId::new(1)]),
    "deferral needs an explicit conflict clause"
  );
  assert!(
    !host.defer_auto_id(&auto, Some(&free), Some(&[]), &projection, &[ColId::new(1)]),
    "deferral needs a non-empty arbiter"
  );
  assert!(
    host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an unrelated update may wait for the probe"
  );
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(3)]
    ),
    "a primary-key identity value is needed before the probe"
  );
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&[ColId::new(3)]),
      &projection,
      &[ColId::new(1)]
    ),
    "an arbiter naming the identity column is value-dependent"
  );
  let writes_auto = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(2, ScalarExpr::Col(5))],
      where_clause: None,
    },
    ..free.clone()
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&writes_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "EXCLUDED.<id> must exist before the conflict probe"
  );
  let filters_auto = ConflictSpec {
    action: ConflictActionSpec::Nothing,
    using_filter: Some(Predicate::Eq(ScalarExpr::Col(5), ScalarExpr::Const(int(1)))),
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&filters_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an EXCLUDED read in the conflict filter must allocate first"
  );
  let checks_auto = ConflictSpec {
    check: Some(Predicate::Ge(ScalarExpr::Col(5), ScalarExpr::Const(int(0)))),
    ..free.clone()
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&checks_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "a conflict WITH CHECK observes the identity value"
  );
  let mut checked = table_meta();
  checked.constraint_li.push(ConstraintMeta {
    name: "c_positive".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(3)],
    expr_raw: None,
  });
  let checked = TableStore::new(checked, ColId::new(1))?;
  assert!(
    !BaseHost::new(checked.meta().clone()).defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "a table CHECK constraint may read the identity column"
  );

  let mut meta = table_meta();
  meta.column_li[2].attgenerated = GeneratedKind::Stored;
  let generated = TableStore::new(meta, ColId::new(1))?;
  assert!(
    !BaseHost::new(generated.meta().clone()).defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)],
    ),
    "a generated column is never allocated by the identity path"
  );
  Ok(())
}
