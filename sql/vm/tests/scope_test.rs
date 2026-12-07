use anydb_base::OwnedDatum;
use anydb_sql_vm::{Error, VarScope, VarValue};

#[test]
fn frame_shadow_and_restore() {
  let mut scope = VarScope::new();
  scope
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(1)), false, false)
    .expect("root declaration succeeds");
  assert_eq!(scope.depth(), 1);

  scope.push_frame();
  scope
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(2)), false, false)
    .expect("shadow declaration succeeds");
  scope
    .declare(
      "y",
      VarValue::Scalar(OwnedDatum::Text("inner".into())),
      false,
      false,
    )
    .expect("inner declaration succeeds");
  assert_eq!(
    scope.lookup("x"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(2)))
  );
  assert_eq!(
    scope.lookup("y"),
    Some(&VarValue::Scalar(OwnedDatum::Text("inner".into())))
  );

  let frame = scope.pop_frame().expect("inner frame is popped");
  assert_eq!(frame.len(), 2);
  assert_eq!(
    scope.lookup("x"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(1)))
  );
  assert!(!scope.contains("y"));

  assert!(scope.pop_frame().is_none());
  assert_eq!(scope.depth(), 1);
}

#[test]
fn assignment_rejects_duplicate_constant_and_missing_name() {
  let mut scope = VarScope::new();
  scope
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(1)), false, false)
    .expect("declaration succeeds");
  assert_eq!(
    scope.declare("x", VarValue::Scalar(OwnedDatum::Int8(2)), false, false),
    Err(Error::DuplicateVar("x".into()))
  );

  scope
    .assign("x", OwnedDatum::Int8(9))
    .expect("mutable variable accepts assignment");
  assert_eq!(
    scope.lookup("x"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(9)))
  );

  scope
    .declare("c", VarValue::Scalar(OwnedDatum::Int8(3)), true, false)
    .expect("constant declaration succeeds");
  assert_eq!(
    scope.assign("c", OwnedDatum::Int8(4)),
    Err(Error::ConstantVar("c".into()))
  );
  assert_eq!(
    scope.lookup("c"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(3)))
  );

  assert_eq!(
    scope.assign("missing", OwnedDatum::Null),
    Err(Error::UndefinedVar("missing".into()))
  );
}

#[test]
fn default_scope_matches_new_and_keeps_a_root_frame() {
  let mut scope = VarScope::default();
  assert_eq!(scope, VarScope::new());
  assert_eq!(scope.depth(), 1);
  scope.push_frame();
  scope
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(1)), false, false)
    .expect("frame declaration succeeds");
  scope.truncate_frame();
  assert_eq!(scope.depth(), 1);
  assert!(!scope.contains("x"));
}
