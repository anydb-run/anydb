use anydb_fdl::{ErrorKind, parse_checked};

fn error(src: &str) -> anydb_fdl::Error {
  parse_checked(src).expect_err("schema must be rejected")
}

#[test]
fn duplicate_tag_reports_the_second_tag_location() {
  let src = "message A {\n  int32 x = 1;\n  int32 y = 1;\n}\n";
  let err = error(src);
  assert_eq!(err.line(), 3);
  assert_eq!(err.col(), 13);
  assert!(matches!(
    &err.kind(),
    ErrorKind::DuplicateTag {
      tag: 1,
      first_line: 2
    }
  ));
  assert!(err.snippet().contains("int32 y"));
  assert!(err.to_string().contains("at 3:13"));
}

#[test]
fn tag_zero_is_reserved() {
  let src = "message A {\n  int32 x = 0;\n}\n";
  assert!(matches!(error(src).kind(), ErrorKind::ZeroTag));
}

#[test]
fn negative_and_too_large_tag_is_rejected() {
  let negative = "message A {\n  int32 x = -1;\n}\n";
  assert!(matches!(
    error(negative).kind(),
    ErrorKind::TagOutOfRange(-1)
  ));

  let too_large = "message A {\n  int32 x = 536870912;\n}\n";
  assert!(matches!(
    error(too_large).kind(),
    ErrorKind::TagOutOfRange(536_870_912)
  ));
}

#[test]
fn duplicate_enum_value_is_rejected() {
  let src = "enum E {\n  A = 0;\n  B = 0;\n}\n";
  let err = error(src);
  assert_eq!(err.line(), 3);
  assert_eq!(err.col(), 7);
  assert!(matches!(
    &err.kind(),
    ErrorKind::DuplicateEnumValue {
      value: 0,
      first_line: 2
    }
  ));
}

#[test]
fn undefined_type_reports_the_reference_location() {
  let src = "message A {\n  Missing m = 1;\n}\n";
  let err = error(src);
  assert_eq!(err.line(), 2);
  assert_eq!(err.col(), 3);
  assert!(matches!(
    &err.kind(),
    ErrorKind::UndefinedType { name } if name == "Missing"
  ));
}

#[test]
fn direct_value_cycle_is_rejected() {
  let src = r#"
message A {
  B b = 1;
}
message B {
  A a = 1;
}
"#;
  assert!(matches!(
    &error(src).kind(),
    ErrorKind::ValueCycle { path } if path == "A -> B -> A"
  ));

  let self_ref = "message Node {\n  Node next = 1;\n}\n";
  assert!(matches!(
    &error(self_ref).kind(),
    ErrorKind::ValueCycle { path } if path == "Node -> Node"
  ));
}

#[test]
fn ref_and_collection_break_cycle() {
  let src = r#"
message Node {
  ref Node parent = 1;
  list<Node> child_li = 2;
  map<string, Node> index = 3;
}
"#;
  parse_checked(src).expect("ref and collections break the cycle");

  let optional = r#"
message Node {
  optional Node next = 1;
}
"#;
  assert!(matches!(
    &error(optional).kind(),
    ErrorKind::ValueCycle { .. }
  ));
}

#[test]
fn duplicate_and_out_of_range_type_id_is_rejected() {
  let src = "message A [id = 5] {\n  int32 x = 1;\n}\nenum B [id = 5] {\n  X = 0;\n}\n";
  let err = error(src);
  assert_eq!(err.line(), 4);
  assert!(matches!(
    &err.kind(),
    ErrorKind::DuplicateTypeId {
      id: 5,
      first_line: 1
    }
  ));

  let out_of_range = "message A [id = 4294967296] {\n  int32 x = 1;\n}\n";
  assert!(matches!(
    error(out_of_range).kind(),
    ErrorKind::TypeIdOutOfRange(4_294_967_296)
  ));
}

#[test]
fn nested_type_resolve_through_parent_scope() {
  let src = r#"
message Outer {
  message Inner {
    int32 value = 1;
  }
  Inner inner = 1;
}
message Other {
  Outer.Inner cached = 1;
}
"#;
  parse_checked(src).expect("nested names resolve");
}

#[test]
fn syntax_error_carry_line_and_column() {
  let src = "message A {\n  int32 x = ;\n}\n";
  let err = error(src);
  assert_eq!(err.line(), 2);
  assert_eq!(err.col(), 13);
  assert!(matches!(&err.kind(), ErrorKind::UnexpectedToken { .. }));

  let src = "message A {\n  /* never closed\n";
  let err = error(src);
  assert!(matches!(err.kind(), ErrorKind::UnterminatedComment));
  assert_eq!(err.line(), 2);
}

#[test]
fn duplicate_declaration_and_name_are_rejected() {
  let dup_decl = "message A {\n  int32 x = 1;\n}\nmessage A {\n  int32 y = 2;\n}\n";
  assert!(matches!(
    &error(dup_decl).kind(),
    ErrorKind::DuplicateDecl { name } if name == "A"
  ));

  let dup_field = "message M {\n  int32 x = 1;\n  string x = 2;\n}\n";
  assert!(matches!(
    &error(dup_field).kind(),
    ErrorKind::DuplicateName { name } if name == "x"
  ));

  let dup_value = "enum E {\n  A = 0;\n  A = 1;\n}\n";
  assert!(matches!(
    &error(dup_value).kind(),
    ErrorKind::DuplicateName { name } if name == "A"
  ));
}

#[test]
fn enum_value_must_fit_i32() {
  let src = "enum E {\n  A = 2147483648;\n}\n";
  assert!(matches!(
    error(src).kind(),
    ErrorKind::EnumValueOutOfRange(2_147_483_648)
  ));
}

#[test]
fn duplicate_id_option_is_rejected() {
  let src = "message M [id = 1, id = 2] {\n  int32 x = 1;\n}\n";
  assert!(matches!(
    &error(src).kind(),
    ErrorKind::DuplicateTypeOption { name } if name == "id"
  ));
}

#[test]
fn map_key_reject_modifier() {
  let src = "message M {\n  map<ref string, int32> m = 1;\n}\n";
  assert!(matches!(
    &error(src).kind(),
    ErrorKind::UnexpectedToken { .. }
  ));
}

#[test]
fn map_key_must_be_orderable() {
  for src in [
    "message M {\n  map<float32, int32> m = 1;\n}\n",
    "message M {\n  map<bytes, int32> m = 1;\n}\n",
    "message M {\n  map<Address, int32> m = 1;\n}\nmessage Address {\n  int32 x = 1;\n}\n",
  ] {
    assert!(matches!(
      &error(src).kind(),
      ErrorKind::MapKeyUnsupported { .. }
    ));
  }

  let ok = "message M {\n  map<string, int32> a = 1;\n  map<uuid, int32> b = 2;\n  map<int64, int32> c = 3;\n}\n";
  parse_checked(ok).expect("orderable keys are accepted");
}

#[test]
fn union_case_participate_in_value_cycle() {
  let src = r#"
message A {
  U u = 1;
}
union U {
  A a = 1;
}
"#;
  assert!(matches!(
    &error(src).kind(),
    ErrorKind::ValueCycle { path } if path == "A -> U -> A"
  ));
}

#[test]
fn empty_enum_and_union_are_rejected() {
  assert!(matches!(
    &error("enum E {\n}\n").kind(),
    ErrorKind::EmptyDecl { name } if name == "E"
  ));
  assert!(matches!(
    &error("union U {\n}\n").kind(),
    ErrorKind::EmptyDecl { name } if name == "U"
  ));
}

#[test]
fn comment_inside_qualified_path_resolve() {
  let src = r#"
message Outer {
  message Inner {
    int32 value = 1;
  }
}
message Other {
  Outer /* nested */ . Inner cached = 1;
}
"#;
  parse_checked(src).expect("comments between path segments are skipped");
}

#[test]
fn negative_enum_value_is_rejected() {
  let src = "enum E {\n  A = -1;\n}\n";
  assert!(matches!(
    error(src).kind(),
    ErrorKind::EnumValueOutOfRange(-1)
  ));
}

#[test]
fn normalized_identifier_collision_is_rejected() {
  for src in [
    "message M {\n  int32 userId = 1;\n  int32 user_id = 2;\n}\n",
    "enum E {\n  FOO_BAR = 0;\n  FooBar = 1;\n}\n",
    "message FooBar {\n  int32 x = 1;\n}\nmessage foo_bar {\n  int32 y = 1;\n}\n",
  ] {
    assert!(matches!(
      error(src).kind(),
      ErrorKind::DuplicateRustName { .. }
    ));
  }
}

#[test]
fn reserved_type_id_and_declaration_name_are_rejected() {
  assert!(matches!(
    error("message M [id = 4294967295] {\n  int32 x = 1;\n}\n").kind(),
    ErrorKind::ReservedTypeId(4_294_967_295)
  ));
  for src in [
    "message FdlBytes {\n  int32 x = 1;\n}\n",
    "message fdl_bytes {\n  int32 x = 1;\n}\n",
    "message result {\n  int32 x = 1;\n}\n",
  ] {
    assert!(matches!(
      error(src).kind(),
      ErrorKind::ReservedRustName { .. }
    ));
  }
  assert!(matches!(
    error("message type_id {\n  int32 x = 1;\n}\n").kind(),
    ErrorKind::ReservedRustName { .. }
  ));
}

#[test]
fn result_variant_declaration_names_are_rejected() {
  for (src, expected) in [
    ("message Ok {\n  int32 x = 1;\n}\n", "Ok"),
    ("message Err {\n  int32 x = 1;\n}\n", "Err"),
    ("enum Ok {\n  A = 0;\n}\n", "Ok"),
    ("enum Err {\n  A = 0;\n}\n", "Err"),
    ("union Ok {\n  int32 x = 1;\n}\n", "Ok"),
    ("union Err {\n  int32 x = 1;\n}\n", "Err"),
  ] {
    assert!(matches!(
      error(src).kind(),
      ErrorKind::ReservedRustName { name } if name == expected
    ));
  }
}

#[test]
fn primitive_type_name_cannot_shadow_a_module() {
  for (src, expected) in [
    (
      "message Outer {\n  message i32 {\n    int32 x = 1;\n  }\n}\n",
      "i32",
    ),
    (
      "message Outer {\n  message bool {\n    int32 x = 1;\n  }\n}\n",
      "bool",
    ),
    (
      "message f64 {\n  message Inner {\n    int32 x = 1;\n  }\n}\n",
      "f64",
    ),
  ] {
    assert!(matches!(
      error(src).kind(),
      ErrorKind::ReservedRustName { name } if name == expected
    ));
  }
}

#[test]
fn deep_nesting_is_rejected() {
  let mut src = String::from("message M {\n  ");
  for _ in 0..200 {
    src.push_str("list<");
  }
  src.push_str("int32");
  for _ in 0..200 {
    src.push('>');
  }
  src.push_str(" x = 1;\n}\n");
  assert!(matches!(error(&src).kind(), ErrorKind::NestingTooDeep(_)));
}

#[test]
fn union_variant_use_pascal_case_name() {
  let src = "union U {\n  int32 foo_1 = 1;\n  int32 foo1 = 2;\n}\n";
  assert!(matches!(
    error(src).kind(),
    ErrorKind::DuplicateRustName { .. }
  ));
}

#[test]
fn letterless_message_cannot_shadow_its_child_module() {
  let src = "message _1 {\n  message Inner {\n    int32 x = 1;\n  }\n}\n";
  assert!(matches!(
    error(src).kind(),
    ErrorKind::DuplicateRustName { .. }
  ));
}

#[test]
fn collection_element_ref_is_rejected() {
  for src in [
    "message M {\n  list<ref M> child_li = 1;\n}\n",
    "message M {\n  map<string, ref M> child_map = 1;\n}\n",
  ] {
    assert!(matches!(
      error(src).kind(),
      ErrorKind::RefPositionUnsupported { .. }
    ));
  }
}
