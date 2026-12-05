use anydb_fdl::{Decl, ErrorKind, FdlFile, Message, OptionValue, Scalar, TypeExpr, parse_checked};

const SCHEMA: &str = r#"// Apache Fory IDL surface, without any SQL keyword.
package com.example.models alias models_v1;

option java_package = "com.example.models";
option enable_auto_type_id = true;

import "common/types.fdl";
import 'common/enums.fdl';

/* block comment
   spanning lines */
enum Status [id = 100] {
  PENDING = 0; // trailing comment
  ACTIVE = 1;
  COMPLETED = 2;
}

message Address [id = 101] {
  string street = 1;
  string city = 2;
}

message User [id = 200] {
  message Phone [id = 201] {
    string number = 1;
    Status kind = 2;
  }

  optional string email = 1;
  u8 age = 2;
  i8 delta = 3;
  uint8 uage = 4;
  int8 idelta = 5;
  u16 s16 = 6;
  i16 i16v = 7;
  u32 u32v = 8;
  i32 i32v = 9;
  u64 u64v = 10;
  i64 i64v = 11;
  u128 u128v = 12;
  i128 i128v = 13;
  f32 f32v = 14;
  f64 f64v = 15;
  bool active = 16;
  bytes blob = 17;
  uuid uid = 18;
  timestamp created_at = 19;
  numeric amount = 20;
  json payload = 21;
  list<string> tag_li = 22;
  map<string, int32> score = 23;
  repeated Address address_li = 24;
  ref User parent = 25;
  list<Address> friend_li = 26;
  Phone phone = 27;
  Address home id = 28;
  string flagged = 29 [packed = true];
  string tagged [id = 31];
}
"#;

fn find_message<'f, 'a>(file: &'f FdlFile<'a>, name: &str) -> &'f Message<'a> {
  for decl in &file.decl_li {
    if let Decl::Message(message) = decl
      && message.name == name
    {
      return message;
    }
  }
  panic!("message {name} not found");
}

#[test]
fn parse_package_option_and_import() {
  let file = parse_checked(SCHEMA).expect("schema parses");
  let package = file.package.as_ref().expect("package present");
  assert_eq!(package.path, "com.example.models");
  assert_eq!(package.alias, Some("models_v1"));

  assert_eq!(file.import_li.len(), 2);
  assert_eq!(file.import_li[0].path, "common/types.fdl");
  assert_eq!(file.import_li[1].path, "common/enums.fdl");

  assert_eq!(file.option_li.len(), 2);
  assert_eq!(file.option_li[0].name, "java_package");
  assert_eq!(file.option_li[1].value, OptionValue::Bool(true));
}

#[test]
fn parse_nested_type_and_scalar() {
  let file = parse_checked(SCHEMA).expect("schema parses");
  let user = find_message(&file, "User");
  assert_eq!(user.id.expect("message id").value, 200);
  assert_eq!(user.decl_li.len(), 1);
  let Decl::Message(phone) = &user.decl_li[0] else {
    panic!("nested declaration is not a message");
  };
  assert_eq!(phone.name, "Phone");

  let expected = [
    (1, Scalar::U8),
    (2, Scalar::I8),
    (3, Scalar::U8),
    (4, Scalar::I8),
    (5, Scalar::U16),
    (6, Scalar::I16),
    (7, Scalar::U32),
    (8, Scalar::I32),
    (9, Scalar::U64),
    (10, Scalar::I64),
    (11, Scalar::U128),
    (12, Scalar::I128),
    (13, Scalar::F32),
    (14, Scalar::F64),
    (15, Scalar::Bool),
    (16, Scalar::Bytes),
    (17, Scalar::Uuid),
    (18, Scalar::Timestamp),
    (19, Scalar::Decimal),
    (20, Scalar::Json),
  ];
  for (index, kind) in expected {
    assert_eq!(
      &user.field_li[index].ty,
      &TypeExpr::Scalar(kind),
      "field {}",
      user.field_li[index].name
    );
  }
}

#[test]
fn parse_collection_modifier_and_tag() {
  let file = parse_checked(SCHEMA).expect("schema parses");
  let user = find_message(&file, "User");
  assert!(user.field_li[0].optional);

  let TypeExpr::List(tag_li) = &user.field_li[21].ty else {
    panic!("tag_li is not a list");
  };
  assert_eq!(tag_li.elem.as_ref(), &TypeExpr::Scalar(Scalar::Text));

  let TypeExpr::Map(score) = &user.field_li[22].ty else {
    panic!("score is not a map");
  };
  assert_eq!(score.key.as_ref(), &TypeExpr::Scalar(Scalar::Text));
  assert_eq!(score.value.as_ref(), &TypeExpr::Scalar(Scalar::I32));

  let TypeExpr::List(address_li) = &user.field_li[23].ty else {
    panic!("repeated field is not a list");
  };
  assert_eq!(address_li.elem.as_ref(), &TypeExpr::Named("Address".into()));

  assert!(user.field_li[24].reference);
  let TypeExpr::List(friend_li) = &user.field_li[25].ty else {
    panic!("friend_li is not a list");
  };
  assert!(!friend_li.reference);
  assert_eq!(friend_li.elem.as_ref(), &TypeExpr::Named("Address".into()));

  assert_eq!(user.field_li[27].tag, 28);
  assert_eq!(user.field_li[28].tag, 29);
  assert_eq!(user.field_li[29].tag, 31);
  assert_eq!(user.field_li[29].option_li[0].name, "id");
}

#[test]
fn parse_nested_collection_and_element_modifier() {
  let src = "message M {\n  list<map<string, list<optional i32>>> nested = 1;\n}\n";
  let file = parse_checked(src).expect("schema parses");
  let Decl::Message(message) = &file.decl_li[0] else {
    panic!("declaration is not a message");
  };
  let TypeExpr::List(outer) = &message.field_li[0].ty else {
    panic!("field is not a list");
  };
  let TypeExpr::Map(map) = outer.elem.as_ref() else {
    panic!("list element is not a map");
  };
  let TypeExpr::List(inner) = map.value.as_ref() else {
    panic!("map value is not a list");
  };
  assert!(inner.optional);
  assert_eq!(inner.elem.as_ref(), &TypeExpr::Scalar(Scalar::I32));
}

#[test]
fn crlf_input_keeps_line_number() {
  let src = "message M {\r\n  int32 x = 1;\r\n  int32 y = 1;\r\n}\r\n";
  let err = anydb_fdl::parse_checked(src).expect_err("duplicate tag");
  assert_eq!(err.line(), 3);
  assert_eq!(err.col(), 13);
}

#[test]
fn empty_and_comment_only_input_is_valid() {
  let file = parse_checked("  // only a comment\n/* and a block */\n").expect("empty schema");
  assert!(file.decl_li.is_empty());
  assert!(file.package.is_none());
}

#[test]
fn utf8_bom_is_ignored() {
  let src = "\u{feff}message M {\n  int32 x = 1;\n}\n";
  let file = parse_checked(src).expect("BOM-prefixed schema parses");
  assert_eq!(file.decl_li[0].name(), "M");
}

#[test]
fn duplicate_package_declaration_is_rejected() {
  let src = "package a;\npackage b;\nmessage M {\n  int32 x = 1;\n}\n";
  let err = anydb_fdl::parse_checked(src).expect_err("duplicate package");
  assert!(matches!(err.kind(), ErrorKind::DuplicatePackage));
}

#[test]
fn message_body_option_id_is_honoured_and_conflict_is_rejected() {
  let src = "message M {\n  option id = 7;\n  int32 x = 1;\n}\n";
  let file = parse_checked(src).expect("message body id");
  assert_eq!(file.decl_li[0].id().expect("id").value, 7);

  let conflict = "message M [id = 1] {\n  option id = 2;\n  int32 x = 1;\n}\n";
  let err = parse_checked(conflict).expect_err("conflicting ids");
  assert!(matches!(err.kind(), ErrorKind::DuplicateTypeOption { .. }));
}

#[test]
fn field_id_option_is_validated() {
  for src in [
    "message M {\n  int32 x = 1 [id = 2];\n}\n",
    "message M {\n  int32 x [id = 1, id = 2];\n}\n",
    "message M {\n  int32 x [id = \"bad\"];\n}\n",
  ] {
    let err = parse_checked(src).expect_err("invalid field id option");
    assert!(matches!(
      err.kind(),
      ErrorKind::DuplicateTypeOption { .. } | ErrorKind::UnexpectedToken { .. }
    ));
  }
  let ok = "message M {\n  int32 x [id = 5];\n}\n";
  let file = parse_checked(ok).expect("id option supplies the tag");
  let Decl::Message(message) = &file.decl_li[0] else {
    panic!("not a message");
  };
  assert_eq!(message.field_li[0].tag, 5);
}

#[test]
fn i64_min_integer_literal_parses() {
  let src = "option min_i64 = -9223372036854775808;\nmessage M {\n  int32 x = 1;\n}\n";
  let file = parse_checked(src).expect("i64::MIN parses");
  assert_eq!(file.option_li[0].value, OptionValue::Int(i64::MIN));
}

#[test]
fn collection_element_ref_is_parsed_but_rejected() {
  let src = "message M {\n  list<ref M> child_li = 1;\n}\n";
  let file = anydb_fdl::parse(src).expect("raw parse keeps the modifier");
  let Decl::Message(message) = &file.decl_li[0] else {
    panic!("declaration is not a message");
  };
  let TypeExpr::List(list) = &message.field_li[0].ty else {
    panic!("field is not a list");
  };
  assert!(list.reference);
  let err = anydb_fdl::parse_checked(src).expect_err("nested ref is rejected");
  assert!(matches!(
    err.kind(),
    ErrorKind::RefPositionUnsupported { .. }
  ));
}

#[test]
fn field_ref_on_a_collection_is_rejected() {
  let src = "message M {\n  ref list<int32> item_li = 1;\n}\n";
  let err = anydb_fdl::parse_checked(src).expect_err("collection ref is rejected");
  assert!(matches!(
    err.kind(),
    ErrorKind::RefPositionUnsupported { .. }
  ));
}
