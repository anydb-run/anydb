//! MariaDB type-modifier accessors over the shared IR.

use anydb_spi_type::SqlType;
use anydb_sql_ir::{TypeMod, TypeName};

#[test]
fn fractional_precision_is_only_defined_for_temporal_types() {
  let datetime = TypeName::new(SqlType::Timestamp).with_typmod(TypeMod::Length(6));
  assert_eq!(datetime.fsp(), Some(6));
  let timestamp = TypeName::new(SqlType::TimestampTz).with_typmod(TypeMod::Length(0));
  assert_eq!(timestamp.fsp(), Some(0));
  let time = TypeName::new(SqlType::Time).with_typmod(TypeMod::Length(3));
  assert_eq!(time.fsp(), Some(3));
  let too_precise = TypeName::new(SqlType::Timestamp).with_typmod(TypeMod::Length(7));
  assert_eq!(too_precise.fsp(), None);
  let text = TypeName::new(SqlType::Text).with_typmod(TypeMod::Length(6));
  assert_eq!(text.fsp(), None);
  assert_eq!(TypeName::new(SqlType::Timestamp).fsp(), None);
}

#[test]
fn vector_dimension_reads_the_length_modifier() {
  let vector = TypeName::new(SqlType::Vector).with_typmod(TypeMod::Length(384));
  assert_eq!(vector.vector_dim(), Some(384));
  let untyped = TypeName::new(SqlType::Vector);
  assert_eq!(untyped.vector_dim(), None);
  let varchar = TypeName::new(SqlType::Varchar).with_typmod(TypeMod::Length(16));
  assert_eq!(varchar.vector_dim(), None);
}

#[test]
fn member_list_is_only_exposed_for_enum_and_set() {
  let set = TypeName::new(SqlType::Set64).with_typmod(TypeMod::MemberList(vec![
    "a".into(),
    "b".into(),
    "c".into(),
  ]));
  assert_eq!(
    set
      .member_li()
      .iter()
      .map(|member| member.as_str())
      .collect::<Vec<&str>>(),
    ["a", "b", "c"]
  );
  let plain = TypeName::new(SqlType::Text);
  assert!(plain.member_li().is_empty());
}
