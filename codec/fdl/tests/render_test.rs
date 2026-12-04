use anydb_fdl::{parse_checked, render_rust, to_rust};

const FIXTURE_FDL: &str = include_str!("fixture/model.fdl");
const FIXTURE_RS: &str = include_str!("fixture/model.rs.in");

#[test]
fn generated_fixture_is_up_to_date() {
  let rust = to_rust(FIXTURE_FDL).expect("fixture renders");
  assert_eq!(rust, FIXTURE_RS);
}

#[test]
fn first_line_is_the_fixed_marker() {
  let rust = to_rust("message M [id = 1] {\n  int32 x = 1;\n}\n").expect("schema renders");
  assert!(rust.starts_with("// DON'T EDIT , GEN BY anydb_fdl\n"));
}

#[test]
fn renders_direct_fory_trait_impls_without_derives() {
  let rust = to_rust(FIXTURE_FDL).expect("fixture renders");
  assert!(!rust.contains("#[derive("));
  assert!(!rust.contains("ForyStruct"));
  assert!(!rust.contains("syn::"));
  assert!(!rust.contains("quote::"));
  assert!(rust.contains("impl ForyEncode for User {"));
  assert!(rust.contains("impl<'a> ForyDecode<'a> for User {"));
  assert!(rust.contains("impl ForyTypeDef for User {"));
  assert!(rust.contains("pub const FORY_SCHEMA_META: ForySchemaMeta"));
  assert!(rust.contains("pub manager: Option<Box<User>>,"));
  assert!(rust.contains("pub address_li: Vec<Address>,"));
  assert!(rust.contains("pub alias_li: Vec<Option<String>>,"));
  assert!(rust.contains("pub address_by_name: BTreeMap<String, Address>,"));
  assert!(rust.contains("pub phone_li: Vec<user::Phone>,"));
  assert!(rust.contains("pub enum Shape {"));
  assert!(rust.contains("Maybe(Option<Address>),"));
  assert!(rust.contains("pub enum Status {"));
}

#[test]
fn renders_nested_modules_and_auto_type_ids() {
  let src = r#"
message Root {
  message Inner {
    int32 value = 1;
  }
  Inner inner = 1;
}
"#;
  let file = parse_checked(src).expect("schema parses");
  let rust = render_rust(&file);
  assert!(rust.contains("pub mod root {"));
  assert!(rust.contains("pub struct Inner {"));
  assert!(rust.contains("pub inner: root::Inner,"));
  assert!(rust.contains("type_id: 4294967295u32"));
}

#[test]
fn renders_all_scalar_mappings() {
  let src = r#"
message M [id = 7] {
  bool a = 1;
  int8 b = 2;
  uint8 c = 3;
  int16 d = 4;
  uint16 e = 5;
  int32 f = 6;
  uint32 g = 7;
  int64 h = 8;
  uint64 i = 9;
  int128 j = 10;
  uint128 k = 11;
  float32 l = 12;
  float64 m = 13;
  string n = 14;
  bytes o = 15;
  uuid p = 16;
  timestamp q = 17;
  numeric r = 18;
  json s = 19;
  jsonb t = 20;
}
"#;
  let rust = to_rust(src).expect("schema renders");
  assert!(rust.contains("pub a: bool,"));
  assert!(rust.contains("pub b: i8,"));
  assert!(rust.contains("pub c: u8,"));
  assert!(rust.contains("pub j: i128,"));
  assert!(rust.contains("pub k: u128,"));
  assert!(rust.contains("pub n: String,"));
  assert!(rust.contains("pub o: FdlBytes,"));
  assert!(rust.contains("pub p: Uuid,"));
  assert!(rust.contains("pub q: Timestamp,"));
  assert!(rust.contains("pub r: PgNumeric,"));
  assert!(rust.contains("pub s: Value,"));
  assert!(rust.contains("pub struct FdlBytes(pub Vec<u8>);"));
}
