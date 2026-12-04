//! Compiles the generated fixture against the real `anydb_fory` crate and
//! round-trips every supported shape.

use anydb_fdl::ForyDeclKind;
mod model {
  include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixture/model.rs.in"
  ));
}

use std::collections::BTreeMap;

use jiff::Timestamp;
use model::{Address, FdlBytes, Shape, Status, User};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}
use anydb_fory::{DecodeContext, EncodeContext, ForyDecode, ForyEncode, ForyTypeDef};
use uuid::Uuid;

fn address(street: &str, city: Option<&str>) -> Address {
  Address {
    street: street.to_owned(),
    city: city.map(str::to_owned),
  }
}

fn phone(number: &str, kind: Status) -> model::user::Phone {
  model::user::Phone {
    number: number.to_owned(),
    kind,
  }
}

fn sample_user(manager: Option<Box<User>>) -> User {
  let mut address_by_name = BTreeMap::new();
  address_by_name.insert("home".to_owned(), address("Home", Some("Berlin")));
  address_by_name.insert("work".to_owned(), address("Work", None));
  User {
    id: 7,
    name: "Alice".to_owned(),
    email: None,
    status: Status::Done,
    address: address("Main", Some("Paris")),
    primary_address: Box::new(address("Primary", None)),
    address_li: vec![address("A", None), address("B", Some("Rome"))],
    alias_li: vec![Some("al".to_owned()), None],
    address_by_name,
    manager,
    tag: vec!["one".to_owned(), "two".to_owned()],
    blob: FdlBytes(vec![0, 1, 2, 255]),
    uid: Uuid::from_u128(0x1234_5678_9abc_def0),
    created_at: Timestamp::from_second(1_700_000_000).expect("valid timestamp"),
    phone: phone("111", Status::Active),
    phone_li: vec![phone("222", Status::Pending), phone("333", Status::Done)],
    score: 1.5,
    big: u128::MAX,
    small: i128::MIN,
  }
}

fn roundtrip<T>(value: &T) -> T
where
  T: ForyEncode + ForyTypeDef,
  for<'a> T: ForyDecode<'a>,
{
  let mut buf = Vec::new();
  EncodeContext::new(&mut buf)
    .write_root(value)
    .expect("root encodes");
  DecodeContext::new(&buf)
    .read_root::<T>()
    .expect("root decodes")
}

#[test]
fn user_round_trips_every_field() {
  let user = sample_user(None);
  let back = roundtrip(&user);

  assert_eq!(back.id, 7);
  assert_eq!(back.name, "Alice");
  assert_eq!(back.email, None);
  assert!(matches!(back.status, Status::Done));
  assert_eq!(back.address.street, "Main");
  assert_eq!(back.address.city.as_deref(), Some("Paris"));
  assert_eq!(back.primary_address.street, "Primary");
  assert_eq!(back.address_li.len(), 2);
  assert_eq!(back.address_li[1].street, "B");
  assert_eq!(back.address_li[1].city.as_deref(), Some("Rome"));
  assert_eq!(back.alias_li.len(), 2);
  assert_eq!(back.alias_li[0].as_deref(), Some("al"));
  assert_eq!(back.alias_li[1], None);
  assert_eq!(back.address_by_name.len(), 2);
  assert_eq!(
    back
      .address_by_name
      .get("home")
      .map(|item| item.street.as_str()),
    Some("Home")
  );
  assert!(back.manager.is_none());
  assert_eq!(back.tag, ["one", "two"]);
  assert_eq!(back.blob.0, [0, 1, 2, 255]);
  assert_eq!(back.uid, Uuid::from_u128(0x1234_5678_9abc_def0));
  assert_eq!(back.created_at, user.created_at);
  assert_eq!(back.phone.number, "111");
  assert!(matches!(back.phone.kind, Status::Active));
  assert_eq!(back.phone_li.len(), 2);
  assert_eq!(back.phone_li[0].number, "222");
  assert_eq!(back.score, 1.5);
  assert_eq!(back.big, u128::MAX);
  assert_eq!(back.small, i128::MIN);
}

#[test]
fn optional_ref_user_round_trips() {
  let inner = sample_user(None);
  let outer = sample_user(Some(Box::new(inner)));
  let back = roundtrip(&outer);
  let manager = back.manager.expect("manager is present");
  assert_eq!(manager.id, 7);
  assert!(manager.manager.is_none());
}

#[test]
fn union_variants_round_trip() {
  let value = Shape::Address(address("Union", None));
  match roundtrip(&value) {
    Shape::Address(item) => assert_eq!(item.street, "Union"),
    _ => panic!("union case changed"),
  }

  let value = Shape::Status(Status::Done);
  match roundtrip(&value) {
    Shape::Status(item) => assert!(matches!(item, Status::Done)),
    _ => panic!("union case changed"),
  }

  let value = Shape::Label("label".to_owned());
  match roundtrip(&value) {
    Shape::Label(item) => assert_eq!(item, "label"),
    _ => panic!("union case changed"),
  }

  let value = Shape::Maybe(None);
  match roundtrip(&value) {
    Shape::Maybe(item) => assert!(item.is_none()),
    _ => panic!("union case changed"),
  }

  let value = Shape::Maybe(Some(address("Maybe", Some("Oslo"))));
  match roundtrip(&value) {
    Shape::Maybe(item) => assert_eq!(item.expect("present").city.as_deref(), Some("Oslo")),
    _ => panic!("union case changed"),
  }
}

#[test]
fn schema_meta_exposes_tag_ids() {
  let meta = User::FORY_SCHEMA_META;
  assert_eq!(meta.type_id, 200);
  assert_eq!(meta.kind, ForyDeclKind::Message);
  let field = meta.field_by_tag(10).expect("manager field");
  assert_eq!(field.name, "manager");
  assert!(field.optional);
  assert_eq!(field.col_id().get(), 10);
  assert_eq!(meta.field_by_tag(3).map(|item| item.name), Some("email"));
  assert!(meta.field_by_tag(999).is_none());

  assert_eq!(Address::FORY_SCHEMA_META.type_id, 101);
  assert_eq!(Status::FORY_SCHEMA_META.type_id, 100);
  assert_eq!(Shape::FORY_SCHEMA_META.type_id, 102);
  assert_eq!(model::user::Phone::FORY_SCHEMA_META.type_id, 201);
}
