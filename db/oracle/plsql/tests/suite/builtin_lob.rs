//! `DBMS_LOB` character and byte locator operations.

use anydb_oracle_plsql::{
  Error,
  builtin::{
    DbmsLob, LobKind, MAX_CHUNK_BYTES, MemoryLobStore, ORA_INVALID_ARGUMENT, ORA_INVALID_LOB,
    OwnedPart,
  },
};

fn clob() -> (DbmsLob<MemoryLobStore>, i64) {
  let mut lob = DbmsLob::new(MemoryLobStore::new());
  let id = lob.create_temporary(LobKind::Clob).expect("create clob");
  (lob, id)
}

fn blob() -> (DbmsLob<MemoryLobStore>, i64) {
  let mut lob = DbmsLob::new(MemoryLobStore::new());
  let id = lob.create_temporary(LobKind::Blob).expect("create blob");
  (lob, id)
}

fn text_part(part: OwnedPart) -> String {
  match part {
    OwnedPart::Text(value) => value,
    OwnedPart::Raw(value) => panic!("expected text, got {value:?}"),
  }
}

fn raw_part(part: OwnedPart) -> Vec<u8> {
  match part {
    OwnedPart::Raw(value) => value,
    OwnedPart::Text(value) => panic!("expected raw, got {value:?}"),
  }
}

#[test]
fn clob_counts_utf8_characters() {
  let (mut lob, id) = clob();
  let id = u64::try_from(id).expect("locator");
  lob
    .write_append(id, 6, &OwnedPart::Text(String::from("héllo")))
    .expect("append");
  assert_eq!(lob.get_length(id).expect("length"), 5);
  assert_eq!(
    text_part(lob.substr(id, 2, 2).expect("substr")),
    String::from("él")
  );
  assert_eq!(
    lob
      .instr(id, &OwnedPart::Text(String::from("ll")), 1, 1)
      .expect("instr"),
    3
  );
}

#[test]
fn clob_write_read_erase_and_trim() {
  let (mut lob, id) = clob();
  let id = u64::try_from(id).expect("locator");
  lob
    .write_append(id, 5, &OwnedPart::Text(String::from("hello")))
    .expect("append");
  lob
    .write(id, 2, 2, &OwnedPart::Text(String::from("XX")))
    .expect("write");
  assert_eq!(
    text_part(lob.read(id, 2, 1).expect("read")),
    String::from("hX")
  );
  lob.erase(id, 2, 1).expect("erase");
  assert_eq!(
    text_part(lob.substr(id, 5, 1).expect("substr")),
    String::from("  Xlo")
  );
  lob.trim(id, 3).expect("trim");
  assert_eq!(lob.get_length(id).expect("length"), 3);
}

#[test]
fn clob_append_and_compare() {
  let mut lob = DbmsLob::new(MemoryLobStore::new());
  let dest = u64::try_from(lob.create_temporary(LobKind::Clob).expect("dest")).expect("id");
  let src = u64::try_from(lob.create_temporary(LobKind::Clob).expect("src")).expect("id");
  lob
    .write_append(dest, 3, &OwnedPart::Text(String::from("abc")))
    .expect("dest");
  lob
    .write_append(src, 2, &OwnedPart::Text(String::from("de")))
    .expect("src");
  lob.append(dest, src).expect("append");
  assert_eq!(lob.get_length(dest).expect("length"), 5);
  assert_eq!(lob.compare(dest, src, 2, 4, 1).expect("compare"), 0);
  assert_eq!(lob.compare(src, dest, 2, 1, 1).expect("compare"), 1);
  assert_eq!(
    lob
      .compare(dest, src, i64::MAX, 1, 1)
      .expect("full compare"),
    -1
  );
}

#[test]
fn temporary_lifecycle_is_enforced() {
  let (mut lob, id) = clob();
  let id = u64::try_from(id).expect("locator");
  assert!(lob.is_temporary(id).expect("temporary"));
  lob.free_temporary(id).expect("free");
  assert!(matches!(
    lob.get_length(id),
    Err(Error::Builtin {
      code: ORA_INVALID_LOB,
      ..
    })
  ));
  assert!(lob.is_temporary(id).is_err());
}

#[test]
fn blob_uses_byte_offsets() {
  let (mut lob, id) = blob();
  let id = u64::try_from(id).expect("locator");
  lob
    .write_append(id, 3, &OwnedPart::Raw(vec![1, 2, 3]))
    .expect("append");
  assert_eq!(lob.get_length(id).expect("length"), 3);
  assert_eq!(raw_part(lob.substr(id, 2, 2).expect("substr")), vec![2, 3]);
  lob
    .write(id, 1, 1, &OwnedPart::Raw(vec![9]))
    .expect("write");
  assert_eq!(raw_part(lob.read(id, 3, 1).expect("read")), vec![9, 2, 3]);
  assert_eq!(
    lob
      .instr(id, &OwnedPart::Raw(vec![2, 3]), 1, 1)
      .expect("instr"),
    2
  );
  assert_eq!(
    lob
      .instr(id, &OwnedPart::Raw(vec![2]), 2, 1)
      .expect("instr"),
    2
  );
}

#[test]
fn one_based_offsets_are_validated() {
  let (mut lob, id) = clob();
  let id = u64::try_from(id).expect("locator");
  lob
    .write_append(id, 1, &OwnedPart::Text(String::from("x")))
    .expect("append");
  assert!(matches!(
    lob.read(id, 1, 0),
    Err(Error::Builtin {
      code: ORA_INVALID_ARGUMENT,
      ..
    })
  ));
  assert!(matches!(
    lob.write(id, 1, 0, &OwnedPart::Text(String::from("y"))),
    Err(Error::Builtin {
      code: ORA_INVALID_ARGUMENT,
      ..
    })
  ));
}

#[test]
fn chunk_bounds_are_enforced() {
  let (mut lob, id) = clob();
  let id = u64::try_from(id).expect("locator");
  assert!(matches!(
    lob.substr(id, (MAX_CHUNK_BYTES + 1) as i64, 1),
    Err(Error::Builtin {
      code: ORA_INVALID_ARGUMENT,
      ..
    })
  ));
  assert!(matches!(
    lob.write_append(id, 1, &OwnedPart::Raw(vec![0; MAX_CHUNK_BYTES + 1])),
    Err(Error::Builtin {
      code: ORA_INVALID_ARGUMENT,
      ..
    })
  ));
}
