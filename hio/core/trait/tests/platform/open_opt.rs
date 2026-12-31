//! `OpenOpt` validation matches the standard library open rules.
//!
//! Every backend calls [`OpenOpt::validate`] before translating the options, so
//! these cases fix the shared contract once instead of per driver.

use hio_trait::{ErrorKind, OpenOpt};

/// Whether `opt` is rejected as invalid input.
fn rejected(opt: OpenOpt) -> bool {
  opt
    .validate()
    .is_err_and(|err| err.kind() == ErrorKind::InvalidInput)
}

#[test]
fn rejects_accessless_open() {
  assert!(rejected(OpenOpt::new()));
}

#[test]
fn rejects_creation_without_write_or_append() {
  assert!(rejected(OpenOpt::new().with_read(true).with_create(true)));
  assert!(rejected(
    OpenOpt::new().with_read(true).with_create_new(true)
  ));
  assert!(rejected(OpenOpt::new().with_read(true).with_truncate(true)));
}

#[test]
fn rejects_append_with_truncate() {
  assert!(rejected(
    OpenOpt::new().with_append(true).with_truncate(true)
  ));
  assert!(rejected(
    OpenOpt::new()
      .with_append(true)
      .with_truncate(true)
      .with_create_new(true)
  ));
}

#[test]
fn accepts_valid_combinations() {
  for opt in [
    OpenOpt::new().with_read(true),
    OpenOpt::new().with_write(true),
    OpenOpt::new().with_append(true),
    OpenOpt::new().with_read(true).with_write(true),
    OpenOpt::new().with_write(true).with_create(true),
    OpenOpt::new().with_append(true).with_create(true),
    OpenOpt::new().with_read(true).with_append(true),
  ] {
    assert_eq!(opt.validate(), Ok(()), "combination should be accepted");
  }
}
