use anydb_base::Error as BaseError;
use anydb_mariadb_err::Error;

#[test]
fn division_by_zero_uses_the_native_mariadb_diagnostic() {
  let err = Error::native(&BaseError::DivisionByZero);
  match err {
    Error::Native {
      code,
      vendor_errno,
      message,
    } => {
      assert_eq!(code, "22012");
      assert_eq!(vendor_errno, 1365);
      assert_eq!(message, "Division by 0");
    }
    Error::Base(_) => panic!("expected a native MariaDB diagnostic"),
  }
}

#[test]
fn unmapped_engine_error_stays_transparent() {
  let err = Error::from(BaseError::Conflict);
  assert!(matches!(err, Error::Base(BaseError::Conflict)));
  assert_eq!(err.to_string(), "transaction conflict");
}
