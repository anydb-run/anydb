//! Error mappings backed by the shared connection-layer error.

use std::{error::Error as StdError, io};

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_net::Error;
use hio_buf::BufError;
use hio_trait::{ErrorKind, IoError};

fn roundtrip(err: BaseError) -> Result<BaseError, Box<dyn StdError>> {
  match Error::other(err) {
    Error::Other(payload) => {
      let boxed = payload
        .downcast::<BaseError>()
        .map_err(|_| -> Box<dyn StdError> { "base error payload mismatch".into() })?;
      Ok(*boxed)
    }
    other => Err(format!("expected opaque payload, got {other}").into()),
  }
}

#[test]
fn base_error_roundtrips_without_changing_category() -> Result<(), Box<dyn StdError>> {
  assert!(matches!(
    roundtrip(BaseError::Protocol("frame"))?,
    BaseError::Protocol("frame")
  ));
  assert!(matches!(
    roundtrip(BaseError::Canceled)?,
    BaseError::Canceled
  ));
  assert!(matches!(
    roundtrip(BaseError::Codec("overlay"))?,
    BaseError::Codec("overlay")
  ));
  assert!(matches!(
    roundtrip(BaseError::Timeout(TimeoutKind::Statement))?,
    BaseError::Timeout(TimeoutKind::Statement)
  ));
  Ok(())
}

#[test]
fn io_and_buffer_errors_preserve_kind_and_display() {
  let io_err = Error::from(IoError::new(ErrorKind::BrokenPipe));
  assert!(matches!(
    &io_err,
    Error::Io(err) if err.kind() == ErrorKind::BrokenPipe
  ));
  assert_eq!(io_err.to_string(), "broken pipe");
  assert_eq!(io::Error::from(io_err).kind(), io::ErrorKind::BrokenPipe);

  let std_err = Error::from(io::Error::new(io::ErrorKind::TimedOut, "deadline"));
  assert!(matches!(
    &std_err,
    Error::Io(err) if err.kind() == ErrorKind::TimedOut
  ));
  assert_eq!(io::Error::from(std_err).kind(), io::ErrorKind::TimedOut);

  let buf_err = Error::from(BufError::CapOverflow { cap: 4 });
  assert!(matches!(buf_err, Error::Buf(_)));
  assert_eq!(buf_err.to_string(), "buffer capacity overflow: 4");
  assert_eq!(io::Error::from(buf_err).kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn framing_and_state_errors_keep_display_and_io_kind() {
  let cases = [
    (
      Error::State("bad state"),
      "bad state",
      io::ErrorKind::InvalidData,
    ),
    (
      Error::FrameLength { len: 2, min: 4 },
      "frame length 2 is smaller than minimum 4",
      io::ErrorKind::InvalidData,
    ),
    (
      Error::FrameTooLarge { len: 9, limit: 8 },
      "frame length 9 exceeds limit 8",
      io::ErrorKind::InvalidData,
    ),
    (
      Error::UnexpectedEof,
      "unexpected end of stream",
      io::ErrorKind::InvalidData,
    ),
    (
      Error::IdleTimeout,
      "connection read timed out",
      io::ErrorKind::TimedOut,
    ),
    (
      Error::Cancelled,
      "connection operation cancelled",
      io::ErrorKind::InvalidData,
    ),
    (
      Error::IdleWouldBlock,
      "idle connection cannot dehydrate without blocking",
      io::ErrorKind::WouldBlock,
    ),
    (
      Error::NotTcp,
      "operation requires a TCP stream or listener",
      io::ErrorKind::InvalidInput,
    ),
  ];
  for (err, expected, expected_kind) in cases {
    assert_eq!(err.to_string(), expected);
    assert_eq!(io::Error::from(err).kind(), expected_kind);
  }
}
