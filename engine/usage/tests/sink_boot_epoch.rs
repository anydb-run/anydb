//! The default boot epoch propagates an entropy failure instead of zero.

use anydb_base::Error as BaseError;
use anydb_usage::{Error, boot_epoch_from};

#[test]
fn boot_epoch_propagates_the_entropy_failure() {
  let err = boot_epoch_from(|_| Err(BaseError::Protocol("entropy unavailable")))
    .expect_err("a failed entropy source must not yield an epoch");
  assert!(matches!(err, Error::Base(BaseError::Protocol(_))));
}

#[test]
fn boot_epoch_reads_the_eight_drawn_bytes() {
  let epoch = boot_epoch_from(|raw| {
    raw.copy_from_slice(&0x0102_0304_0506_0708_u64.to_le_bytes());
    Ok(())
  })
  .expect("drawn epoch");
  assert_eq!(epoch, 0x0102_0304_0506_0708);
}
