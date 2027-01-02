//! Unit tests for `anydb_spi_kv::deadline` over pure `hio_trait::Clock`.

use anydb_spi_kv::{
  KvErr, check_deadline_ms, deadline_ms_to_ns, try_check_deadline_ms, try_deadline_ms_to_ns,
};
use anydb_spi_type::DeadlineMs;
use hio_trait::MockClock;

#[test]
fn deadline_helpers_validate_against_clock_trait() {
  let clock = MockClock::new(25_000_000);
  assert_eq!(check_deadline_ms(None, &clock), Ok(()));
  assert_eq!(deadline_ms_to_ns(None, &clock), Ok(None));

  assert_eq!(
    check_deadline_ms(Some(DeadlineMs::new(0)), &clock),
    Err(KvErr::LockTimeout)
  );
  assert_eq!(
    check_deadline_ms(Some(DeadlineMs::new(25)), &clock),
    Err(KvErr::LockTimeout)
  );
  assert_eq!(check_deadline_ms(Some(DeadlineMs::new(26)), &clock), Ok(()));

  assert_eq!(
    deadline_ms_to_ns(Some(DeadlineMs::new(25)), &clock),
    Err(KvErr::LockTimeout)
  );
  assert_eq!(
    deadline_ms_to_ns(Some(DeadlineMs::new(26)), &clock),
    Ok(Some(26_000_000))
  );

  assert_eq!(try_check_deadline_ms(None, || Err::<u64, ()>(())), Ok(()));
  assert_eq!(try_deadline_ms_to_ns(None, || Err::<u64, ()>(())), Ok(None));
  assert!(matches!(
    try_check_deadline_ms(Some(DeadlineMs::new(1)), || Err::<u64, ()>(())),
    Err(KvErr::Internal(_))
  ));
  assert!(matches!(
    try_deadline_ms_to_ns(Some(DeadlineMs::new(1)), || Err::<u64, ()>(())),
    Err(KvErr::Internal(_))
  ));
  assert_eq!(
    try_check_deadline_ms(Some(DeadlineMs::new(26)), || Ok::<u64, ()>(25_000_000)),
    Ok(())
  );
  assert_eq!(
    try_deadline_ms_to_ns(Some(DeadlineMs::new(26)), || Ok::<u64, ()>(25_000_000)),
    Ok(Some(26_000_000))
  );
}
