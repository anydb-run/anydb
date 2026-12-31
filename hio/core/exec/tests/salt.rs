use hio_exec::salt::{instance_salt, splitmix64};

#[test]
fn splitmix64_matches_frozen_vectors() {
  assert_eq!(splitmix64(0), 0xe220_a839_7b1d_cdaf);
  assert_eq!(splitmix64(1), 0x910a_2dec_8902_5cc1);
  assert_eq!(splitmix64(42), 0xbdd7_3226_2feb_6e95);
}

#[test]
fn instance_salt_is_non_zero_and_seq_sensitive() {
  let first = instance_salt(1);
  let second = instance_salt(2);
  assert_ne!(first, 0);
  assert_ne!(second, 0);
  assert_ne!(first, second);
}
