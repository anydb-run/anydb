//! Compatibility checks of the result metadata format.

use hio_bench::{PollTag, PresetTag, ProfileMeta, RowMeta};

#[test]
fn legacy_row_meta_without_profile_deserializes() {
  let json = r#"{"version":"hio 0.1","feature":"default","thread":1,"reactor":"epoll","direct":false,"simd":false,"skip_reason":""}"#;
  let meta: RowMeta = sonic_rs::from_str(json).expect("legacy row meta");
  assert_eq!(meta.profile, None);
  assert_eq!(meta.version, "hio 0.1");
  assert_eq!(meta.reactor, "epoll");
}

#[test]
fn partial_profile_falls_back_to_zero_values() {
  let json = r#"{"preset":"latency","page_byte":16384,"poll_mode":"busy_poll"}"#;
  let profile: ProfileMeta = sonic_rs::from_str(json).expect("partial profile");
  assert_eq!(profile.preset, PresetTag::Latency);
  assert_eq!(profile.page_byte, 16384);
  assert_eq!(profile.poll_mode, PollTag::BusyPoll);
  assert_eq!(profile.sq_cap, 0);
  assert!(!profile.napi);
}
