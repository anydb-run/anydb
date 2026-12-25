//! Non-zero user org identifiers and the system/org scope boundary.

use core::{mem::size_of, num::NonZeroU64};

use anydb_base::{Error, OrgId, OrgScope, UserOrgId};

#[test]
fn user_org_rejects_zero_and_preserves_niche() {
  assert_eq!(UserOrgId::new(0), None);
  let id = UserOrgId::new(7).expect("non-zero");
  assert_eq!(id.get(), 7);
  assert_eq!(size_of::<Option<UserOrgId>>(), 8);
  let raw = NonZeroU64::new(9).expect("non-zero");
  assert_eq!(UserOrgId::from_nonzero(raw).get(), 9);
  assert_eq!(u64::from(id), 7);
  assert_eq!(OrgId::from(id).get(), 7);
  assert!(matches!(UserOrgId::try_from(0_u64), Err(Error::Scope(_))));
  assert_eq!(
    UserOrgId::try_from(OrgId::new(11)).expect("non-zero").get(),
    11
  );
}

#[test]
fn scope_maps_zero_to_system_and_keeps_wire_ids() {
  let system = OrgScope::from_raw(0).expect("system");
  assert!(system.is_system());
  assert!(!system.is_org());
  assert_eq!(system.org_id(), OrgId::new(0));
  assert_eq!(system.user(), None);

  let org = OrgScope::from_raw(42).expect("org");
  assert!(org.is_org());
  assert!(!org.is_system());
  assert_eq!(org.org_id(), OrgId::new(42));
  assert_eq!(org.user().expect("user").get(), 42);

  assert!(matches!(OrgScope::org(0), Err(Error::Scope(_))));
  assert_eq!(OrgScope::org(5).expect("org").org_id(), OrgId::new(5));
  assert!(matches!(
    OrgScope::try_from(OrgId::new(0)),
    Err(Error::Scope(_))
  ));
  assert_eq!(
    OrgScope::try_from(OrgId::new(8)).expect("org"),
    OrgScope::of(UserOrgId::new(8).expect("non-zero"))
  );
}
