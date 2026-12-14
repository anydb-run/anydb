//! Non-zero user tenant identifiers and the system/tenant scope boundary.

use core::{mem::size_of, num::NonZeroU64};

use anydb_base::{TenantId, TenantScope, UserTenantId};

#[test]
fn user_tenant_rejects_zero_and_preserves_niche() {
  assert_eq!(UserTenantId::new(0), None);
  let id = UserTenantId::new(7).expect("non-zero");
  assert_eq!(id.get(), 7);
  assert_eq!(size_of::<Option<UserTenantId>>(), 8);
  let raw = NonZeroU64::new(9).expect("non-zero");
  assert_eq!(UserTenantId::from_nonzero(raw).get(), 9);
  assert_eq!(u64::from(id), 7);
  assert_eq!(TenantId::from(id).get(), 7);
  assert!(UserTenantId::try_from(0_u64).is_err());
  assert_eq!(
    UserTenantId::try_from(TenantId::new(11))
      .expect("non-zero")
      .get(),
    11
  );
}

#[test]
fn scope_maps_zero_to_system_and_keeps_wire_ids() {
  let system = TenantScope::from_raw(0).expect("system");
  assert!(system.is_system());
  assert!(!system.is_tenant());
  assert_eq!(system.tenant_id(), TenantId::new(0));
  assert_eq!(system.user(), None);

  let tenant = TenantScope::from_raw(42).expect("tenant");
  assert!(tenant.is_tenant());
  assert!(!tenant.is_system());
  assert_eq!(tenant.tenant_id(), TenantId::new(42));
  assert_eq!(tenant.user().expect("user").get(), 42);

  assert!(TenantScope::tenant(0).is_err());
  assert_eq!(
    TenantScope::tenant(5).expect("tenant").tenant_id(),
    TenantId::new(5)
  );
  assert!(TenantScope::try_from(TenantId::new(0)).is_err());
  assert_eq!(
    TenantScope::try_from(TenantId::new(8)).expect("tenant"),
    TenantScope::of(UserTenantId::new(8).expect("non-zero"))
  );
}
