//! Per-organization WFQ groups for foreground gRPC work.

use core::{cell::Cell, num::NonZeroU32};
use std::error::Error as StdError;

use anydb_base::{
  OrgId, Result as BaseResult,
  cpu::{CpuClock, CpuMeter, ORG_WEIGHT_DEFAULT, current_org, org_sched_group, org_set_weight},
};
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP, SchedClass};
use hio::{MockRuntime, rt::tuning::group_share};

struct ZeroClock;

impl CpuClock for ZeroClock {
  fn thread_ns() -> BaseResult<u64> {
    Ok(0)
  }
}

#[test]
fn r7a7_orgs_get_distinct_equal_groups_and_background_stays_separate()
-> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let org_a = OrgId::new(7_701);
    let org_b = OrgId::new(7_702);
    let group_a = org_sched_group(org_a).ok_or("missing group a")?;
    let group_b = org_sched_group(org_b).ok_or("missing group b")?;
    assert_ne!(group_a, group_b);
    assert_ne!(group_a, OLTP_GROUP);
    assert_ne!(group_a, BACKGROUND_GROUP);
    assert_eq!(group_share(group_a), ORG_WEIGHT_DEFAULT.get());
    assert_eq!(group_share(group_b), ORG_WEIGHT_DEFAULT.get());

    let weight = NonZeroU32::new(2_500).unwrap();
    org_set_weight(org_b, weight);
    assert_eq!(group_share(group_b), weight.get());

    let seen_org = Cell::new(None);
    let seen_group = Cell::new(None);
    let mut meter = CpuMeter::with_clock::<ZeroClock>(None).with_org(org_a);
    meter
      .track(async {
        seen_org.set(current_org());
        seen_group.set(Some(SchedClass::Oltp.group().as_u8()));
      })
      .await
      .map_err(|_| "meter failed")?;
    assert_eq!(seen_org.get(), Some(org_a));
    assert_eq!(seen_group.get(), Some(group_a.as_u8()));

    assert_eq!(SchedClass::Background.group(), BACKGROUND_GROUP);
    assert_eq!(SchedClass::Oltp.group(), OLTP_GROUP);
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
