//! ExecContext inherits organization scheduling state during a metered poll.

use core::num::NonZeroU32;
use std::{error::Error as StdError, rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, OrgId, Result as BaseResult, TimeoutBudget,
  cpu::{CpuClock, CpuMeter, org_sched_group},
};
use anydb_exec::ExecContext;
use anydb_kv::TiKvClient;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

struct SteadyClock;

impl CpuClock for SteadyClock {
  fn thread_ns() -> BaseResult<u64> {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    Ok(START.get_or_init(Instant::now).elapsed().as_nanos() as u64)
  }
}

#[test]
fn r7a7_context_inherits_authenticated_org_and_group() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let org = OrgId::new(7_741);
    let mut meter =
      CpuMeter::with_clock::<SteadyClock>(Some(NonZeroU32::new(30).unwrap())).with_org(org);
    let observed = Rc::new(core::cell::Cell::new(None));
    let slot = Rc::clone(&observed);
    meter
      .track(async move {
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, TiKvClient>::new_in(TimeoutBudget::empty());
        slot.set(Some((ctx.org_id, ctx.group)));
        ctx.checkpoint().await.map_err(|_| "checkpoint failed")?;
        Ok::<(), Box<dyn StdError>>(())
      })
      .await
      .map_err(|_| "meter failed")??;
    let (org_id, group) = observed.get().ok_or("missing context observation")?;
    assert_eq!(org_id, org);
    assert_eq!(group, org_sched_group(org).ok_or("missing org group")?);

    let mut explicit =
      ExecContext::<PgDialect, NoSysView, TiKvClient>::new_in(TimeoutBudget::empty());
    let other = OrgId::new(7_742);
    explicit = explicit.with_identity(other, DatabaseId::new(9));
    assert_eq!(explicit.org_id, other);
    assert_eq!(
      explicit.group,
      org_sched_group(other).ok_or("missing other group")?
    );
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
