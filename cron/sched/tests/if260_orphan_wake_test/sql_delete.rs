//! SQL delete and same-id recreate lease evidence regression cases for IF260.

use super::*;

#[test]
fn if260_sql_delete_and_same_id_recreate_preserve_state_and_lease_evidence() {
  block_on(box_fut(async {
    let s0 = assert_sql_delete_last_job(true).await;
    assert_eq!(s0, (CronRunStatus::Succeeded, 104));
    let s1 = assert_sql_delete_last_job(false).await;
    assert_eq!(s1, (CronRunStatus::Failed, 105));
    let out = assert_sql_delete_recreate_with_later_fire().await;
    assert_eq!(
      out,
      [
        (200, CronRunStatus::Succeeded),
        (FIRE_SEC, CronRunStatus::Failed)
      ]
    );
    let r0 = assert_same_id_recreate_at_same_fire(false).await;
    assert_eq!(r0, (FIRE_SEC, CronRunStatus::Succeeded));
    let r1 = assert_same_id_recreate_at_same_fire(true).await;
    assert_eq!(r1, (FIRE_SEC, CronRunStatus::Succeeded));
  }));
}
