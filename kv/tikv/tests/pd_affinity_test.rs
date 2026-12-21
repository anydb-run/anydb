//! PD API v2 affinity-group lifecycle over a scripted HTTP peer.

pub mod support;

use std::{error, time::{Duration, Instant}};

use anydb_base::TimeoutBudget;
use anydb_kv::PdClient;
use hio::Runtime;
use support::{HttpReply, finish_http, pd_with_http};

type TestResult = Result<(), Box<dyn error::Error>>;

fn budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None)
}

#[test]
fn r32b03_affinity_group_create_update_delete_closes_lifecycle() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (pd, request_cnt, stop, handles) = pd_with_http(HttpReply::json(200, b"{}")).await?;
    let ranges = vec![(b"a".to_vec(), b"b".to_vec())];
    pd.create_affinity_group("anydb_db_1_2", &ranges, budget())
      .await?;
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;

    let (pd, request_cnt, stop, handles) = pd_with_http(HttpReply::json(200, b"{}")).await?;
    let ranges = vec![(b"b".to_vec(), b"c".to_vec())];
    pd.update_affinity_group_ranges("anydb_db_1_2", &ranges, budget())
      .await?;
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;

    let (pd, request_cnt, stop, handles) = pd_with_http(HttpReply::json(404, b"{}")).await?;
    pd.delete_affinity_group("anydb_db_1_2", true, budget()).await?;
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;

    assert_eq!(
      PdClient::database_affinity_group_id(1, 2),
      "anydb_db_1_2"
    );
    Ok(())
  })
}
