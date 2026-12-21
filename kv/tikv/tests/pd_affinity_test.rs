//! PD API v2 affinity-group lifecycle over a scripted HTTP peer.

pub mod support;

use std::{error, time::{Duration, Instant}};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, PdClient};
use hio::Runtime;
use support::{HttpReply, finish_http, http::pd_with_http_capture};

type TestResult = Result<(), Box<dyn error::Error>>;

fn budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None)
}

fn request_line(head: &[u8]) -> String {
  let line = head.split(|&byte| byte == b'\n').next().unwrap_or_default();
  String::from_utf8_lossy(line)
    .trim_end_matches('\r')
    .to_owned()
}

#[test]
fn r32b03_affinity_group_create_update_delete_closes_lifecycle() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (pd, captured, request_cnt, stop, handles) =
      pd_with_http_capture(HttpReply::json(200, b"{}")).await?;
    let ranges = vec![(b"a".to_vec(), b"b".to_vec())];
    pd.create_affinity_group("anydb_db_1_2", &ranges, budget())
      .await?;
    assert_eq!(request_cnt.get(), 1);
    assert_eq!(
      request_line(captured.borrow().as_slice()),
      "POST /pd/api/v2/affinity-groups HTTP/1.1"
    );
    finish_http(stop, handles).await?;

    let (pd, captured, request_cnt, stop, handles) =
      pd_with_http_capture(HttpReply::json(200, b"{}")).await?;
    let ranges = vec![(b"b".to_vec(), b"c".to_vec())];
    pd.update_affinity_group_ranges("anydb_db_1_2", &ranges, budget())
      .await?;
    assert_eq!(request_cnt.get(), 1);
    assert_eq!(
      request_line(captured.borrow().as_slice()),
      "PATCH /pd/api/v2/affinity-groups HTTP/1.1"
    );
    finish_http(stop, handles).await?;

    let (pd, captured, request_cnt, stop, handles) =
      pd_with_http_capture(HttpReply::json(404, b"{}")).await?;
    pd.delete_affinity_group("anydb_db_1_2", true, budget()).await?;
    assert_eq!(request_cnt.get(), 1);
    assert_eq!(
      request_line(captured.borrow().as_slice()),
      "DELETE /pd/api/v2/affinity-groups/anydb_db_1_2?force=true HTTP/1.1"
    );
    finish_http(stop, handles).await?;

    assert_eq!(
      PdClient::database_affinity_group_id(1, 2),
      "anydb_db_1_2"
    );
    Ok(())
  })
}

#[test]
fn r36b10_delete_affinity_group_rejects_invalid_id_before_http() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (channel, stop, task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_channel(channel, 9, "http://127.0.0.1:1".to_owned());
    let too_long = "a".repeat(65);
    for group_id in [
      "",
      "anydb_db_\"1_2",
      "anydb/db",
      "a b",
      too_long.as_str(),
    ] {
      let error = pd
        .delete_affinity_group(group_id, true, budget())
        .await
        .expect_err("an invalid affinity group id must be rejected");
      assert!(
        matches!(error, KvError::RegionError(_)),
        "unexpected error for {group_id:?}: {error}"
      );
    }
    finish_http(stop, vec![task]).await?;
    Ok(())
  })
}
