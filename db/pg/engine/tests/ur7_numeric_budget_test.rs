//! Bind quotas apply to planned queries and OID-only utility statements.

use std::{error::Error, rc::Rc};

use anydb_base::{Oid, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, FormatCode, MAX_FRAME_LEN, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

fn large_array(count: usize) -> Vec<u8> {
  let mut raw = Vec::new();
  for word in [1_i32, 0, 1700, count as i32, 1] {
    raw.extend_from_slice(&word.to_be_bytes());
  }
  for _ in 0..count {
    raw.extend_from_slice(&10_i32.to_be_bytes());
    raw.extend_from_slice(&[0, 1, 127, 255, 0, 0, 0, 0, 3, 232]);
  }
  raw
}

#[test]
fn ur7_14_portal_rejects_cumulative_numeric_expansion() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("ur7_org", "ur7_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(|err| format!("test role lookup: {err}"))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let timeout = TimeoutBudget::empty();
    let count = MAX_FRAME_LEN / 131072;
    for (sql, first_oid, first, second, excess) in [
      (
        "SELECT $1 IS NULL, $2 IS NULL",
        1700,
        vec![0, 1, 0, 0, 0, 0, 0, 0, 0, 1],
        count,
        1,
      ),
      (
        "SHOW server_version",
        1231,
        large_array(count / 2),
        count / 2 + 1,
        131072,
      ),
    ] {
      let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth.identity.clone());
      s.parse(
        "s",
        sql,
        &[Oid::new(first_oid), Oid::new(1231)],
        timeout,
        &token,
      )
      .await
      .map_err(|diag| format!("parse {sql}: {}", diag.message))?;
      let second = large_array(second);
      s.bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &[FormatCode::Binary],
        param_val_li: &[Some(&first), Some(&second)],
        result_format_li: &[],
      })
      .await
      .map_err(|diag| format!("bind {sql}: {}", diag.message))?;
      let Err(diag) = s.execute_portal("p", 0, timeout, &token).await else {
        return Err(format!("unexpected success for {sql}").into());
      };
      assert_eq!(diag.sqlstate, "54000", "{sql}: {}", diag.message);
      assert!(
        diag.message.contains(&format!(
          "numeric array bytes length {}",
          MAX_FRAME_LEN + excess
        )),
        "{sql}: {}",
        diag.message
      );
    }
    Ok(())
  }))
}
