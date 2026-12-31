//! End-to-end previous-row delivery from storage through the publisher frames.

use core::time::Duration;

use anydb_base::{OrgId, tso_physical_ms};
use anydb_catalog::{ReplicaIdentity, TableExtList};
use anydb_pg_repl::{LsnTsoCodec, Origin};
use hio::{Either, select};
use hio_exec::sleep;

use super::*;
use crate::support;

fn tuple_text(tuple: &TupleData<'_>) -> Vec<String> {
  tuple
    .col_li
    .iter()
    .map(|cell| match cell {
      TupleValue::Text(raw) => String::from_utf8_lossy(raw).into_owned(),
      TupleValue::Null => String::from("<null>"),
      TupleValue::Toast => String::from("<toast>"),
      TupleValue::Binary(_) => String::from("<binary>"),
    })
    .collect()
}

#[test]
fn storage_changes_reach_pgoutput_with_previous_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "old_value_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let pub_name = "old_value_pub";
    let table = "old_value_t";

    run_sql(
      &mut session,
      &format!("CREATE TABLE {table} (id int8 PRIMARY KEY, v int8)"),
    )
    .await?;
    run_sql(
      &mut session,
      &format!("CREATE PUBLICATION {pub_name} FOR TABLE {table}"),
    )
    .await?;

    let mut meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, table)
      .ok_or("missing table metadata")?
      .meta
      .clone();
    meta.replica_identity = ReplicaIdentity::Full;
    engine
      .probe()
      .kv
      .put_table_with_ext(
        &meta,
        engine.db_epoch(org_id, db_id),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;

    let slot_name = "old_value_slot";
    let backend = engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, db_id.get());
    let init_ts = backend.current_tso().await?;
    let cfg =
      ReplConfig::try_new(org_id, db_id, "old_value_db").expect("ReplConfig::try_new must succeed");
    let mut slot = SlotState::try_new(slot_name, "pgoutput", LsnTsoCodec::end_lsn(init_ts))?;
    slot.acquire(cfg.owner_id, tso_physical_ms(init_ts), cfg.lease_ttl_ms)?;
    let slot_key = slot_key(org.tenant_id, db_id.get(), slot_name);
    backend.put(&slot_key, &slot.encode()?).await?;

    run_sql(
      &mut session,
      &format!("INSERT INTO {table} (id, v) VALUES (1, 10)"),
    )
    .await?;
    run_sql(
      &mut session,
      &format!("UPDATE {table} SET v = 20 WHERE id = 1"),
    )
    .await?;
    run_sql(&mut session, &format!("DELETE FROM {table} WHERE id = 1")).await?;

    let mut backend = engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, db_id.get());
    backend
      .set_publication_name_li(&[String::from(pub_name)])
      .await?;
    let raw = backend.get(&slot_key).await?.ok_or("missing slot")?;
    let slot = SlotState::decode(&raw)?;
    let setup = StreamSetup {
      version: PgOutputVersion::V4,
      origin: Origin::None,
      publication_oid_li: None,
      binary: false,
      streaming: StreamingMode::Off,
      two_phase: false,
      logical_message: false,
      start_lsn: 0,
    };
    let mut stream = PgReplStream::try_new(backend, cfg, slot, setup)?;
    let abort = AbortSource::new().token();
    let mut inserted = Vec::new();
    let mut updated = Vec::new();
    let mut deleted = Vec::new();
    let mut commit_cnt = 0_usize;
    for _ in 0..256 {
      match select(sleep(Duration::from_millis(100)), stream.next_frame(&abort)).await {
        Either::Left(()) => break,
        Either::Right(res) => {
          let Some(frame) = res.map_err(|d| format!("{} ({})", d.message, d.sqlstate))? else {
            break;
          };
          let ReplFrame::CopyData(raw) = frame else {
            continue;
          };
          let ReplMsg::XLogData { data, .. } = ReplMsg::parse(raw)? else {
            continue;
          };
          let parsed = PgOutputMsg::parse(PgOutputVersion::V4, data)?;
          match &parsed {
            PgOutputMsg::Insert { tuple, .. } => inserted.push(tuple_text(tuple)),
            PgOutputMsg::Update { old, tuple, .. } => {
              let Some(OldTuple::Full(old_tuple)) = old else {
                panic!("full identity update must carry the old row");
              };
              updated.push((tuple_text(old_tuple), tuple_text(tuple)));
            }
            PgOutputMsg::Delete { old, .. } => {
              let OldTuple::Full(old_tuple) = old else {
                panic!("full identity delete must carry the old row");
              };
              deleted.push(tuple_text(old_tuple));
            }
            PgOutputMsg::Commit { .. } => {
              commit_cnt += 1;
              if commit_cnt >= 3 {
                break;
              }
            }
            _ => {}
          }
        }
      }
    }
    assert_eq!(inserted, vec![vec![String::from("1"), String::from("10")]]);
    assert_eq!(
      updated,
      vec![(
        vec![String::from("1"), String::from("10")],
        vec![String::from("1"), String::from("20")]
      )]
    );
    assert_eq!(deleted, vec![vec![String::from("1"), String::from("20")]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
