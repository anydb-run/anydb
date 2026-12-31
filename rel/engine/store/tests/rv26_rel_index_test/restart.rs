//! Restarted lookup, paged non-unique scans and large overlay merge tests.

use std::time::{Duration, Instant};

use anydb_mock_rel::conformance;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::{IndexRange, PutMode, RelErr, RelIndex, RelTxn, ShardKey};
use anydb_spi_type::{Datum, TenantId};
use anydb_store::KvRelEngine;
use hio::MockRuntime;

use super::{
  DB_ID, IDX_EMAIL, IDX_SHARD_TAG, IDX_TAG, RowPut, SCHEMA_ID, TBL_ID, TelemetryKv, TestResult,
  db_meta, encode_text_key, handle_i64, put_row, table_meta,
};

#[test]
fn rv26_03_restarted_lookup_and_paged_non_unique_avoid_fanout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv.clone());
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    // Populate 200 tenants on initial node instance.
    let mut wtxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    for t in 1..=200_u64 {
      let shard = ShardKey::from_u64(t);
      let email = format!("owner-{t}@ex.io");
      let code = format!("code-{t}");
      put_row(
        &mut wtxn,
        &shard,
        RowPut(
          t,
          t as i64,
          Some(&email),
          Some(&code),
          "dup",
          PutMode::Insert,
        ),
      )
      .await?;
    }
    wtxn.commit().await?;

    // Also insert 1,100 matching non-unique `tag = "dup"` rows inside tenant 42 to test bounded pagination.
    let mut bulk = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let shard42 = ShardKey::from_u64(42);
    for seq in 10_000..11_100_i64 {
      let email = format!("t42-{seq}@ex.io");
      let code = format!("c42-{seq}");
      put_row(
        &mut bulk,
        &shard42,
        RowPut(42, seq, Some(&email), Some(&code), "dup", PutMode::Insert),
      )
      .await?;
    }
    bulk.commit().await?;

    // Simulate process restart with a fresh engine instance holding empty runtime state.
    let restarted = KvRelEngine::new(kv.clone());
    restarted.register_database(db_meta());
    restarted.register_table(table_meta());

    let tenant42 = TenantId::new(42).ok_or("non-zero tenant")?;
    let rtxn = restarted.begin(tenant42, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let shard1 = ShardKey::from_u64(1);
    let telemetry = || {
      let s = kv.stats();
      (s.get_cnt, s.scan_cnt)
    };
    conformance::verify_rel_index_explicit_shard_lookup(
      &rtxn,
      &conformance::ExplicitShardLookupTarget {
        table: TBL_ID,
        unique_idx: IDX_EMAIL,
        target_shard: &shard42,
        other_shard: &shard1,
        target_datum: Datum::Text("owner-42@ex.io"),
        expected_handle: &handle_i64(42),
      },
      Some(&telemetry),
    )
    .await
    .map_err(String::from)?;

    kv.reset();
    let explicit_hits = RelIndex::lookup(
      &rtxn,
      TBL_ID,
      &shard42,
      IDX_EMAIL,
      &[Datum::Text("owner-99@ex.io")],
    )
    .await?;
    assert!(explicit_hits.is_empty());
    assert_eq!(kv.stats().get_cnt, 1);

    // Paged non-unique lookup in shard 42 returns 1,101 rows with bounded <= 1,024 scan pages.
    kv.reset();
    let tag_hits =
      RelIndex::lookup(&rtxn, TBL_ID, &shard42, IDX_TAG, &[Datum::Text("dup")]).await?;
    assert_eq!(tag_hits.len(), 1_101);
    assert_eq!(kv.stats().scan_cnt, 2);
    assert_eq!(kv.stats().max_scan_limit, 1_024);
    // Delete across the page boundary after the old snapshot was established.
    let mut writer = restarted.begin(tenant42, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let removed = [tag_hits[1023].clone(), tag_hits[1024].clone()];
    for handle in &removed {
      writer.delete(TBL_ID, &shard42, handle).await?;
    }
    let retained: Vec<_> = tag_hits
      .iter()
      .filter(|h| !removed.contains(h))
      .cloned()
      .collect();
    let key = [Datum::Text("dup")];
    let all = IndexRange::forward(shard42.clone(), Vec::new(), Vec::new(), 1101);
    assert_eq!(
      writer.lookup(TBL_ID, &shard42, IDX_TAG, &key).await?,
      retained
    );
    assert_eq!(writer.range(TBL_ID, IDX_TAG, &all).await?, retained);
    writer.commit().await?;
    let fresh = restarted.begin(tenant42, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_ne!(rtxn.start_ts(), fresh.start_ts());
    assert_eq!(
      fresh.lookup(TBL_ID, &shard42, IDX_TAG, &key).await?,
      retained
    );
    assert_eq!(fresh.range(TBL_ID, IDX_TAG, &all).await?, retained);
    assert_eq!(
      rtxn.lookup(TBL_ID, &shard42, IDX_TAG, &key).await?,
      tag_hits
    );
    assert_eq!(rtxn.range(TBL_ID, IDX_TAG, &all).await?, tag_hits);
    fresh.rollback().await?;
    rtxn.rollback().await?;

    // Explicit `shard42` resolves `IDX_SHARD_TAG` even when session tenant is `TenantId::ROOT`.
    let root_txn = restarted
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    kv.reset();
    let shard_key_hits = RelIndex::lookup(
      &root_txn,
      TBL_ID,
      &shard42,
      IDX_SHARD_TAG,
      &[Datum::Uint8(42), Datum::Text("dup")],
    )
    .await?;
    assert_eq!(shard_key_hits, retained);
    assert_eq!(kv.stats().max_scan_limit, 1_024);

    // `TenantId::ROOT` (tenant 1) only inspects shard 1 in 1 KV get without cross-tenant fanout.
    kv.reset();
    let own_root_hits = RelIndex::lookup(
      &root_txn,
      TBL_ID,
      &shard1,
      IDX_EMAIL,
      &[Datum::Text("owner-1@ex.io")],
    )
    .await?;
    assert_eq!(own_root_hits, vec![handle_i64(1)]);
    assert_eq!(kv.stats().get_cnt, 1);
    assert_eq!(kv.stats().scan_cnt, 0);
    root_txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn rv36_04_large_overlay_scan_merged_preserves_order_and_avoids_quadratic_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv);
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);

    // Seed committed rows in target range ("t_01".."t_99") and unique index `IDX_EMAIL`.
    let mut seed = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for (id, tag, email) in [
      (10_i64, "t_01", "u10@ex.io"),
      (20_i64, "t_02", "u20@ex.io"),
      (30_i64, "t_03", "u30@ex.io"),
      (40_i64, "t_04", "u40@ex.io"),
      (50_i64, "t_05", "u50@ex.io"),
    ] {
      let code = format!("c_{id}");
      put_row(
        &mut seed,
        &shard,
        RowPut(7, id, Some(email), Some(&code), tag, PutMode::Insert),
      )
      .await?;
    }
    seed.commit().await?;

    // Open a transaction with 10,000+ unrelated overlay entries (2,500 rows x 4+ keys)
    // plus targeted puts, overwrites, and deletes in the scanned range.
    let mut txn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for i in 0..2_500_i64 {
      let bulk_tag = format!("z_bulk_{i:05}");
      let bulk_email = format!("z_bulk_{i:05}@ex.io");
      let bulk_code = format!("c_bulk_{i:05}");
      put_row(
        &mut txn,
        &shard,
        RowPut(
          7,
          100_000 + i,
          Some(&bulk_email),
          Some(&bulk_code),
          &bulk_tag,
          PutMode::Insert,
        ),
      )
      .await?;
    }

    // Delete committed t_02 (20), insert t_01b (15) and t_03b (35),
    // and update committed id=30 email from "u30@ex.io" -> "u30_new@ex.io" while inserting "u30@ex.io" -> 330.
    txn.delete(TBL_ID, &shard, &handle_i64(20)).await?;
    put_row(
      &mut txn,
      &shard,
      RowPut(
        7,
        15,
        Some("u15@ex.io"),
        Some("c_15"),
        "t_01b",
        PutMode::Insert,
      ),
    )
    .await?;
    put_row(
      &mut txn,
      &shard,
      RowPut(
        7,
        35,
        Some("u35_b@ex.io"),
        Some("c_35"),
        "t_03b",
        PutMode::Insert,
      ),
    )
    .await?;
    put_row(
      &mut txn,
      &shard,
      RowPut(
        7,
        30,
        Some("u99_new@ex.io"),
        Some("c_30"),
        "t_03",
        PutMode::Upsert,
      ),
    )
    .await?;
    put_row(
      &mut txn,
      &shard,
      RowPut(
        7,
        330,
        Some("u30@ex.io"),
        Some("c_330"),
        "a_outside",
        PutMode::Insert,
      ),
    )
    .await?;

    // Verify exact forward, reverse, limit, overwrite, and empty/inverted range semantics.
    let fwd = RelIndex::range(
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: false,
        limit: 16,
      },
    )
    .await?;
    assert_eq!(
      fwd,
      vec![
        handle_i64(10),
        handle_i64(15),
        handle_i64(30),
        handle_i64(35),
        handle_i64(40),
        handle_i64(50),
      ]
    );

    let fwd_lim = RelIndex::range(
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: false,
        limit: 2,
      },
    )
    .await?;
    assert_eq!(fwd_lim, vec![handle_i64(10), handle_i64(15)]);

    let rev_lim = RelIndex::range(
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: true,
        limit: 3,
      },
    )
    .await?;
    assert_eq!(
      rev_lim,
      vec![handle_i64(50), handle_i64(40), handle_i64(35)]
    );

    let email_overwrite = RelIndex::range(
      &txn,
      TBL_ID,
      IDX_EMAIL,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("u25@ex.io"),
        end: encode_text_key("u35@ex.io"),
        reverse: false,
        limit: 8,
      },
    )
    .await?;
    assert_eq!(email_overwrite, vec![handle_i64(330)]);

    // Inverted bounds (start > end) must return Err(InvalidRange) cleanly without BTreeMap::range panicking.
    let err = RelIndex::range(
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_99"),
        end: encode_text_key("t_00"),
        reverse: false,
        limit: 8,
      },
    )
    .await
    .err()
    .ok_or("expected InvalidRange")?;
    assert!(matches!(err, RelErr::Kv(kv) if matches!(*kv, KvErr::InvalidRange)));

    // Measure 1,000 range lookups on unrelated empty/small bands with 10,000 overlay entries.
    let (start_key, end_key) = (encode_text_key("t_00"), encode_text_key("t_99"));
    let (empty_start, empty_end) = (encode_text_key("c_00"), encode_text_key("d_00"));
    let started = Instant::now();
    for i in 0..1_000_usize {
      let (s, e, expected_len) = if i % 2 == 0 {
        (start_key.clone(), end_key.clone(), 6)
      } else {
        (empty_start.clone(), empty_end.clone(), 0)
      };
      let res = RelIndex::range(
        &txn,
        TBL_ID,
        IDX_TAG,
        &IndexRange {
          shard: shard.clone(),
          start: s,
          end: e,
          reverse: i % 4 == 0,
          limit: 16,
        },
      )
      .await?;
      assert_eq!(res.len(), expected_len);
    }
    let elapsed = started.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "1,000 range scans with 10,000 unrelated overlay entries degraded to {elapsed:?}"
    );
    txn.rollback().await?;
    Ok(())
  }))
}
