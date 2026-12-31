//! DF1_38 Wave 4A: compact binary DML encoding of `macaddr`, `macaddr8`,
//! `bit`/`varbit`, `tsvector` and `tsquery` datums.
//!
//! Every assignment path stores the validated binary payload instead of the
//! PostgreSQL text spelling, so the payload sizes, the round-trippable wire
//! formats and the search behaviour of the stored values are checked through
//! the real engine and its KV backend.

use std::{error, rc::Rc};

use anydb_base::{OrgId, OwnedDatum, TimeoutBudget, TimeoutCeiling, TsQueryRef, TsVectorRef};
use anydb_catalog::TableMeta;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::KeyspaceId;
use anydb_store::{decode_row, encode_v2_col, row_range};
use anydb_tuple::RowKeyAad;
use fts_kernel::{TsQuery, TsVector};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockEngine = EngineCtx<ScopedMemKvStore, support::TestPlane>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

/// One stored column value plus the exact Row v2 payload bytes it occupies.
struct StoredCell {
  datum: OwnedDatum,
  payload_byte: usize,
  row_raw: Vec<u8>,
}

async fn new_env() -> Result<
  (
    Rc<MockEngine>,
    EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
    anydb_base::OrgId,
    anydb_base::DatabaseId,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("df138w4", "df138w4_db", "alice", TimeoutCeiling::default())
    .await?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)?.identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session, org_id, db_id))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<RowList, Box<anydb_base::PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn copy_in(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  sql: &str,
  payload: &[u8],
) -> Result<u64, Box<anydb_base::PgDiag>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  session.execute_simple(sql, budget, &abort.token()).await?;
  session
    .copy_in_data(payload, budget, &abort.token())
    .await?;
  session.copy_in_finish(budget, &abort.token()).await
}

fn table_meta(
  engine: &MockEngine,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  name: &str,
) -> Result<TableMeta, Box<dyn error::Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, name)
    .map(|tbl| tbl.meta.clone())
    .ok_or_else(|| format!("table {name} is missing from the directory").into())
}

/// Decodes one column of every stored base row and measures its Row v2 payload.
async fn stored_cells(
  engine: &MockEngine,
  meta: &TableMeta,
  col_name: &str,
) -> Result<Vec<StoredCell>, Box<dyn error::Error>> {
  let col = meta
    .column_li
    .iter()
    .find(|col| col.name.as_str() == col_name)
    .ok_or_else(|| format!("column {col_name} is missing from the table"))?;
  let keyspace_id: KeyspaceId = engine.probe().keyspace.id();
  let (begin, end) = row_range(meta.phys_table_id).to_kv_bounds();
  let range = KeyRange::forward(begin, end, 64);
  let kv = engine.kv_backend();
  let pair_li = kv
    .scan(&range, None, None)
    .await
    .map_err(|err| err.to_string())?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    let projection = [col.col_id];
    let aad = RowKeyAad::new(keyspace_id, &pair.key);
    let value_li = decode_row(&pair.val, &projection, meta, aad)
      .map_err(|err| format!("row decode failed: {err}"))?;
    let datum = value_li
      .into_iter()
      .next()
      .map(|(_, value)| value)
      .ok_or("decoded row carries no column value")?;
    if datum.is_null() {
      continue;
    }
    let mut payload = Vec::new();
    encode_v2_col(&datum, &mut payload).map_err(|err| format!("row encode failed: {err}"))?;
    out.push(StoredCell {
      datum,
      payload_byte: payload.len(),
      row_raw: pair.val,
    });
  }
  Ok(out)
}

/// Extracts the packed bit string of one compact `bit` datum.
fn bit_datum(cell: &StoredCell) -> Result<&anydb_base::OwnedBit, Box<dyn error::Error>> {
  match &cell.datum {
    OwnedDatum::Bit(bits) => Ok(bits),
    other => Err(format!("expected compact bit datum, found {other:?}").into()),
  }
}

#[test]
fn macaddr_and_macaddr8_store_compact_payloads() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_env().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138w4_mac (
        id int PRIMARY KEY,
        mac_col macaddr,
        mac8_col macaddr8
      )",
    )
    .await?;
    copy_in(
      &mut s,
      "COPY df138w4_mac FROM STDIN",
      b"1\t08-00-2B-01-02-03\t08-00-2B-01-02-03-04-05\n\
        2\t0800.2b01.0203\t08:00:2b:01:02:03\n",
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    // A six-byte `macaddr` assigned to `macaddr8` widens with the EUI-64 marker.
    run_sql(
      &mut s,
      "INSERT INTO df138w4_mac (id, mac8_col) VALUES (3, '08:00:2b:01:02:03'::macaddr)",
    )
    .await?;

    let meta = table_meta(&engine, org, db, "df138w4_mac")?;
    let mac_li = stored_cells(&engine, &meta, "mac_col").await?;
    assert_eq!(mac_li.len(), 2);
    for cell in &mac_li {
      assert_eq!(
        cell.datum,
        OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03])
      );
      assert_eq!(cell.payload_byte, 6, "macaddr payload must stay 6 bytes");
      let text = String::from_utf8_lossy(&cell.row_raw);
      assert!(!text.contains("08:00:2b"), "row still carries macaddr text");
      assert!(!text.contains("08-00-2B"), "row still carries macaddr text");
    }

    let mac8_li = stored_cells(&engine, &meta, "mac8_col").await?;
    assert_eq!(mac8_li.len(), 3);
    let expected_li = [
      OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05]),
      OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]),
      OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]),
    ];
    for (cell, expected) in mac8_li.iter().zip(expected_li.iter()) {
      assert_eq!(&cell.datum, expected);
      assert_eq!(cell.payload_byte, 8, "macaddr8 payload must stay 8 bytes");
      let text = String::from_utf8_lossy(&cell.row_raw);
      assert!(
        !text.contains("08:00:2b"),
        "row still carries macaddr8 text"
      );
      assert!(
        !text.contains("08-00-2B"),
        "row still carries macaddr8 text"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn bit_and_varbit_store_compact_wire_and_reject_bad_widths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_env().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138w4_bit (
        id int PRIMARY KEY,
        b64_col bit(64),
        b5_col bit(5),
        vb16_col varbit(16),
        bi_col bit(8)
      )",
    )
    .await?;
    // `0xaa` repeated eight times is sixty-four MSB-first alternating bits.
    let bits64 = "10101010".repeat(8);
    let payload = format!("1\t{bits64}\t10110\t1011\t00000000\n");
    copy_in(&mut s, "COPY df138w4_bit FROM STDIN", payload.as_bytes())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    // An integer assigned to `bit(8)` right-pads to the declared width.
    run_sql(
      &mut s,
      "INSERT INTO df138w4_bit (id, bi_col) VALUES (2, 5::bit(8))",
    )
    .await?;

    let meta = table_meta(&engine, org, db, "df138w4_bit")?;

    let b64_li = stored_cells(&engine, &meta, "b64_col").await?;
    let bits = bit_datum(&b64_li[0])?;
    assert_eq!(bits.bit_len(), 64);
    assert_eq!(
      bits.as_bytes().len(),
      9,
      "bit(64) wire is one header byte plus eight payload bytes"
    );
    assert!(bits.as_bytes().len() <= 10);
    assert_eq!(b64_li[0].payload_byte, 9);
    assert_eq!(bits.payload(), [0xaa; 8].as_slice());

    let b5_li = stored_cells(&engine, &meta, "b5_col").await?;
    let bits = bit_datum(&b5_li[0])?;
    assert_eq!(bits.bit_len(), 5);
    assert_eq!(bits.payload(), [0xb0].as_slice());
    assert_eq!(b5_li[0].payload_byte, 2);

    let vb_li = stored_cells(&engine, &meta, "vb16_col").await?;
    let bits = bit_datum(&vb_li[0])?;
    assert_eq!(bits.bit_len(), 4);
    assert_eq!(bits.payload(), [0xb0].as_slice());
    assert_eq!(vb_li[0].payload_byte, 2);

    let bi_li = stored_cells(&engine, &meta, "bi_col").await?;
    assert_eq!(bi_li.len(), 2);
    let bits = bit_datum(&bi_li[0])?;
    assert_eq!(bits.bit_len(), 8);
    assert_eq!(bits.payload(), [0x00].as_slice());
    let bits = bit_datum(&bi_li[1])?;
    assert_eq!(bits.bit_len(), 8);
    assert_eq!(
      bits.payload(),
      [0x05].as_slice(),
      "integer-to-bit keeps the low bits"
    );

    let short_bit = copy_in(
      &mut s,
      "COPY df138w4_bit (id, b5_col) FROM STDIN",
      b"3\t101\n",
    )
    .await
    .expect_err("wrong bit(5) width must fail assignment");
    assert_eq!(short_bit.sqlstate, "22026");

    let long_varbit = copy_in(
      &mut s,
      "COPY df138w4_bit (id, vb16_col) FROM STDIN",
      b"4\t10101010101010101\n",
    )
    .await
    .expect_err("over-long varbit(16) must fail assignment");
    assert_eq!(long_varbit.sqlstate, "22001");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn tsvector_and_tsquery_store_compact_wire_and_feed_gin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_env().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138w4_fts (
        id int PRIMARY KEY,
        vec_col tsvector,
        query_col tsquery
      )",
    )
    .await?;
    run_sql(
      &mut s,
      "CREATE INDEX df138w4_fts_gin ON df138w4_fts USING gin (vec_col)",
    )
    .await?;
    copy_in(
      &mut s,
      "COPY df138w4_fts FROM STDIN",
      b"1\t'alpha':1,3 'beta':2\t'alpha' & !'beta'\n\
        2\t'gamma':1A\t'cat' | 'dog'\n",
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;

    let meta = table_meta(&engine, org, db, "df138w4_fts")?;

    let vec_li = stored_cells(&engine, &meta, "vec_col").await?;
    assert_eq!(vec_li.len(), 2);
    let first_vec = match &vec_li[0].datum {
      OwnedDatum::TsVector(vector) => vector,
      other => return Err(format!("expected compact tsvector datum, found {other:?}").into()),
    };
    assert_ne!(
      first_vec.as_bytes().first().copied(),
      Some(b'\''),
      "stored tsvector must not be the text spelling"
    );
    assert_eq!(vec_li[0].payload_byte, first_vec.len());
    TsVectorRef::from_wire(first_vec.as_bytes())
      .map_err(|err| format!("tsvector wire rejected: {err}"))?;
    let decoded = TsVector::decode(first_vec.as_bytes())
      .map_err(|err| format!("tsvector wire decode failed: {err}"))?;
    assert_eq!(decoded.to_string(), "'alpha':1,3 'beta':2");

    let query_li = stored_cells(&engine, &meta, "query_col").await?;
    let first_query = match &query_li[0].datum {
      OwnedDatum::TsQuery(query) => query,
      other => return Err(format!("expected compact tsquery datum, found {other:?}").into()),
    };
    assert_eq!(query_li[0].payload_byte, first_query.len());
    TsQueryRef::from_wire(first_query.as_bytes())
      .map_err(|err| format!("tsquery wire rejected: {err}"))?;
    let decoded = TsQuery::decode(first_query.as_bytes())
      .map_err(|err| format!("tsquery wire decode failed: {err}"))?;
    assert_eq!(decoded.to_string(), "'alpha' & !'beta'");

    let hit_li = run_sql(
      &mut s,
      "SELECT id FROM df138w4_fts WHERE vec_col @@ to_tsquery('simple', 'alpha') ORDER BY id",
    )
    .await?;
    assert_eq!(hit_li.len(), 1);
    assert_eq!(hit_li[0][0].as_deref(), Some(b"1".as_slice()));

    let gamma_li = run_sql(
      &mut s,
      "SELECT id FROM df138w4_fts WHERE vec_col @@ to_tsquery('simple', 'gamma') ORDER BY id",
    )
    .await?;
    assert_eq!(gamma_li.len(), 1);
    assert_eq!(gamma_li[0][0].as_deref(), Some(b"2".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn invalid_compact_syntax_reports_sql_type_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut s, _org, _db) = new_env().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138w4_bad (
        id int PRIMARY KEY,
        secret_mac macaddr,
        secret_mac8 macaddr8,
        secret_vec tsvector,
        secret_query tsquery
      )",
    )
    .await?;
    let case_li = [
      (
        "COPY df138w4_bad (id, secret_mac) FROM STDIN",
        b"1\tgg:00:2b:01:02:03\n".as_slice(),
        "macaddr",
        "secret_mac",
      ),
      (
        "COPY df138w4_bad (id, secret_mac8) FROM STDIN",
        b"2\t08:00:2b:01:02:03:04\n".as_slice(),
        "macaddr8",
        "secret_mac8",
      ),
      (
        "COPY df138w4_bad (id, secret_vec) FROM STDIN",
        b"3\t'unclosed\n".as_slice(),
        "tsvector",
        "secret_vec",
      ),
      (
        "COPY df138w4_bad (id, secret_query) FROM STDIN",
        b"4\talpha &\n".as_slice(),
        "tsquery",
        "secret_query",
      ),
    ];
    for (sql, payload, expected_ty, forbidden_col) in case_li {
      let diag = copy_in(&mut s, sql, payload)
        .await
        .expect_err("malformed compact literal must fail COPY");
      assert_eq!(diag.sqlstate, "22P02", "{sql}: {}", diag.message);
      assert!(
        diag.message.contains(expected_ty),
        "expected SQL type {expected_ty} in diagnostic: {}",
        diag.message
      );
      assert!(
        !diag.message.contains(forbidden_col),
        "column name {forbidden_col} leaked into diagnostic: {}",
        diag.message
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
