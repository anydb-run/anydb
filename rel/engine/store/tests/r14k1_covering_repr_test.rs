//! Covering index representation equivalence tests (`r14k1`).
//!
//! Ensures updates that preserve `PartialEq` equality but alter persisted
//! representation (`+0.0` <-> `-0.0`, vector signed zero, numeric scale
//! `1.0` <-> `1.00`, JSONB `1` <-> `1.0`) still maintain both plain and
//! unique covering indexes, while bit-identical or unindexed-column updates
//! emit zero index mutations.

use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, JsonbDoc, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId,
  TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_index::{Handle, ScalarValue};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

const KEY_COL: ColId = ColId::new(1);
const F4_COL: ColId = ColId::new(2);
const F8_COL: ColId = ColId::new(3);
const VEC_COL: ColId = ColId::new(4);
const NUM_COL: ColId = ColId::new(5);
const JB_COL: ColId = ColId::new(6);
const OTHER_COL: ColId = ColId::new(7);

const ALL_COL_LI: [ColId; 7] = [KEY_COL, F4_COL, F8_COL, VEC_COL, NUM_COL, JB_COL, OTHER_COL];

#[derive(Clone)]
struct ReprRow {
  f4: f32,
  f8: f64,
  vec: Vec<f32>,
  num: SqlDecimal,
  jb: JsonbDoc,
  other: i64,
}

impl ReprRow {
  fn into_field_li(self) -> Vec<(ColId, OwnedDatum)> {
    vec![
      (KEY_COL, OwnedDatum::Int8(1)),
      (F4_COL, OwnedDatum::Float4(self.f4)),
      (F8_COL, OwnedDatum::Float8(self.f8)),
      (VEC_COL, OwnedDatum::Vector(self.vec)),
      (NUM_COL, OwnedDatum::Numeric(self.num)),
      (JB_COL, OwnedDatum::Jsonb(self.jb)),
      (OTHER_COL, OwnedDatum::Int8(self.other)),
    ]
  }
}

fn covering_table(unique: bool) -> (TableMeta, IndexMeta) {
  let mut index = IndexMeta::new(
    IndexId::new(12),
    "idx_cover_repr",
    FIRST_USER_OID + 40,
    vec![KEY_COL],
  );
  index.unique = unique;
  index.include_col_li = vec![F4_COL, F8_COL, VEC_COL, NUM_COL, JB_COL];
  let meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "cover_repr".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(KEY_COL, "id", SqlType::Int8),
      ColumnMeta::new(F4_COL, "f4", SqlType::Float4),
      ColumnMeta::new(F8_COL, "f8", SqlType::Float8),
      ColumnMeta::new(VEC_COL, "vec", SqlType::Vector),
      ColumnMeta::new(NUM_COL, "num", SqlType::Numeric),
      ColumnMeta::new(JB_COL, "jb", SqlType::Jsonb),
      ColumnMeta::new(OTHER_COL, "other", SqlType::Int8),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![index.clone()],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  (meta, index)
}

fn index_mutation_cnt<B: KvStore>(txn: &SqlTxn<B>, prefix: &[u8]) -> usize {
  txn.overlay().map_or(0, |overlay| {
    overlay
      .iter()
      .filter(|(key, _)| key.starts_with(prefix))
      .count()
  })
}

async fn assert_row_and_index_match<B: KvStore>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  index: &IndexMeta,
  handle: &Handle,
  expected: &ReprRow,
) -> TestResult {
  let row = store
    .get(txn, handle, &ALL_COL_LI)
    .await?
    .ok_or("missing main row")?;
  assert_eq!(row.len(), ALL_COL_LI.len());
  match &row[1].1 {
    OwnedDatum::Float4(val) => assert_eq!(val.to_bits(), expected.f4.to_bits()),
    other => return Err(format!("unexpected f4 datum: {other:?}").into()),
  }
  match &row[2].1 {
    OwnedDatum::Float8(val) => assert_eq!(val.to_bits(), expected.f8.to_bits()),
    other => return Err(format!("unexpected f8 datum: {other:?}").into()),
  }
  match &row[3].1 {
    OwnedDatum::Vector(val) => {
      assert_eq!(val.len(), expected.vec.len());
      for (got, want) in val.iter().zip(&expected.vec) {
        assert_eq!(got.to_bits(), want.to_bits());
      }
    }
    other => return Err(format!("unexpected vector datum: {other:?}").into()),
  }
  match &row[4].1 {
    OwnedDatum::Numeric(val) => {
      assert_eq!(val.scale(), expected.num.scale());
      assert_eq!(val, &expected.num);
    }
    other => return Err(format!("unexpected numeric datum: {other:?}").into()),
  }
  match &row[5].1 {
    OwnedDatum::Jsonb(val) => assert_eq!(val.as_bytes(), expected.jb.as_bytes()),
    other => return Err(format!("unexpected jsonb datum: {other:?}").into()),
  }

  let spec = store.prepare_backfill(index)?;
  let entry_li = store.scan_index(txn, index, (None, None), 4, false).await?;
  assert_eq!(entry_li.len(), 1);
  let mut key_li = Vec::new();
  let mut include_li = Vec::new();
  spec.decode_covering_bytes_into(
    &entry_li[0].0,
    &entry_li[0].1,
    (&[0], &[0, 1, 2, 3, 4]),
    &mut key_li,
    &mut include_li,
  )?;
  assert_eq!(key_li, vec![ScalarValue::Int(1)]);
  assert_eq!(include_li.len(), 5);
  match &include_li[0] {
    ScalarValue::Float(val) => assert_eq!(val.to_bits(), f64::from(expected.f4).to_bits()),
    other => return Err(format!("unexpected cover f4: {other:?}").into()),
  }
  match &include_li[1] {
    ScalarValue::Float(val) => assert_eq!(val.to_bits(), expected.f8.to_bits()),
    other => return Err(format!("unexpected cover f8: {other:?}").into()),
  }
  match &include_li[2] {
    ScalarValue::Vector(val) => {
      assert_eq!(val.len(), expected.vec.len());
      for (got, want) in val.iter().zip(&expected.vec) {
        assert_eq!(got.to_bits(), want.to_bits());
      }
    }
    other => return Err(format!("unexpected cover vector: {other:?}").into()),
  }
  let mut num_raw = Vec::new();
  expected.num.write_text_bytes(&mut num_raw);
  match &include_li[3] {
    ScalarValue::Raw(raw) => assert_eq!(raw, &num_raw),
    other => return Err(format!("unexpected cover numeric: {other:?}").into()),
  }
  match &include_li[4] {
    ScalarValue::Raw(raw) => assert_eq!(raw, expected.jb.as_bytes()),
    other => return Err(format!("unexpected cover jsonb: {other:?}").into()),
  }
  Ok(())
}

async fn run_repr_suite(unique: bool) -> Result<usize, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let (meta, index) = covering_table(unique);
  let store = TableStore::new(meta, KEY_COL)?;
  let spec = store.prepare_backfill(&index)?;
  let index_prefix = spec.prefix()?;
  let handle = Handle::Int(1);

  let num_1_0: SqlDecimal = "1.0".parse()?;
  let num_1_00: SqlDecimal = "1.00".parse()?;
  let jb_1 = JsonbDoc::from_json_str("1")?;
  let jb_1_0 = JsonbDoc::from_json_str("1.0")?;

  let mut cur = ReprRow {
    f4: 0.0,
    f8: 0.0,
    vec: vec![0.0, 1.0],
    num: num_1_0.clone(),
    jb: jb_1.clone(),
    other: 1,
  };

  let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
  store.insert(&mut txn, &handle, &cur.clone().into_field_li())?;
  txn.commit().await?;

  // Bidirectional transitions for every representation-sensitive covering column.
  let step_li = [
    ReprRow {
      f4: -0.0,
      ..cur.clone()
    },
    ReprRow {
      f4: 0.0,
      ..cur.clone()
    },
    ReprRow {
      f8: -0.0,
      ..cur.clone()
    },
    ReprRow {
      f8: 0.0,
      ..cur.clone()
    },
    ReprRow {
      vec: vec![-0.0, 1.0],
      ..cur.clone()
    },
    ReprRow {
      vec: vec![0.0, 1.0],
      ..cur.clone()
    },
    ReprRow {
      num: num_1_00.clone(),
      ..cur.clone()
    },
    ReprRow {
      num: num_1_0.clone(),
      ..cur.clone()
    },
    ReprRow {
      jb: jb_1_0.clone(),
      ..cur.clone()
    },
    ReprRow {
      jb: jb_1.clone(),
      ..cur.clone()
    },
  ];

  let step_cnt = step_li.len();
  for next in step_li {
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(
      store
        .update(&mut txn, &handle, &next.clone().into_field_li())
        .await?
    );
    assert_eq!(index_mutation_cnt(&txn, &index_prefix), 1);
    txn.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_row_and_index_match(&store, &mut reader, &index, &handle, &next).await?;
    reader.rollback().await?;
    cur = next;
  }

  // Identical representation produces zero index mutations.
  let mut same_txn = begin(&cluster, SqlTxnCfg::new()).await?;
  assert!(
    store
      .update(&mut same_txn, &handle, &cur.clone().into_field_li())
      .await?
  );
  assert_eq!(index_mutation_cnt(&same_txn, &index_prefix), 0);
  same_txn.commit().await?;

  // Modifying only the uncovered column produces zero index mutations.
  let other_only = ReprRow {
    other: 99,
    ..cur.clone()
  };
  let mut other_txn = begin(&cluster, SqlTxnCfg::new()).await?;
  assert!(
    store
      .update(&mut other_txn, &handle, &other_only.clone().into_field_li())
      .await?
  );
  assert_eq!(index_mutation_cnt(&other_txn, &index_prefix), 0);
  other_txn.commit().await?;
  cur = other_only;

  // Rolled-back representation change keeps the old main row and index bytes.
  let pending = ReprRow {
    f4: -0.0,
    f8: -0.0,
    vec: vec![-0.0, 1.0],
    num: num_1_00,
    jb: jb_1_0,
    other: 123,
  };
  let mut rb_txn = begin(&cluster, SqlTxnCfg::new()).await?;
  assert!(
    store
      .update(&mut rb_txn, &handle, &pending.into_field_li())
      .await?
  );
  assert_eq!(index_mutation_cnt(&rb_txn, &index_prefix), 1);
  rb_txn.rollback().await?;

  let mut after_rb = begin(&cluster, SqlTxnCfg::new()).await?;
  assert_row_and_index_match(&store, &mut after_rb, &index, &handle, &cur).await?;
  after_rb.rollback().await?;

  Ok(step_cnt)
}

#[test]
fn r14k1_plain_covering_index_tracks_repr_changes() -> TestResult {
  let rt = MockRuntime::new()?;
  let verified_steps = rt.block_on(Box::pin(run_repr_suite(false)))?;
  assert_eq!(verified_steps, 10);
  Ok(())
}

#[test]
fn r14k1_unique_covering_index_tracks_repr_changes() -> TestResult {
  let rt = MockRuntime::new()?;
  let verified_steps = rt.block_on(Box::pin(run_repr_suite(true)))?;
  assert_eq!(verified_steps, 10);
  Ok(())
}
