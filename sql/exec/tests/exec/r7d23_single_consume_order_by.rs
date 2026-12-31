//! Regression test for single-consumption `LeafBuilder`s under `ORDER BY`
//! and `ORDER BY ... LIMIT` (`runtime_ordered_input` must cache the prebuilt leaf).

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, ExecContext, LeafBuilder, PhysExec, Result as ExecResult, RowChunkSource,
  ScanExec, compile,
};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  ir::{ScanOrder, ScanOrderKey, SortKey},
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type BuiltPlan = (PlanIr, PlanId);

const TABLE_ID: u64 = 701;

struct OnceVecSource {
  rows: Option<Vec<DataRow>>,
}

impl RowChunkSource for OnceVecSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    Ok(self.rows.take())
  }

  fn reset(&mut self) {}
}

struct SingleConsumeLeaf {
  streams: Vec<(PlanId, Vec<DataRow>)>,
  build_calls: usize,
}

impl LeafBuilder<ScopedMemKvStore> for SingleConsumeLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    self.build_calls += 1;
    let Some(pos) = self.streams.iter().position(|(pid, _)| *pid == id) else {
      return Ok(None);
    };
    let (_, rows) = self.streams.swap_remove(pos);
    let exec = ChunkRowsExec::new(
      vec![SqlType::Int8],
      Box::new(OnceVecSource { rows: Some(rows) }),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      exec,
    ))))))
  }
}

fn build_ordered_scan_plan(with_limit: Option<i64>) -> Result<BuiltPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan.push_col_ref(ColId::new(1))?;
  let end = u32::try_from(plan.col_ref_li.len())?;

  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(TABLE_ID),
    schema_sig: 0,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: vec![ScanOrder {
      key_li: vec![ScanOrderKey {
        col_id: ColId::new(1),
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
        nullable: false,
      }],
    }],
  })))?;

  let col_expr = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let sort_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: col_expr,
    dir: SortDir::Asc,
    null_order: NullOrder::Last,
  })?;
  let key_li = plan.sort_range_tail(sort_start)?;
  let sort_id = plan.push_node(PlanNode::Sort {
    input: scan_id,
    key_li,
  })?;

  plan.root = match with_limit {
    Some(n) => {
      let lim_expr = plan.push_expr(
        ExprNode::Int8(n),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )?;
      plan.push_node(PlanNode::Limit {
        input: sort_id,
        limit: Some(lim_expr),
        offset: None,
        ties: None,
      })?
    }
    None => sort_id,
  };
  plan.output_li = vec![OutputCol {
    name_id: 0,
    sql_type: SqlType::Int8,
    type_mod: -1,
    elem_type: None,
    enum_type_oid: None,
    nullable: false,
    hidden: false,
  }];
  Ok((plan, scan_id))
}

#[test]
fn single_consume_leaf_builder_survives_order_by_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for (with_limit, expected) in [
      (
        None,
        vec![
          vec![OwnedDatum::Int8(1)],
          vec![OwnedDatum::Int8(2)],
          vec![OwnedDatum::Int8(3)],
        ],
      ),
      (
        Some(2),
        vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]],
      ),
    ] {
      let (plan, scan_id) = build_ordered_scan_plan(with_limit)?;
      let leaf = Rc::new(RefCell::new(SingleConsumeLeaf {
        streams: vec![(
          scan_id,
          vec![
            vec![OwnedDatum::Int8(3)],
            vec![OwnedDatum::Int8(1)],
            vec![OwnedDatum::Int8(2)],
          ],
        )],
        build_calls: 0,
      }));
      let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
      assert_eq!(
        leaf.borrow().build_calls,
        1,
        "runtime_ordered_input must reuse prebuilt leaf instead of calling LeafBuilder twice"
      );
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
      let mut got = Vec::new();
      while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
        got.extend(chunk.row_iter());
      }
      assert_eq!(got, expected);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
