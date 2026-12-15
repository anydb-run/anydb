//! `FT.AGGREGATE`: grouping, reducers and the bounded pipeline stages.

use core::cmp::Ordering;
use std::collections::BTreeMap;

use anydb_base::{TimeoutBudget, cpu};
use anydb_kv::{KvClient, TiKvTxn};
use ihash::{HashSet, HashSetExt};

use crate::{
  arg::parse_u64,
  cursor::DEFAULT_CURSOR_MAX_IDLE_MS,
  document::FieldValue,
  error::{Error, Result},
  expr::Expr,
  index::SearchIndex,
  option::{Limit, SortOrder, SortSpec},
  param::ParamBag,
  plan::QueryCtx,
  query::ParsedQuery,
  record::StoredDoc,
  search::validate_expr,
  store::batch_get_chunk,
  value::AggValue,
};

/// Supported reducer function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceFunc {
  /// Number of rows.
  Count,
  /// Number of distinct field values.
  CountDistinct,
  /// Sum of numeric values.
  Sum,
  /// Arithmetic mean of numeric values.
  Avg,
  /// Minimum numeric value.
  Min,
  /// Maximum numeric value.
  Max,
  /// Population standard deviation.
  StdDev,
  /// Population variance.
  Var,
}

impl ReduceFunc {
  /// Parses one `REDUCE` function name.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("COUNT") {
      Some(Self::Count)
    } else if raw.eq_ignore_ascii_case("COUNT_DISTINCT") {
      Some(Self::CountDistinct)
    } else if raw.eq_ignore_ascii_case("SUM") {
      Some(Self::Sum)
    } else if raw.eq_ignore_ascii_case("AVG") {
      Some(Self::Avg)
    } else if raw.eq_ignore_ascii_case("MIN") {
      Some(Self::Min)
    } else if raw.eq_ignore_ascii_case("MAX") {
      Some(Self::Max)
    } else if raw.eq_ignore_ascii_case("STDDEV") {
      Some(Self::StdDev)
    } else if raw.eq_ignore_ascii_case("VAR") {
      Some(Self::Var)
    } else {
      None
    }
  }
}

/// One `REDUCE ... AS alias` declaration.
#[derive(Debug, Clone, PartialEq)]
pub struct ReduceSpec {
  /// Reducer function.
  pub func: ReduceFunc,
  /// Field the reducer reads; `None` for `COUNT`.
  pub field: Option<Box<str>>,
  /// Output alias.
  pub alias: Box<str>,
}

/// One pipeline stage.
#[derive(Debug, Clone, PartialEq)]
pub enum AggStage {
  /// `GROUPBY` followed by its reducers.
  Group(Box<GroupStage>),
  /// Reducers over the whole match set.
  ReduceAll(Vec<ReduceSpec>),
  /// `APPLY expr AS alias`.
  Apply(Box<ApplyStage>),
  /// `FILTER expr`.
  Filter(Expr),
  /// Multi-key sort.
  Sort(Vec<SortSpec>),
  /// Result window.
  Limit(Limit),
}

/// Grouping fields and reducers of one `GROUPBY` stage.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupStage {
  /// Grouping fields.
  pub field_li: Vec<Box<str>>,
  /// Reducers applied to every group.
  pub reduce_li: Vec<ReduceSpec>,
}

/// Computed expression and output name of one `APPLY` stage.
#[derive(Debug, Clone, PartialEq)]
pub struct ApplyStage {
  /// Output alias.
  pub alias: Box<str>,
  /// Computed expression.
  pub expr: Expr,
}

/// Parsed aggregate pipeline.
#[derive(Debug, Clone, PartialEq)]
pub struct AggPipeline {
  /// Ordered stages.
  pub stage_li: Vec<AggStage>,
  /// Whether `WITHCURSOR` was requested.
  pub with_cursor: bool,
  /// Cursor batch size.
  pub cursor_count: usize,
  /// Cursor idle window in milliseconds.
  pub max_idle_ms: u64,
}

impl Default for AggPipeline {
  fn default() -> Self {
    Self {
      stage_li: Vec::new(),
      with_cursor: false,
      cursor_count: Limit::default().num,
      max_idle_ms: DEFAULT_CURSOR_MAX_IDLE_MS,
    }
  }
}

impl AggPipeline {
  /// Parses the argument tail of `FT.AGGREGATE`.
  pub fn parse(arg_li: &[&str]) -> Result<Self> {
    let mut pipeline = Self::default();
    let mut pos = 0_usize;
    while pos < arg_li.len() {
      let stage = arg_li[pos];
      pos += 1;
      if stage.eq_ignore_ascii_case("GROUPBY") {
        let cnt = parse_usize(
          next_arg(arg_li, &mut pos, "GROUPBY count")?,
          "GROUPBY count",
        )?;
        let mut field_li = Vec::new();
        for _ in 0..cnt {
          field_li.push(field_name(next_arg(arg_li, &mut pos, "GROUPBY field")?));
        }
        let mut reduce_li = Vec::new();
        while pos < arg_li.len() && arg_li[pos].eq_ignore_ascii_case("REDUCE") {
          pos += 1;
          reduce_li.push(parse_reduce(arg_li, &mut pos)?);
        }
        pipeline.stage_li.push(AggStage::Group(Box::new(GroupStage {
          field_li,
          reduce_li,
        })));
      } else if stage.eq_ignore_ascii_case("REDUCE") {
        let mut reduce_li = vec![parse_reduce(arg_li, &mut pos)?];
        while pos < arg_li.len() && arg_li[pos].eq_ignore_ascii_case("REDUCE") {
          pos += 1;
          reduce_li.push(parse_reduce(arg_li, &mut pos)?);
        }
        pipeline.stage_li.push(AggStage::ReduceAll(reduce_li));
      } else if stage.eq_ignore_ascii_case("APPLY") {
        let raw = collect_until(arg_li, &mut pos, |token| token.eq_ignore_ascii_case("AS"))?;
        if arg_li
          .get(pos)
          .is_some_and(|token| token.eq_ignore_ascii_case("AS"))
        {
          pos += 1;
        } else {
          return Err(Error::AggregateSyntax(Box::from("APPLY requires AS")));
        }
        let alias = next_arg(arg_li, &mut pos, "APPLY alias")?;
        pipeline.stage_li.push(AggStage::Apply(Box::new(ApplyStage {
          alias: Box::from(alias),
          expr: Expr::parse(&raw)?,
        })));
      } else if stage.eq_ignore_ascii_case("FILTER") {
        let raw = collect_until(arg_li, &mut pos, is_stage_keyword)?;
        pipeline.stage_li.push(AggStage::Filter(Expr::parse(&raw)?));
      } else if stage.eq_ignore_ascii_case("SORTBY") {
        pipeline
          .stage_li
          .push(AggStage::Sort(parse_sort(arg_li, &mut pos)?));
      } else if stage.eq_ignore_ascii_case("LIMIT") {
        let offset = parse_usize(next_arg(arg_li, &mut pos, "LIMIT offset")?, "LIMIT offset")?;
        let num = parse_usize(next_arg(arg_li, &mut pos, "LIMIT num")?, "LIMIT num")?;
        pipeline
          .stage_li
          .push(AggStage::Limit(Limit { offset, num }));
      } else if stage.eq_ignore_ascii_case("LOAD") {
        if arg_li
          .get(pos)
          .is_some_and(|token| token.eq_ignore_ascii_case("*"))
        {
          pos += 1;
        } else {
          let cnt = parse_usize(next_arg(arg_li, &mut pos, "LOAD count")?, "LOAD count")?;
          for _ in 0..cnt {
            next_arg(arg_li, &mut pos, "LOAD field")?;
          }
        }
      } else if stage.eq_ignore_ascii_case("WITHCURSOR") {
        pipeline.with_cursor = true;
        while let Some(token) = arg_li.get(pos) {
          if token.eq_ignore_ascii_case("COUNT") {
            pos += 1;
            let count = parse_usize(next_arg(arg_li, &mut pos, "COUNT")?, "COUNT")?;
            if count == 0 {
              return Err(Error::AggregateSyntax(Box::from("COUNT must be positive")));
            }
            pipeline.cursor_count = count;
          } else if token.eq_ignore_ascii_case("MAXIDLE") {
            pos += 1;
            let max_idle = parse_u64(next_arg(arg_li, &mut pos, "MAXIDLE")?, "MAXIDLE", |msg| {
              Error::AggregateSyntax(Box::from(msg))
            })?;
            if max_idle == 0 {
              return Err(Error::AggregateSyntax(Box::from(
                "MAXIDLE must be positive",
              )));
            }
            pipeline.max_idle_ms = max_idle;
          } else {
            break;
          }
        }
      } else {
        return Err(Error::AggregateSyntax(Box::from(format!(
          "unknown stage `{stage}`"
        ))));
      }
    }
    Ok(pipeline)
  }
}

/// One aggregate output row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AggRow {
  /// Output fields.
  pub value_map: BTreeMap<Box<str>, AggValue>,
}

/// One `FT.AGGREGATE` reply.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateReply {
  /// Pipeline output.
  pub row_li: Vec<AggRow>,
  /// Cursor id when `WITHCURSOR` was requested.
  pub cursor: Option<u64>,
}

/// Runs one aggregate pipeline over the query matches.
pub async fn aggregate<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  raw: &str,
  pipeline: &AggPipeline,
  budget: TimeoutBudget,
) -> Result<AggregateReply> {
  let (row_li, _) = aggregate_page(index, txn, raw, pipeline, None, budget).await?;
  Ok(AggregateReply {
    row_li,
    cursor: None,
  })
}

/// Runs one aggregate pipeline and returns `(page, total)`.
///
/// `page` is applied after every declared stage, so a cursor read never
/// materializes the rows it will skip and the caller learns the full result
/// length for its exhaustion decision.
pub(crate) async fn aggregate_page<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  raw: &str,
  pipeline: &AggPipeline,
  page: Option<Limit>,
  budget: TimeoutBudget,
) -> Result<(Vec<AggRow>, usize)> {
  let parsed = ParsedQuery::parse(raw)?;
  validate_expr(index, &parsed.filter)?;
  if parsed.knn.is_some() {
    return Err(Error::AggregateSyntax(Box::from(
      "KNN is not supported by FT.AGGREGATE",
    )));
  }
  let param_bag = ParamBag::new();
  let ctx = QueryCtx {
    index,
    verbatim: false,
    no_stopwords: false,
    infield_li: &[],
    param_bag: &param_bag,
    budget,
  };
  let node_set = ctx.eval(txn, &parsed.filter).await?;
  let node_li: Vec<u64> = node_set.iter().collect();
  let doc_li = load_doc_li(index, txn, &node_li).await?;
  let mut row_li = Vec::with_capacity(doc_li.len());
  for doc in doc_li {
    cpu::checkpoint()?;
    let mut value_map = BTreeMap::new();
    for (name, value) in &doc.field_map {
      cpu::checkpoint()?;
      let value = match value {
        FieldValue::Text(text) | FieldValue::Tag(text) => AggValue::Text(text.clone()),
        FieldValue::Number(number) => AggValue::Number(*number),
        FieldValue::Vector(_) => continue,
      };
      value_map.insert(name.clone(), value);
    }
    row_li.push(AggRow { value_map });
  }
  for stage in &pipeline.stage_li {
    cpu::checkpoint()?;
    row_li = apply_stage(row_li, stage)?;
  }
  let total = row_li.len();
  let row_li = match page {
    Some(limit) => row_li
      .into_iter()
      .skip(limit.offset)
      .take(limit.num)
      .collect(),
    None => row_li,
  };
  Ok((row_li, total))
}

async fn load_doc_li<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  node_li: &[u64],
) -> Result<Vec<StoredDoc>> {
  let key_li: Vec<Vec<u8>> = node_li
    .iter()
    .map(|node_id| index.key().doc_key(index.index_id(), *node_id))
    .collect();
  let raw_li = batch_get_chunk(txn, &key_li).await?;
  let mut out = Vec::with_capacity(raw_li.len());
  for (node_id, raw) in node_li.iter().zip(raw_li) {
    cpu::checkpoint()?;
    let raw = raw.ok_or_else(|| {
      Error::Corrupt(Box::from(format!(
        "aggregate node {node_id} has no document row"
      )))
    })?;
    out.push(StoredDoc::decode(&raw)?);
  }
  Ok(out)
}

fn apply_stage(mut row_li: Vec<AggRow>, stage: &AggStage) -> Result<Vec<AggRow>> {
  match stage {
    AggStage::Group(group) => group_row_li(&row_li, &group.field_li, &group.reduce_li),
    AggStage::ReduceAll(reduce_li) => {
      let mut value_map = BTreeMap::new();
      for spec in reduce_li {
        cpu::checkpoint()?;
        value_map.insert(spec.alias.clone(), reduce_value(spec, &row_li)?);
      }
      Ok(vec![AggRow { value_map }])
    }
    AggStage::Apply(apply) => {
      let (alias, expr) = (&apply.alias, &apply.expr);
      for row in &mut row_li {
        cpu::checkpoint()?;
        let value = expr.eval(&row.value_map);
        row.value_map.insert(alias.clone(), value);
      }
      Ok(row_li)
    }
    AggStage::Filter(expr) => {
      row_li.retain(|row| expr.eval(&row.value_map).truthy());
      Ok(row_li)
    }
    AggStage::Sort(sort_li) => {
      row_li.sort_by(|left, right| compare_row(left, right, sort_li));
      Ok(row_li)
    }
    AggStage::Limit(limit) => {
      let page = row_li
        .into_iter()
        .skip(limit.offset)
        .take(limit.num)
        .collect();
      Ok(page)
    }
  }
}

fn group_row_li(
  row_li: &[AggRow],
  field_li: &[Box<str>],
  reduce_li: &[ReduceSpec],
) -> Result<Vec<AggRow>> {
  let mut group_map: BTreeMap<Vec<AggValue>, Vec<AggRow>> = BTreeMap::new();
  for row in row_li {
    cpu::checkpoint()?;
    let key: Vec<AggValue> = field_li
      .iter()
      .map(|field| row.value_map.get(field).cloned().unwrap_or(AggValue::Null))
      .collect();
    group_map.entry(key).or_default().push(row.clone());
  }
  let mut out = Vec::with_capacity(group_map.len());
  for (key, group_li) in group_map {
    cpu::checkpoint()?;
    let mut value_map = BTreeMap::new();
    for (field, value) in field_li.iter().zip(key) {
      value_map.insert(field.clone(), value);
    }
    for spec in reduce_li {
      cpu::checkpoint()?;
      value_map.insert(spec.alias.clone(), reduce_value(spec, &group_li)?);
    }
    out.push(AggRow { value_map });
  }
  Ok(out)
}

fn reduce_value(spec: &ReduceSpec, row_li: &[AggRow]) -> Result<AggValue> {
  Ok(match spec.func {
    ReduceFunc::Count => AggValue::Number(row_li.len() as f64),
    ReduceFunc::CountDistinct => {
      let Some(field) = &spec.field else {
        return Ok(AggValue::Null);
      };
      let mut seen = HashSet::new();
      for row in row_li {
        cpu::checkpoint()?;
        if let Some(value) = row.value_map.get(field)
          && !matches!(value, AggValue::Null)
        {
          seen.insert(value.clone());
        }
      }
      AggValue::Number(seen.len() as f64)
    }
    ReduceFunc::Sum
    | ReduceFunc::Avg
    | ReduceFunc::Min
    | ReduceFunc::Max
    | ReduceFunc::StdDev
    | ReduceFunc::Var => {
      let Some(field) = &spec.field else {
        return Ok(AggValue::Null);
      };
      let mut total = 0.0_f64;
      let mut square = 0.0_f64;
      let mut cnt = 0_usize;
      let mut extreme: Option<f64> = None;
      for row in row_li {
        cpu::checkpoint()?;
        let Some(value) = row.value_map.get(field).and_then(AggValue::as_number) else {
          continue;
        };
        total += value;
        square += value * value;
        cnt += 1;
        extreme = Some(match (extreme, spec.func) {
          (None, _) => value,
          (Some(current), ReduceFunc::Min) => current.min(value),
          (Some(current), ReduceFunc::Max) => current.max(value),
          (Some(current), _) => current,
        });
      }
      match spec.func {
        ReduceFunc::Sum => AggValue::Number(total),
        ReduceFunc::Avg if cnt > 0 => AggValue::Number(total / cnt as f64),
        ReduceFunc::Min | ReduceFunc::Max => extreme.map_or(AggValue::Null, AggValue::Number),
        ReduceFunc::Var if cnt > 0 => {
          AggValue::Number((square / cnt as f64) - (total / cnt as f64).powi(2))
        }
        ReduceFunc::StdDev if cnt > 0 => AggValue::Number(
          ((square / cnt as f64) - (total / cnt as f64).powi(2))
            .max(0.0)
            .sqrt(),
        ),
        _ => AggValue::Null,
      }
    }
  })
}

fn compare_row(left: &AggRow, right: &AggRow, sort_li: &[SortSpec]) -> Ordering {
  for spec in sort_li {
    let left_value = left.value_map.get(&spec.field);
    let right_value = right.value_map.get(&spec.field);
    let order = match (left_value, right_value) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Greater,
      (Some(_), None) => Ordering::Less,
      (Some(left), Some(right)) => {
        let order = left.cmp(right);
        if spec.order == SortOrder::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

fn parse_reduce(arg_li: &[&str], pos: &mut usize) -> Result<ReduceSpec> {
  let func_raw = next_arg(arg_li, pos, "REDUCE function")?;
  let func = ReduceFunc::from_name(func_raw)
    .ok_or_else(|| Error::AggregateSyntax(Box::from("unknown reducer")))?;
  let cnt = parse_usize(next_arg(arg_li, pos, "REDUCE count")?, "REDUCE count")?;
  let mut field = None;
  for _ in 0..cnt {
    let name = field_name(next_arg(arg_li, pos, "REDUCE field")?);
    if field.is_none() {
      field = Some(name);
    }
  }
  if func != ReduceFunc::Count && field.is_none() {
    return Err(Error::AggregateSyntax(Box::from(
      "reducer requires a field",
    )));
  }
  if arg_li
    .get(*pos)
    .is_some_and(|token| token.eq_ignore_ascii_case("AS"))
  {
    *pos += 1;
  } else {
    return Err(Error::AggregateSyntax(Box::from("REDUCE requires AS")));
  }
  let alias = next_arg(arg_li, pos, "REDUCE alias")?;
  Ok(ReduceSpec {
    func,
    field,
    alias: Box::from(alias),
  })
}

fn parse_sort(arg_li: &[&str], pos: &mut usize) -> Result<Vec<SortSpec>> {
  if let Some(raw) = arg_li.get(*pos)
    && let Ok(cnt) = raw.parse::<usize>()
  {
    *pos += 1;
    let end = (*pos).saturating_add(cnt);
    if end > arg_li.len() {
      return Err(Error::AggregateSyntax(Box::from("truncated SORTBY")));
    }
    let item_li = &arg_li[*pos..end];
    *pos = end;
    return parse_sort_item_li(item_li);
  }
  let start = *pos;
  while *pos < arg_li.len() && !is_stage_keyword(arg_li[*pos]) {
    *pos += 1;
  }
  parse_sort_item_li(&arg_li[start..*pos])
}

fn parse_sort_item_li(item_li: &[&str]) -> Result<Vec<SortSpec>> {
  let mut sort_li = Vec::new();
  let mut pos = 0_usize;
  while pos < item_li.len() {
    let field = item_li[pos];
    if field.eq_ignore_ascii_case("ASC") || field.eq_ignore_ascii_case("DESC") {
      return Err(Error::AggregateSyntax(Box::from(
        "SORTBY direction without field",
      )));
    }
    pos += 1;
    let order = match item_li.get(pos) {
      Some(value) if value.eq_ignore_ascii_case("ASC") => {
        pos += 1;
        SortOrder::Asc
      }
      Some(value) if value.eq_ignore_ascii_case("DESC") => {
        pos += 1;
        SortOrder::Desc
      }
      _ => SortOrder::Asc,
    };
    sort_li.push(SortSpec {
      field: field_name(field),
      order,
    });
  }
  Ok(sort_li)
}

fn is_stage_keyword(raw: &str) -> bool {
  [
    "GROUPBY",
    "REDUCE",
    "APPLY",
    "FILTER",
    "SORTBY",
    "LIMIT",
    "LOAD",
    "WITHCURSOR",
  ]
  .iter()
  .any(|keyword| raw.eq_ignore_ascii_case(keyword))
}

fn collect_until(arg_li: &[&str], pos: &mut usize, stop: impl Fn(&str) -> bool) -> Result<String> {
  let start = *pos;
  while *pos < arg_li.len() && !stop(arg_li[*pos]) {
    *pos += 1;
  }
  if start == *pos {
    return Err(Error::AggregateSyntax(Box::from("empty expression")));
  }
  Ok(arg_li[start..*pos].join(" "))
}

fn field_name(raw: &str) -> Box<str> {
  Box::from(raw.strip_prefix('@').unwrap_or(raw))
}

fn next_arg<'a>(arg_li: &'a [&str], pos: &mut usize, what: &str) -> Result<&'a str> {
  let value = arg_li
    .get(*pos)
    .copied()
    .ok_or_else(|| Error::AggregateSyntax(Box::from(format!("missing {what}"))))?;
  *pos += 1;
  Ok(value)
}

fn parse_usize(raw: &str, what: &str) -> Result<usize> {
  raw
    .parse::<usize>()
    .map_err(|_| Error::AggregateSyntax(Box::from(format!("invalid {what}"))))
}
