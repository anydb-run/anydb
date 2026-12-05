[![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# anydb_expr

anydb 的纯计算标量表达式内核。

表达式编译为扁平切片 `ExprIr`，同一份 IR 同时驱动零分配单行求值与基于 `fearless_simd` 的列式微批求值。内置函数覆盖 PostgreSQL 19 常用标量、扩展整型与 JSONB。

不依赖解析器、目录与存储引擎，可以脱离数据库连接离线运行。

- [使用](#使用)
- [接口](#接口)
- [内置函数](#内置函数)
- [语义](#语义)

## 使用

```rust
use anydb_base::{BatchChunk, Datum, SqlType};
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprIr, ExprNode, eval_batch, eval_row};

// 常量表达式：2 + 3，直接驻留只读段。
const SUM_NODE_LI: &[ExprNode] = &[
  ExprNode::Int4(2),
  ExprNode::Int4(3),
  ExprNode::Binary {
    op: BinaryOp::Add,
    left: ExprId(0),
    right: ExprId(1),
  },
];
const SUM: ExprIr<'static> = ExprIr::from_node_li(SUM_NODE_LI);

// 常量折叠在编译期完成。
const SUM_FOLDED: Option<i64> = SUM.fold_i64(ExprId(2));
assert_eq!(SUM_FOLDED, Some(5));

// 单行求值：列值由求值上下文提供。
const ROW_NODE_LI: &[ExprNode] = &[
  ExprNode::Column(0),
  ExprNode::Int4(3),
  ExprNode::Binary {
    op: BinaryOp::Add,
    left: ExprId(0),
    right: ExprId(1),
  },
];
let row = [Datum::Int4(7)];
let ctx = EvalCtx::new(&row, &[]);
let row_expr = ExprIr::from_node_li(ROW_NODE_LI);
assert_eq!(eval_row(&row_expr, ExprId(2), &ctx)?, Datum::Int4(10));

// 列式求值：同一份 IR 过滤微批并更新选择向量。
const FILTER_NODE_LI: &[ExprNode] = &[
  ExprNode::Column(0),
  ExprNode::Int4(5),
  ExprNode::Binary {
    op: BinaryOp::Gt,
    left: ExprId(0),
    right: ExprId(1),
  },
];
let mut batch = BatchChunk::new(&[SqlType::Int4])?;
batch.push_row(&[Datum::Int4(3)])?;
batch.push_row(&[Datum::Int4(9)])?;
batch.push_row(&[Datum::Null])?;

let filter = ExprIr::from_node_li(FILTER_NODE_LI);
eval_batch(&filter, ExprId(2), &mut batch, &[])?;
assert_eq!(batch.selected().collect::<Vec<_>>(), vec![1]);
# Ok::<(), anydb_expr::Error>(())
```

完整示例见 `examples/expr.rs`。

## 接口

- `ExprIr`、`ExprId`、`ExprNode`：扁平表达式树，节点与参数分存两个切片，支持 `'static const` 常量与编译期折叠。
- `EvalCtx`、`eval_row`：单行求值，使用固定栈帧迭代执行，算术与比较不分配。
- `eval_batch`、`eval_batch_project`：列式微批求值，过滤与 `int4` 算术投影走 SIMD，更新 `SelVec`，结果与单行求值一致。
- `can_cast`、`type_class`：编译期转换矩阵，区分隐式、赋值与显式。
- `FuncId`、`FUNC_BY_NAME`：`phf` 完美散列的内置函数注册表。

## 内置函数

- 字符串：`lower`、`upper`、`casefold`、`length`、`substr`、`strpos`、`replace`、`split_part`、`like`、`ilike`、`format`，子串搜索基于 `memchr::memmem`。
- 正则：仅用户正则算子与 `regexp_*` 函数使用 `regex` 与 `fancy-regex`。
- 时间与 UUID：`now`、`date_trunc`、`extract`、`age`、`timezone`，以及 `uuidv4`、`uuidv7`。
- JSONB：`->`、`->>`、`#>`、`#>>`、`@>`、`?` 对应的函数，基于 `sonic-rs`。
- 数学与哈希：`abs`、`ceil`、`floor`、`round`、`sqrt`、`power`、`crc32` 等。
- 扩展整型 `i8` 到 `u128` 的溢出与除零检查委托 `anydb_int`。

## 语义

- 三值逻辑：`AND`、`OR` 短路；`NOT`、`IS [NOT] DISTINCT FROM`、`CASE`、`COALESCE`、`NULLIF` 与 PostgreSQL 一致。
- 溢出返回 `22003`，除零返回 `22012`。
- 批处理过滤只保留结果为 `TRUE` 的行，已有选择向量按位取交集。

