[![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# anydb_base

anydb 各层共用的基础类型：租户与对象标识、权限位、键区间、版本戳、PostgreSQL 数值、零拷贝 `Datum`、列式微批与统一错误。

它只依赖 `anydb_int`，不做 IO。上层用它描述租户隔离、键空间边界、线上类型与失败语义。

- [使用](#使用)
- [接口](#接口)
  - [标识与权限](#标识与权限)
  - [键区间](#键区间)
  - [版本与键空间](#版本与键空间)
  - [数值与类型](#数值与类型)
  - [数据模型](#数据模型)
  - [超时](#超时)
  - [错误与工具](#错误与工具)

## 使用

```rust
use std::str::FromStr;

use anydb_base::{BatchChunk, Datum, Error, KeyRange, PgNumeric, SqlType, TenantId};

fn main() -> Result<(), Error> {
  // 0 号租户保留给系统目录，业务租户必须非零。
  let tenant = TenantId::new(7).check_user()?;
  assert_eq!(tenant.get(), 7);

  // 半开区间 [prefix, strinc(prefix))；全 0xFF 前缀延伸到键空间末尾。
  let range = KeyRange::prefix_range(b"user:");
  assert!(range.contains(b"user:1"));

  // PostgreSQL numeric 支持 NaN 与正负无穷。
  let value = PgNumeric::from_str("12.34")?;
  assert_eq!(value.to_string(), "12.34");

  // 列式微批保存定宽列，并用独立位图记录空值。
  let mut chunk = BatchChunk::new(&[SqlType::Int4])?;
  chunk.push_row(&[Datum::Int4(7)])?;
  assert_eq!(chunk.get(0, 0)?, Datum::Int4(7));
  Ok(())
}
```

## 接口

### 标识与权限

- `TenantId`：`u64` 租户标识，`SYS` 为 0 并保留给系统目录；`check_user` 拒绝系统租户。
- `DatabaseId`、`SchemaId`、`TableId`、`ScopeId`、`ColId`、`IndexId`、`RoleId`、`Oid`：四级命名空间与目录对象标识（`ScopeId` 用于 Mode A 共享模板前导隔离，`ColId` 同时用作 Fory Tag ID）。
- `StorageEpoch`：存储代际，`advance` 用于 O(1) 截断与隔离旧任务。
- `PrivFlag`：`USAGE`、`CREATE`、`CONNECT`、`SELECT`、`INSERT`、`UPDATE`、`DELETE`、`TRUNCATE`、`REFERENCES`、`TRIGGER`、`MAINTAIN` 权限位，支持位运算与 `ALL` 组合。

### 键区间

- `KeyBound`：`Unbounded`、`Included`、`Excluded` 三种端点。
- `KeyRange`：半开区间 `[begin, end)`，提供 `new`、`checked`、`all`、`prefix_range`、`contains`、`is_empty` 与 `fingerprint`。
- `strinc`：前缀的紧邻后继；空前缀或全 `0xFF` 前缀返回 `None`。

### 版本与键空间

- `Tso`：TiKV PD 分配的 64 位单调 Timestamp Oracle（高 46 位物理毫秒 + 低 18 位逻辑计数器），提供 `compose`、`physical_ms`、`logical`、`to_be_bytes` / `from_be_bytes`。
- `KeyspaceId`：校验 TiKV API v2 的 24-bit 集群 keyspace ID（上限 `MAX_KEYSPACE_ID = 0x00FF_FFFF`），`api_v2_prefix` 输出 4 字节 `[b'x', b2, b1, b0]`；`api_v2_upper_bound` 给出排他上界，末位 keyspace 返回 `[b'y']` 以匹配 TiKV 的非空 `end_key` 规则。
- `KeyPrefix`：内联栈存储的物理键前缀（`SmallVec<[u8; KEYSPACE_PREFIX_LEN]>`），提供 `from_keyspace`、`from_slice`、`pack` / `strip`、`pack_range` 与 `range`。
- `RootScope`：TiKV 集群级根隔离域，包含 `Default`（`"anydb"`）、`Named`（`named` 构造并校验非空且不含 `'/'`）与 `Id(KeyspaceId)`。

### 数值与类型

- `PgNumeric`：有限十进制加 `NaN`、`Infinity`、`-Infinity`，排序遵循 PostgreSQL；支持解析、格式化与半远离零舍入。
- `SqlType`：PostgreSQL 19 内建类型与扩展类型（`i8`、`u8`、`u16`、`u32`、`u64`、`i128`、`u128`、`vector`），`oid` / `from_oid` 双向映射。
- `OidMap`：PostgreSQL 原生 OID 与固定扩展区间 `EXT_BASE`。

### 数据模型

- `Datum<'a>`：借用文本、字节串与数值，零拷贝解码；另有 `Date`（Unix 纪元天数）、`Time` / `TimeTz`（微秒）、`Interval`、`Vector`、`Oid` 与 `Jsonb`。
- `OwnedDatum`：拥有文本、字节串与向量，可重新借出为 `Datum`。
- `PgInterval`：PostgreSQL `interval` 的月、日与微秒三段表示，月与日是日历量而非固定时长。
- `RowSlice<'a>`：`SmallVec` 内联 16 个值的行。
- `BatchChunk`：定宽列缓冲、空值位图与 `SelVec` 活跃行选择；`SelVec` 支持全选、位掩码与 `RoaringBitmap`。

### 超时

- `TimeoutKind`：语句、事务、事务内空闲、锁等待与会话空闲五种超时，`sqlstate` 与 `message` 对应 PostgreSQL 19 的 SQLSTATE 和原文，`is_fatal` 区分 `ERROR` 与 `FATAL`。
- `TimeoutCeiling`：租户或服务端的硬上限，`strict_multi_tenant` 给出多租户隔离的默认值；`0` 表示该层不设限。
- `TimeoutCfg`：会话请求的超时值，`0` 表示未请求，不能绕过任何非零上限。
- `EffectiveTimeout`：`resolve` 按每类超时取会话请求、租户上限与服务端上限中的最小非零值。
- `TimeoutBudget`：语句、事务与锁三组 `Instant` 截止时间，提供 `effective_deadline`、`remaining_ms`、`remaining_dur` 与 `expired_kind`；平局时锁优先，事务超时因 `FATAL` 优先上报。

### 错误与工具

- `Error`：分类错误，`sqlstate` 映射 PostgreSQL SQLSTATE，`is_retryable` 标记可重试冲突。
- `Result<T>`：固定使用 `Error` 的结果别名。
- `crc32`、`now_us`、`is_valid`：记录校验、微秒级粗粒度时钟与不构建 DOM 的 JSON 合法性检查。

