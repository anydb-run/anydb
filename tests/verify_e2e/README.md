# Issue 35 / Issue 32 验证报告（`anydb_verify_e2e`）

本目录是生产就绪度的可执行验收套件。所有用例默认在确定性的进程内 mock
集群上运行，只有 `live_probe.rs` 会尝试连接宿主机的 `/usr/bin/psql`，
且不需要任何 Docker 容器。

## 运行

```bash
CARGO_TARGET_DIR=/tmp/anydb_w_d3 \
  cargo +nightly clippy -p anydb_verify_e2e --tests --all-targets --offline -- -D warnings

CARGO_TARGET_DIR=/tmp/anydb_w_d3 \
  cargo nextest run --offline --no-fail-fast -p anydb_verify_e2e
```

2026-12-03 实测结果：

```text
Starting 24 tests across 6 binaries
Summary [0.097s] 24 tests run: 24 passed, 0 skipped
clippy: exit 0（零 warning、零 `#[allow]`）
```

## 1. 分配门禁（`tests/alloc_gate.rs`）

测试二进制自带线程局部 `GlobalAlloc` 计数器（无 `Atomic*`、无锁），在预热后
测量单次操作的堆分配次数。实测值：

| 操作 | 分配次数 |
| --- | --- |
| Region 路由查找（`LocalRegionCache::find`） | 0 |
| Keyspace 前缀剥离（`strip_key`） | 0 |
| MemComparable 编码到预热 `Vec` | 0 |
| 物理 key 打包（新建 `Vec`） | 1 |
| mock PointGet（返回值 `Vec`） | 1 |
| 预热 `SqlTxn` PointGet | 2（门禁 ≤ 8，含 mock executor 记账） |
| idle set park / resume | 0 / 0 |
| 空 idle set `reclaim_idle` | 0 |

设置 `ANYDB_VERIFY_ALLOC_REPORT=1` 可把实时数字追加到
`$TMPDIR/anydb_verify_alloc.tsv`。门禁是严格的：查找/编码/空闲路径必须为 0，
`SqlTxn` PointGet 的实测值为 2，门禁放宽到 8，避免把 mock executor 的每次 poll 记账误判为业务分配。

## 2. 长稳与泄漏（`tests/soak_leak.rs`）

- 3,000 轮确定性混合 OLTP：Insert / Update / Delete / PointGet / 回滚 /
  Savepoint 部分回滚 / `NOTIFY`，每轮断言 `MockCluster::lock_cnt() == 0`。
- 每 300 轮验证 `LISTEN` + `NOTIFY` 投递；每 750 轮执行真实 `CREATE TABLE`
  DDL（当前 SQL 层不支持 `DROP TABLE`，DDL 只创建唯一表名）。
- 5,000 轮 `Tier2State::new_session/listen/unlisten/drop_session`，结束断言
  会话数归零。
- `BoundedAutoIdCache` 上限 8：分配 64 个不同序列后断言 `len/slot_cnt <= 8`，
  `reclaim(0)` 后归零。
- 两页 slab（`SLOT_PER_PAGE * 2`）真实 loopback TCP 连接 `park_with` / `unpark_with` /
  `reclaim_idle`，断言槽位全部归还且空 slab 页被回收。
- 超时回滚：`57014` / `55P03` / `25P04` / `25P03`；悲观锁等待超时前 waiter
  先单独持有自己的锁（`lock_cnt == 2`），超时后该锁被释放、owner 的锁保留
  （`lock_cnt == 1`），owner 显式 `rollback` 后归零。

## 3. 确定性 Chaos（`tests/chaos_suite.rs`）

- TSO：PD 瞬时失败 1 次，重试窗口内恢复，之后 64 个时间戳严格单调。
- Region 缓存：`split_region` 后失效并重新填充，两条路由落到不同 region。
- stale read：`set_stale_not_ready(true)` 后回退 leader 并记录 fallback。
- 写冲突：两个重叠的 Optimistic 事务，失败方提交返回 `40001`，重新开事务后成功。
- `UndeterminedResult` 恢复路径：`verify_primary_with` 回查主锁拿到提交时间戳。
- `LockResolver`：Optimistic / Pessimistic 过期主锁、AsyncCommit 二级锁、
  `WakeUpModeForceLock` 强制锁三种形态各 8 次，结束 `lock_cnt() == 0`。
- 双向复制：CDC 断点续传（丢弃 client 后从 checkpoint 重连）后的整库
  `BTreeMap<key, value>` 与最终 keyspace 扫描完全相等；`txn_source & 0xFF != 0`
  的入站写被 `filter_loop` 隐藏，关闭过滤后才可见。
- `PgReplService`：`IDENTIFY_SYSTEM`、`CREATE_REPLICATION_SLOT`、
  `START_REPLICATION ... origin 'none'` 两轮断连/重连均成功，结束后释放 slot。
- 说明：`NotLeader` / `EpochNotMatch` / `ServerIsBusy` /
  `MaxTimestampNotSynced` 的直接 `errorpb` 构造需要 `anydb_kv_proto` 直接依赖，
  但本 crate 的 `Cargo.toml` 未登记该依赖且本次任务禁止修改 `Cargo.toml`；
  因此改为通过公开的 mock 故障注入覆盖同一恢复面的可达路径
  （stale read / split / conflict / TSO / lock resolver）。`UndeterminedResult`
  的恢复语义由 `verify_primary_with` 覆盖。

## 4. 超时、角色隔离与双 Keyspace（`tests/isolation_e2e.rs`）

- `EffectiveTimeout::resolve(session, tenant, database, role)` 四级最小非零：
  五个超时分别映射 `57014` / `55P03` / `25P04` / `25P03` / `57P05`；
  Enterprise `0` 真正不限；`u64::MAX` 不能绕过 ceiling；租户下调后立即钳制。
- 子层 ceiling 高于 tenant：Catalog `LimitExceedsTenant` → `42501`。
- Tenant A/B 同名角色各自独立（`SYS_META_ROLE = 14`）；`tenant` hint、
  `role@tenant`、TLS SNI 三种路由命中正确 RoleMeta；跨租户登录 `28000`。
- `pg_billing_*` 所有写家族 `42501`，读与 `COPY (SELECT ...) TO STDOUT` 允许；
  DatabaseScoped 角色只投影本库（`db_filter`），租户账单不可读。
- 两个 API v2 keyspace：同一逻辑 key 各自读写隔离；GC safe point 独立；
  跨 keyspace 的 `UnsafeDestroyRange` 被拒绝；销毁 alpha 后 beta 键全部保留。

## 5. 火焰图与实时环境（`sh/profile.sh`、`sh/pgadmin_live.sh`、`tests/live_probe.rs`）

- `sh/profile.sh` 使用仓库根 `[profile.bench]`（`debug = "line-tables-only"`、
  `strip = "none"`）对 `anydb_bench` 采集 `cargo flamegraph`，缺失时回退
  `perf record --call-graph dwarf`。
- `live_probe.rs` 构造真实 `ServerCfg` + `Listener`（`127.0.0.1:0`）并启动
  mock `anydbd` 会话栈；`/usr/bin/psql` 直接跑通：
  `SHOW server_version` → `19.0`、`SELECT 1 + 1` → `2`、
  `CREATE TABLE` / `INSERT` / `SELECT` → `1|ok`，错误语句返回 `42P01`。
- Docker 探测：本机未运行 `anydb-pgadmin` / `anydb-pd1` / `anydb-tikv1` / `anydb-pg`，
  测试明确输出 `pgAdmin/Playwright live checks skipped`，不伪造通过。
  `sh/pgadmin_live.sh` 在容器缺失时同样以 0 退出并打印缺项；容器就绪时
  直接转发到 `tool/pgadmin_e2e/run_e2e.sh`。
