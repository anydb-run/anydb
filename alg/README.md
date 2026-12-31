# 算法库分层治理

`alg/` 下按 `cache`、`codec`、`dist`、`hash`、`net`、`sketch`、`struct`、`text` 独立成仓。纯算法包应保持零操作系统 IO、零运行时反向依赖；涉及操作系统接口或进程生命周期的能力归入运行时运维层。

## 孤岛与越界包结论

| 包 | 位置 | 定位与路线图 | 可核验记录 |
| --- | --- | --- | --- |
| `auto_conc` | `alg/dist/auto_conc` | 保留为独立实验包，当前主仓无外部引用，未进入默认接入路径。它依赖运行时包 `hio_exec`，并在 `Hub::new` 中直接调用 `coarsetime::Instant::now()`；若未来接入主仓，必须先迁入运行时层并注入单调时钟。 | `alg/dist/auto_conc/README.md` 的 `Status` 一节；主仓 `Cargo.toml` 和各子包清单均无依赖，仅 `alg/dist/Cargo.toml` 保留成员声明。 |
| `burr_map` | `alg/hash/burr_map` | 归档为独立实验包，不再参与主仓接入与分层审查，也不计划接入主仓。其静态只读字典能力与主仓现有哈希索引和静态过滤器重叠，保留用于独立发布与基准对比。 | `alg/hash/burr_map/README.md` 的 `Status` 一节；主仓仅在 `alg/hash/Cargo.toml` 保留成员声明。 |
| `vacuum_filter` | `alg/hash/vacuum_filter` | 归档为独立实验包，不再参与主仓接入与分层审查，也不计划接入主仓。主仓没有会删除键的过滤器消费方，其动态过滤能力与现有 `xor_filter` 及缓存索引重叠，保留用于独立发布与基准对比。 | `alg/hash/vacuum_filter/README.md` 的 `Status` 一节；主仓仅在 `alg/hash/Cargo.toml` 保留成员声明。 |
| `sd_reload` | `alg/dist/sd_reload` | 定位为操作系统运行时运维包而不是纯算法包，当前由主仓实际消费。后续归位目标是 `hio` 运行时运维层或独立运维包，归位前保留在 `alg/dist`。 | `alg/dist/sd_reload/README.md` 的 `Status` 一节；`app/Cargo.toml` 声明工作区依赖，消费者包括 `app/srv/Cargo.toml`、`app/compact/Cargo.toml`、`compact/kv/compact_worker/Cargo.toml` 与 `hio/rpc/restart/Cargo.toml`。 |

## 边界约束

- 新增 `alg/*` 生产包不得引入 `std::fs`、`libc` 等操作系统接口，也不得反向依赖 `hio_exec` 等运行时包；确需操作系统能力时使用默认关闭的特性开关，或迁入运行时层。
- `size_lru` 的 `SysMemProbe` 已收敛到默认关闭的 `sys-probe` 特性，默认特性不包含 `std::fs` 与 `libc` 依赖。
- 无种子 `fnv1a64` 由 `alg/hash/ihash` 单源提供，`hio` 各消费方统一复用 `ihash::FNV1A64_OFFSET` 与 `ihash::fnv1a64_update`。
