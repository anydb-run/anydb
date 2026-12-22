# 运行测试

从仓库根目录运行 `./sh/clippy.sh` 和 `./test.sh`。前者会格式化和自动修复代码，后者启用全部功能，并为解析和绑定的递归保护测试设置线程栈。

## 按模块验证

同一组测试共用编译入口，每个用例仍由 nextest 单独运行。原先按文件选择的测试，改用目标名和模块名筛选。例如，检查批量请求的预算与取消行为时运行

```sh
cargo nextest run --all-features -p anydb_grpc --test transport 'batch_budget::'
```

省略末尾的筛选词可运行整个目标。其他常用入口如下。

- 元组编解码用 `-p anydb_tuple --test tuple`，例如 `vector::`。
- 存储过程虚拟机用 `-p anydb_sql_vm --test vm`，例如 `r4d2b3_exception_cursor::`。
- PostgreSQL 分析查询用 `-p anydb_pg_engine --test analytics`，例如 `issue07g1a_regression::` 或 `issue07g2b_umami_query::`。
- 表结构变更和回收用 `-p anydb_ddl --test ddl`，物化视图仍用 `--test matview`。
- 存储引擎底层、分片事务与 RPC 用 `-p anydb_kv_lsm --test lsm_test`、`-p anydb_kv_txn --test txn_test`、`-p anydb_kv_shard --test shard_test` 与 `-p anydb_kv_rpc --test kv_rpc_test`。
- 内存 KV SPI 与模拟集群用 `-p anydb_kv_mock --test kv_spi_test`。
- Valkey 搜索用 `-p anydb_valkey_search --test search`，例如 `schema_gen::` 或 `json_semantics::`。
- 基础类型用 `-p anydb_base --test base_suite`，表达式求值用 `-p anydb_expr --test expr_suite`；Oracle 与 MariaDB 特性仍保留各自独立目标。
- 全文检索用 `-p anydb_fts --test fts_suite`，Valkey Lua 用 `-p anydb_valkey_lua --test lua_suite`。
- 目录用 `-p anydb_catalog --test catalog`，Oracle 解析用 `-p anydb_oracle_parser --test parser`，Valkey 协议用 `-p anydb_valkey_proto --test proto`，Valkey 复制日志用 `-p anydb_valkey_repl --test repl`。
- 查询计划用 `-p anydb_plan --test plan_suite`，PostgreSQL 绑定用 `-p anydb_pg_binder --test binder_suite`。
- PostgreSQL 存储过程用 `-p anydb_pg_plpgsql --test integration`，例如 `suite::parse_error::`。

元组、虚拟机和表结构变更的类型大小限制在编译对应测试目标时检查。超过限制会直接导致编译失败。
