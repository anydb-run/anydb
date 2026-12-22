# @anydb.run/pg

零依赖的 PostgreSQL 客户端与 Cloudflare D1 风格数据库句柄，面向 workerd 进程内绑定、Hyperdrive 与 Node/Bun 本地直连三种运行环境。包内没有第三方运行时依赖，SQL 使用标准 PostgreSQL 的 `$1..$N` 占位符。

## 使用方式

业务代码只导入 `@anydb.run/pg`，构建与运行时通过条件导出自动选择环境：

```js
import pg from '@anydb.run/pg'

const db = await pg(target)
const rows = await db.prepare('SELECT id, name FROM cert.domain WHERE id = $1').bind(1).all()
```

`target` 可以是 workerd 中注入的 D1 风格进程内绑定对象、Hyperdrive 对象或连接串，也可以是 Bun/Node 中的连接串或 `{ host, port, user, password, database }` 配置对象。进程内绑定直接走零拷贝绑定调用，真实连接走 `cloudflare:sockets` 或 `node:net`/`node:tls`。

## D1 风格接口

- `db.prepare(sql).bind(...param_li)` 支持 `all()`、`first(col?)`、`raw(opt?)`、`run()`。
- `db.batch(stmt_li)` 在单个事务中原子执行预编译语句列表。
- `db.exec(sql)` 执行 DDL 或多条原始语句，返回 `{ count, duration }`。
- PG 扩展 `db.begin(tx => ...)` 提供交互式事务，回调抛错时自动回滚。
- `db.end()` 与 `Symbol.asyncDispose` 支持 `await using db = await pg(target)`。
- 子路径 `@anydb.run/pg/tag` 提供标签模板查询，默认导出 `tagCreate(db)`。
- 常用连接参数以配置数组传入：`[[PG_OPT_SSL, SSL_REQUIRE]]`，常量由模块导出。

## 类型约定

绑定参数时，数字在 `int4` 范围内按 `int4` 发送，超出 `int4` 但在安全整数范围内按 `int8` 发送，其余按 `float8`；`bigint` 按 `int8` 发送。

`NULL` 返回 `null`；`bool` 返回布尔值；`int2`/`int4` 返回数字；`int8` 在安全整数范围内返回数字，否则返回十进制字符串；`numeric` 保留十进制字符串；`bytea` 返回 `Uint8Array`；`json`/`jsonb` 返回解析后的值；日期与 UUID 保留 PostgreSQL 文本表示。`Error` 对象包含数字 `code`、`sqlState`、`severity`、`detail`、`hint` 等服务端字段。
