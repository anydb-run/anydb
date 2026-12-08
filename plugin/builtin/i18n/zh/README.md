# anydb_plugin

内置纯 Rust PostgreSQL 扩展的单一入口，按 Cargo 特性裁剪编译。

包含 `pg_trgm`、`pgcrypto`、`uuid-ossp`、`citext`、`unaccent`、`fuzzystrmatch`、`pgvector` 与 `hstore`。启用对应特性后，SQL `CREATE EXTENSION` 直接绑定纯 Rust 提供者，无需安装 `.so`。`pg_abi` 特性只向 `builtin_plugin_set` 声明原生发现能力，C-ABI 宿主位于 `anydb_pg_abi`。

## 使用

```rust
use anydb_plugin::builtin_plugin_set;

let set = builtin_plugin_set();
assert!(set.native_abi_enabled());
```

## 特性

- `pg_trgm`：三元组相似度与索引支持。
- `pgcrypto`：摘要、HMAC、对称加解密与口令散列。
- `uuid_ossp`：UUID 生成函数。
- `citext`：大小写不敏感文本类型。
- `unaccent`：重音符号去除。
- `fuzzystrmatch`：Soundex、Levenshtein、Metaphone 等字符串匹配函数。
- `pgvector`：向量类型、距离函数与索引访问方法。
- `hstore`：键值对类型及其运算。
- `builtin_all`：一次启用上述全部扩展。
- `pg_abi`：声明原生 C-ABI 扩展发现。
